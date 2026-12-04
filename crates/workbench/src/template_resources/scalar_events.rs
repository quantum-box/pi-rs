//! Inspect scalar syntax after serde_yaml has accepted the frontmatter.
use std::collections::HashMap;
use std::ffi::CStr;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::slice;
use std::sync::LazyLock;

use regex::Regex;
use unsafe_libyaml as unsafe_yaml;

// YAML 1.2 core numeric spellings used by Pi's yaml parser. Match syntax
// without converting to a Rust number, which would impose Rust's range.
static CORE_NUMBER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"\A(?:0o[0-7]+|0x[0-9a-fA-F]+|",
        r"[-+]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][-+]?[0-9]+)?|",
        r"[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))\z"
    ))
    .expect("valid YAML core number pattern")
});

// serde_yaml also recognizes binary and signed hex/octal literals. Pi's
// YAML 1.2 core schema treats those untagged plain scalars as strings.
static NON_CORE_RADIX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\A(?:[+-]?0b[01]+|[+-]0(?:x[0-9a-fA-F]+|o[0-7]+))\z")
        .expect("valid non-core radix pattern")
});

#[derive(Clone, Copy)]
pub(super) enum Adjustment<'input> {
    NonString,
    RadixString(&'input str),
    BlankLines(usize),
}

#[derive(Clone, Copy, Default)]
struct Scalar<'input> {
    field: Option<usize>,
    adjustment: Option<Adjustment<'input>>,
}

/// Inspect the original fence-free source, without the compatibility newline
/// supplied to serde_yaml. Missing syntax information leaves its values intact.
pub(super) fn adjustments(input: &str) -> [Option<Adjustment<'_>>; 2] {
    if input.is_empty() {
        return [None; 2];
    }
    let Some(mut parser) = Parser::new(input) else {
        return [None; 2];
    };
    inspect(&mut parser, input).unwrap_or_default()
}

struct Parser<'input> {
    raw: *mut unsafe_yaml::yaml_parser_t,
    input: PhantomData<&'input str>,
}

impl<'input> Parser<'input> {
    fn new(input: &'input str) -> Option<Self> {
        let allocation = Box::into_raw(Box::<unsafe_yaml::yaml_parser_t>::new_uninit());
        let raw = allocation.cast::<unsafe_yaml::yaml_parser_t>();
        // SAFETY: raw points into the uniquely owned, aligned allocation.
        // libyaml saves raw as read_handler_data and uses it to update its
        // input cursor. All operations use this pointer without forming a
        // Rust reference to the parser. The input borrow outlives the guard.
        unsafe {
            if unsafe_yaml::yaml_parser_initialize(raw).fail {
                drop(Box::from_raw(allocation));
                return None;
            }
            let parser = Self {
                raw,
                input: PhantomData,
            };
            unsafe_yaml::yaml_parser_set_input_string(raw, input.as_ptr(), input.len() as u64);
            Some(parser)
        }
    }
}

impl Drop for Parser<'_> {
    fn drop(&mut self) {
        // SAFETY: raw is the initialized pointer used by libyaml, including
        // its callback. Reconstitute the allocation only after delete, using
        // MaybeUninit because libyaml has cleared the parser storage.
        unsafe {
            unsafe_yaml::yaml_parser_delete(self.raw);
            drop(Box::from_raw(
                self.raw.cast::<MaybeUninit<unsafe_yaml::yaml_parser_t>>(),
            ));
        }
    }
}

struct Event(unsafe_yaml::yaml_event_t);

impl Drop for Event {
    fn drop(&mut self) {
        // SAFETY: this guard only owns successfully parsed events.
        unsafe { unsafe_yaml::yaml_event_delete(&mut self.0) };
    }
}

fn inspect<'input>(
    parser: &mut Parser<'input>,
    input: &'input str,
) -> Option<[Option<Adjustment<'input>>; 2]> {
    use unsafe_yaml::*;
    let mut depth = 0;
    let mut root_mapping = false;
    let mut is_key = true;
    let mut field = None;
    let mut core_schema = true;
    let mut anchors = HashMap::new();
    let mut result = [None; 2];
    loop {
        let mut event = MaybeUninit::uninit();
        // SAFETY: the parser and its borrowed source are live, and success
        // initializes the event. Union members below follow the event tag.
        let event = unsafe {
            if yaml_parser_parse(parser.raw, event.as_mut_ptr()).fail {
                return None;
            }
            Event(event.assume_init())
        };
        let raw = &event.0;
        let (scalar, starts_collection) = unsafe {
            match raw.type_ {
                YAML_DOCUMENT_START_EVENT => {
                    core_schema = raw.data.document_start.version_directive.is_null();
                    continue;
                }
                YAML_DOCUMENT_END_EVENT | YAML_STREAM_END_EVENT => return Some(result),
                YAML_MAPPING_END_EVENT | YAML_SEQUENCE_END_EVENT => {
                    depth -= 1;
                    continue;
                }
                YAML_MAPPING_START_EVENT | YAML_SEQUENCE_START_EVENT => {
                    if depth == 0 {
                        root_mapping = raw.type_ == YAML_MAPPING_START_EVENT;
                    }
                    let anchor = if raw.type_ == YAML_MAPPING_START_EVENT {
                        raw.data.mapping_start.anchor
                    } else {
                        raw.data.sequence_start.anchor
                    };
                    if !anchor.is_null() {
                        anchors.insert(CStr::from_ptr(anchor.cast()).to_bytes().to_vec(), None);
                    }
                    (Scalar::default(), true)
                }
                YAML_ALIAS_EVENT => {
                    let name = CStr::from_ptr(raw.data.alias.anchor.cast()).to_bytes();
                    // Keep SDK behavior for alias keys. Only direct metadata
                    // keys opt in to correction, but their values may be aliases.
                    let adjustment = anchors.get(name).copied().flatten();
                    (
                        Scalar {
                            field: None,
                            adjustment,
                        },
                        false,
                    )
                }
                YAML_SCALAR_EVENT => {
                    let data = raw.data.scalar;
                    let text = std::str::from_utf8(slice::from_raw_parts(
                        data.value,
                        data.length as usize,
                    ))
                    .ok()?;
                    let source =
                        input.get(raw.start_mark.index as usize..raw.end_mark.index as usize)?;
                    let plain_string_key = data.tag.is_null()
                        || CStr::from_ptr(data.tag.cast()).to_bytes() == b"tag:yaml.org,2002:str";
                    let field = if plain_string_key {
                        match text {
                            "description" => Some(0),
                            "argument-hint" => Some(1),
                            _ => None,
                        }
                    } else {
                        None
                    };
                    let adjustment = if data.tag.is_null()
                        && core_schema
                        && data.style == YAML_PLAIN_SCALAR_STYLE
                    {
                        plain_scalar_adjustment(source, text)
                    } else if data.tag.is_null()
                        && matches!(
                            data.style,
                            YAML_LITERAL_SCALAR_STYLE | YAML_FOLDED_SCALAR_STYLE
                        )
                    {
                        blank_keep_scalar(source, text).map(Adjustment::BlankLines)
                    } else {
                        None
                    };
                    let scalar = Scalar { field, adjustment };
                    if !data.anchor.is_null() {
                        anchors.insert(
                            CStr::from_ptr(data.anchor.cast()).to_bytes().to_vec(),
                            adjustment,
                        );
                    }
                    (scalar, false)
                }
                _ => continue,
            }
        };
        if root_mapping && depth == 1 {
            if is_key {
                field = scalar.field;
            } else if let Some(index) = field.take() {
                result[index] = scalar.adjustment;
            }
            is_key = !is_key;
        }
        if starts_collection {
            depth += 1;
        }
    }
}

fn plain_scalar_adjustment<'input>(source: &'input str, text: &str) -> Option<Adjustment<'input>> {
    if CORE_NUMBER.is_match(text) {
        return Some(Adjustment::NonString);
    }
    if NON_CORE_RADIX.is_match(text) {
        // The event's source span may also contain an anchor. Borrow only
        // the verified literal spelling, never the event-owned decoder buffer.
        let prefix = source.strip_suffix(text)?;
        return Some(Adjustment::RadixString(&source[prefix.len()..]));
    }
    None
}

fn blank_keep_scalar(source: &str, decoded: &str) -> Option<usize> {
    // Without decoded indentation, the existing parser already handles
    // the closing-fence boundary and we have nothing to correct.
    if !decoded.contains(' ') {
        return None;
    }
    let (header, content) = source.split_once('\n')?;
    let marker = header
        .split_ascii_whitespace()
        .find(|token| !token.starts_with('&'))?;
    let flags = marker.strip_prefix(['|', '>'])?;
    if !matches!(
        flags.as_bytes(),
        [b'+'] | [b'+', b'1'..=b'9'] | [b'1'..=b'9', b'+']
    ) || !content.bytes().all(|byte| matches!(byte, b' ' | b'\n'))
    {
        return None;
    }
    Some(content.bytes().filter(|&byte| byte == b'\n').count().max(1))
}
