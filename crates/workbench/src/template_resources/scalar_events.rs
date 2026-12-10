//! Inspect scalar syntax after serde_yaml has accepted the frontmatter.
use std::collections::HashMap;
use std::ffi::CStr;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::slice;
use std::sync::LazyLock;

use pi_rs::{Error, Result};
use regex::Regex;
use unsafe_libyaml as unsafe_yaml;

mod tab_indent;
pub(super) use tab_indent::repair_implicit_tab_indent;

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

#[derive(Clone)]
pub(super) enum Adjustment<'input> {
    NonString,
    RadixString(&'input str),
    BlankLines(usize),
    DropFenceNewline { decoded: String },
}

#[derive(Clone, Default)]
struct Scalar<'input> {
    field: Option<usize>,
    adjustment: Option<Adjustment<'input>>,
}

/// Inspect the original fence-free source, without the compatibility newline
/// supplied to serde_yaml. Missing syntax information leaves its values intact.
pub(super) fn adjustments(input: &str) -> Result<[Option<Adjustment<'_>>; 2]> {
    if input.is_empty() {
        return Ok([None, None]);
    }
    let Some(mut parser) = Parser::new(input) else {
        return Ok([None, None]);
    };
    Ok(inspect(&mut parser, input)?.unwrap_or_default())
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

    fn next_event(&mut self) -> Option<Event> {
        let mut event = MaybeUninit::uninit();
        // SAFETY: the parser and its borrowed input are live, and a
        // successful parse initializes the event owned by the guard.
        unsafe {
            if unsafe_yaml::yaml_parser_parse(self.raw, event.as_mut_ptr()).fail {
                return None;
            }
            Some(Event(event.assume_init()))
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
) -> Result<Option<[Option<Adjustment<'input>>; 2]>> {
    use unsafe_yaml::*;
    // Autodetection omits an initial BOM from libyaml's byte marks.
    let syntax = input.strip_prefix('\u{feff}').unwrap_or(input);
    let mut incomplete = false;
    let mut depth = 0;
    let mut root_mapping = false;
    let mut is_key = true;
    let mut field = None;
    let mut legacy_field = None;
    let mut core_schema = true;
    let mut anchors = HashMap::new();
    let mut result = [None, None];
    let mut legacy_result = [None, None];
    let mut redefined_anchor = false;
    loop {
        let Some(event) = parser.next_event() else {
            return Ok(None);
        };
        let raw = &event.0;
        let (scalar, starts_collection) = unsafe {
            match raw.type_ {
                YAML_DOCUMENT_START_EVENT => {
                    core_schema = raw.data.document_start.version_directive.is_null();
                    continue;
                }
                YAML_DOCUMENT_END_EVENT | YAML_STREAM_END_EVENT => {
                    return Ok((!incomplete).then_some(if redefined_anchor {
                        legacy_result
                    } else {
                        result
                    }));
                }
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
                        redefined_anchor |= anchors
                            .insert(
                                CStr::from_ptr(anchor.cast()).to_bytes().to_vec(),
                                Scalar::default(),
                            )
                            .is_some();
                    }
                    (Scalar::default(), true)
                }
                YAML_ALIAS_EVENT => {
                    let name = CStr::from_ptr(raw.data.alias.anchor.cast()).to_bytes();
                    let mut scalar = anchors.get(name).cloned().unwrap_or_default();
                    // Preserve the SDK's existing interpretation of `*k:`;
                    // Pi rejects that ambiguous spelling. A separated colon
                    // or explicit key is valid in both parsers.
                    // unsafe-libyaml advances mark.index by UTF-8 byte widths.
                    if root_mapping
                        && depth == 1
                        && is_key
                        && input.as_bytes().get(raw.end_mark.index as usize) == Some(&b':')
                    {
                        scalar.field = None;
                    }
                    (scalar, false)
                }
                YAML_SCALAR_EVENT => {
                    let data = raw.data.scalar;
                    let span = raw.start_mark.index as usize..raw.end_mark.index as usize;
                    let block = matches!(
                        data.style,
                        YAML_LITERAL_SCALAR_STYLE | YAML_FOLDED_SCALAR_STYLE
                    );
                    let header = block
                        .then(|| syntax.get(span.clone()).and_then(block_scalar_header))
                        .flatten();
                    if let Some((marker, _)) = header
                        && has_unseparated_header_comment(marker)
                    {
                        return Err(Error::Config(
                            "invalid template frontmatter: block scalar header comment requires whitespace"
                                .into(),
                        ));
                    }
                    let Ok(text) = std::str::from_utf8(slice::from_raw_parts(
                        data.value,
                        data.length as usize,
                    )) else {
                        return Ok(None);
                    };
                    let source = input.get(span).unwrap_or_else(|| {
                        // Keep the old adjustment fallback, but finish checking
                        // block syntax using the BOM-aware token coordinates.
                        incomplete = true;
                        ""
                    });
                    let tag = if data.tag.is_null() {
                        None
                    } else {
                        Some(CStr::from_ptr(data.tag.cast()).to_bytes())
                    };
                    let string_tag = matches!(tag, None | Some(b"tag:yaml.org,2002:str"));
                    let field = if string_tag {
                        match text {
                            "description" => Some(0),
                            "argument-hint" => Some(1),
                            _ => None,
                        }
                    } else {
                        None
                    };
                    let binary_tag = b"tag:yaml.org,2002:binary";
                    // Pi percent-decodes a tag handle's suffix but keeps a
                    // verbatim URI byte-for-byte. An escaped verbatim URI
                    // must not become binary just because libyaml expands it.
                    let is_binary = tag == Some(binary_tag)
                        && verbatim_tag(source).is_none_or(|uri| uri == binary_tag);
                    let adjustment = if is_binary {
                        // Pi resolves this tag to binary data. Metadata only
                        // uses strings, so no base64 decoding is needed here.
                        Some(Adjustment::NonString)
                    } else if tag.is_none() && core_schema && data.style == YAML_PLAIN_SCALAR_STYLE
                    {
                        plain_scalar_adjustment(source, text)
                    } else if string_tag && block {
                        let header = if syntax.len() == input.len() {
                            header
                        } else {
                            block_scalar_header(source)
                        };
                        header.and_then(|(marker, content)| {
                            block_scalar_adjustment(
                                marker,
                                content,
                                text,
                                input.get(raw.end_mark.index as usize..)?,
                            )
                        })
                    } else {
                        None
                    };
                    if !data.anchor.is_null() {
                        redefined_anchor |= anchors
                            .insert(
                                CStr::from_ptr(data.anchor.cast()).to_bytes().to_vec(),
                                Scalar {
                                    field,
                                    adjustment: adjustment.clone(),
                                },
                            )
                            .is_some();
                    }
                    (Scalar { field, adjustment }, false)
                }
                _ => continue,
            }
        };
        if root_mapping && depth == 1 {
            if is_key {
                field = scalar.field;
                legacy_field = if raw.type_ == YAML_ALIAS_EVENT {
                    None
                } else {
                    field
                };
            } else {
                if let Some(index) = field.take() {
                    result[index] = scalar.adjustment.clone();
                }
                if let Some(index) = legacy_field.take() {
                    legacy_result[index] = scalar.adjustment;
                }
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

fn block_scalar_adjustment<'input>(
    marker: &'input str,
    content: &'input str,
    decoded: &str,
    remaining_input: &str,
) -> Option<Adjustment<'input>> {
    let flags = marker.strip_prefix(['|', '>'])?;
    if content.is_empty() {
        return None;
    }
    let keep = matches!(
        flags.as_bytes(),
        [b'+'] | [b'+', b'1'..=b'9'] | [b'1'..=b'9', b'+']
    );
    if content.bytes().all(|byte| matches!(byte, b' ' | b'\n')) {
        // Pi keeps line breaks from a nonempty all-space scalar span
        // only for keep-chomp. Clip and strip yield an empty string.
        let count = if keep {
            content.bytes().filter(|&byte| byte == b'\n').count().max(1)
        } else {
            0
        };
        return Some(Adjustment::BlankLines(count));
    }
    if !keep {
        return None;
    }

    let final_line = if remaining_input.is_empty() {
        content.rsplit('\n').next().unwrap_or_default()
    } else {
        remaining_input
    };
    if !final_line.is_empty()
        && final_line.bytes().all(|byte| byte == b' ')
        && decoded.ends_with('\n')
    {
        // The parser read the source before the fence without a synthetic
        // newline. A space-only unfinished line can only add a newline if
        // the validation input supplies one, so retain the unextended value.
        return Some(Adjustment::DropFenceNewline {
            decoded: decoded.to_owned(),
        });
    }
    None
}

fn verbatim_tag(source: &str) -> Option<&[u8]> {
    let token = source
        .lines()
        .flat_map(|line| {
            line.split_ascii_whitespace()
                .take_while(|token| !token.starts_with('#'))
        })
        .find(|token| !token.starts_with('&'))?;
    Some(token.strip_prefix("!<")?.strip_suffix('>')?.as_bytes())
}

// The event already identifies a literal or folded string scalar. Its source
// span can start at an anchor or tag, possibly followed by intervening comments.
fn block_scalar_header(mut source: &str) -> Option<(&str, &str)> {
    while !source.is_empty() {
        let (line, tail) = source.split_once('\n').unwrap_or((source, ""));
        if let Some(token) = line
            .split_ascii_whitespace()
            .find(|token| !token.starts_with(['&', '!']))
            && !token.starts_with('#')
        {
            return Some((token, tail));
        }
        source = tail;
    }
    None
}

fn has_unseparated_header_comment(marker: &str) -> bool {
    let Some((marker, _)) = marker.split_once('#') else {
        return false;
    };
    let Some(flags) = marker.strip_prefix(['|', '>']) else {
        return false;
    };
    // Only the legal indicator and chomp flags can touch the comment.
    matches!(
        flags.as_bytes(),
        [] | [b'+' | b'-' | b'1'..=b'9'] | [b'+' | b'-', b'1'..=b'9'] | [b'1'..=b'9', b'+' | b'-']
    )
}
