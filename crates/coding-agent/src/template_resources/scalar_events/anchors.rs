use std::borrow::Cow;
use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::ffi::CStr;
use std::mem::MaybeUninit;
use std::slice;

use unsafe_libyaml::*;

use super::{Event, Parser};

const ANCHOR_CHARACTERS: &[u8] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_-";

/// serde_yaml 0.9 assigns an ID from the number of distinct anchor names.
/// A redefinition and the next new name can therefore share an ID. Give
/// each redefinition its own name and retarget only aliases in its scope.
pub(in crate::template_resources) fn normalize_anchors(
    input: &str,
) -> Result<Cow<'_, str>, &'static str> {
    if !input.contains('&') {
        return Ok(Cow::Borrowed(input));
    }
    let Some(tokens) = anchor_tokens(input)? else {
        // Let serde_yaml report the scanner error on the original input.
        return Ok(Cow::Borrowed(input));
    };
    let reserved: HashSet<_> = tokens.iter().map(|token| token.name).collect();
    let mut bindings = HashMap::<_, Option<String>>::new();
    let mut next_ids = HashMap::new();
    let mut rewritten = String::new();
    let mut copied = 0;
    for token in tokens {
        if token.declaration {
            match bindings.entry(token.name) {
                Entry::Vacant(entry) => {
                    entry.insert(None);
                }
                Entry::Occupied(mut entry) => {
                    // Reserve aliases as well as declarations, so a generated
                    // name cannot make an undefined alias valid.
                    let name = fresh_anchor_name(token.name.len(), &mut next_ids, &reserved);
                    entry.insert(Some(name));
                }
            }
        }
        if let Some(Some(name)) = bindings.get(token.name) {
            rewritten.push_str(&input[copied..token.start]);
            rewritten.push_str(name);
            copied = token.start + token.name.len();
        }
    }
    if copied == 0 {
        return Ok(Cow::Borrowed(input));
    }
    rewritten.push_str(&input[copied..]);

    // A different name width can change indentation or cross libyaml's
    // implicit key length limit. Require the original and rewritten streams
    // to parse to the same nodes before handing the rewrite to serde_yaml.
    match preserves_structure(input, &rewritten) {
        Some(true) => Ok(Cow::Owned(rewritten)),
        Some(false) => Err("cannot preserve YAML structure when renaming redefined anchors"),
        // Let serde_yaml report malformed original input at its source location.
        None => Ok(Cow::Borrowed(input)),
    }
}

fn fresh_anchor_name(
    mut width: usize,
    next_ids: &mut HashMap<usize, usize>,
    reserved: &HashSet<&str>,
) -> String {
    // Each width has its own namespace. Advance to a wider name only when
    // every name of this width is reserved or has already been generated.
    loop {
        let next_id = next_ids.entry(width).or_default();
        while let Some(name) = anchor_name(*next_id, width) {
            *next_id += 1;
            if !reserved.contains(name.as_str()) {
                return name;
            }
        }
        width += 1;
    }
}

fn anchor_name(mut id: usize, width: usize) -> Option<String> {
    let mut name = String::with_capacity(width);
    for _ in 0..width {
        name.push(char::from(ANCHOR_CHARACTERS[id % ANCHOR_CHARACTERS.len()]));
        id /= ANCHOR_CHARACTERS.len();
    }
    (id == 0).then_some(name)
}

struct AnchorToken<'input> {
    name: &'input str,
    start: usize,
    declaration: bool,
}

struct Token(yaml_token_t);

impl Drop for Token {
    fn drop(&mut self) {
        // SAFETY: the guard only owns successfully scanned tokens.
        unsafe { yaml_token_delete(&mut self.0) };
    }
}

fn anchor_tokens(input: &str) -> Result<Option<Vec<AnchorToken<'_>>>, &'static str> {
    let Some(parser) = Parser::new(input) else {
        return Ok(None);
    };
    let mut anchors = Vec::new();
    let mut previous_end = 0;
    loop {
        let mut token = MaybeUninit::uninit();
        // SAFETY: this parser is used exclusively for scanning. The token
        // is initialized on success and its union members follow its type.
        let token = unsafe {
            if yaml_parser_scan(parser.raw, token.as_mut_ptr()).fail {
                return Ok(None);
            }
            Token(token.assume_init())
        };
        let raw = &token.0;
        let (indicator, name) = unsafe {
            match raw.type_ {
                YAML_STREAM_END_TOKEN => return Ok(Some(anchors)),
                YAML_ANCHOR_TOKEN => ('&', CStr::from_ptr(raw.data.anchor.value.cast())),
                YAML_ALIAS_TOKEN => ('*', CStr::from_ptr(raw.data.alias.value.cast())),
                _ => continue,
            }
        };
        let start = raw.start_mark.index as usize;
        let end = raw.end_mark.index as usize;
        let Some(source_name) = input
            .get(start..end)
            .and_then(|span| span.strip_prefix(indicator))
            .filter(|source| source.as_bytes() == name.to_bytes() && start >= previous_end)
        else {
            return Err("cannot locate YAML anchor or alias token");
        };
        anchors.push(AnchorToken {
            name: source_name,
            start: start + 1,
            declaration: indicator == '&',
        });
        previous_end = end;
    }
}

/// Return None when the original stream fails to parse.
fn preserves_structure(original: &str, rewritten: &str) -> Option<bool> {
    let mut original = Parser::new(original)?;
    let mut rewritten = Parser::new(rewritten)?;
    let mut same_structure = true;
    loop {
        // Finish parsing the original even if the rewrite diverges sooner.
        let original = original.next_event()?;
        same_structure = same_structure
            && rewritten
                .next_event()
                .is_some_and(|rewritten| same_node(&original, &rewritten));
        if original.0.type_ == YAML_STREAM_END_EVENT {
            return Some(same_structure);
        }
    }
}

fn same_node(original: &Event, rewritten: &Event) -> bool {
    let (a, b) = (&original.0, &rewritten.0);
    if a.type_ != b.type_ {
        return false;
    }
    // SAFETY: each union member matches both events' type, and tag and
    // scalar buffers belong to the live event guards.
    unsafe {
        let same_tag = |a: *const u8, b: *const u8| {
            if a.is_null() || b.is_null() {
                a.is_null() && b.is_null()
            } else {
                CStr::from_ptr(a.cast()) == CStr::from_ptr(b.cast())
            }
        };
        match a.type_ {
            YAML_SCALAR_EVENT => {
                let (a, b) = (a.data.scalar, b.data.scalar);
                a.anchor.is_null() == b.anchor.is_null()
                    && a.style == b.style
                    && same_tag(a.tag, b.tag)
                    && slice::from_raw_parts(a.value, a.length as usize)
                        == slice::from_raw_parts(b.value, b.length as usize)
            }
            YAML_MAPPING_START_EVENT => {
                let (a, b) = (a.data.mapping_start, b.data.mapping_start);
                a.anchor.is_null() == b.anchor.is_null()
                    && a.style == b.style
                    && same_tag(a.tag, b.tag)
            }
            YAML_SEQUENCE_START_EVENT => {
                let (a, b) = (a.data.sequence_start, b.data.sequence_start);
                a.anchor.is_null() == b.anchor.is_null()
                    && a.style == b.style
                    && same_tag(a.tag, b.tag)
            }
            _ => true,
        }
    }
}
