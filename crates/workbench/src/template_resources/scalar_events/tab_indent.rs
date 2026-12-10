use std::mem::MaybeUninit;
use std::ops::Range;

use unsafe_libyaml::*;

use super::Parser;

struct TabIndent {
    marker: usize,
    tab: usize,
    parent: usize,
    increment: u8,
}

pub(in crate::template_resources) fn repair_implicit_tab_indent(
    input: &str,
    source: &str,
    error: &serde_yaml::Error,
) -> Option<(String, String)> {
    let error_index = error.location()?.index();
    if input.as_bytes().get(error_index) != Some(&b'\t') {
        return None;
    }
    let problem = error.to_string();
    if !problem.starts_with("found a tab character where an indentation space is expected")
        || !problem.contains(", while scanning a block scalar")
    {
        return None;
    }

    // The scanner fails before emitting a scalar token for a leading content
    // tab. Substitute a non-space byte for the scratch scan to retain offsets.
    let mut probe = input.as_bytes().to_vec();
    for line in probe.split_mut(|byte| *byte == b'\n') {
        if let Some(first @ b'\t') = line.iter_mut().find(|byte| **byte != b' ') {
            *first = b'x';
        }
    }
    let mut edits = Vec::new();
    scan_block_scalars(std::str::from_utf8(&probe).ok()?, |span, parent| {
        edits.extend(tab_indent(input, span, parent));
    })?;
    if edits.first()?.tab != error_index {
        return None;
    }

    // The probe may tokenize other leading tabs differently. Check that all
    // insertions are actual block scalar markers at the same parent indent.
    let repaired = insert_indicators(input, &edits)?;
    let mut pending = edits.iter().enumerate().peekable();
    scan_block_scalars(&repaired, |span, parent| {
        if let Some(&(added, edit)) = pending.peek()
            && span.start == edit.marker + added
            && span.contains(&(edit.tab + added + 1))
            && parent == edit.parent
        {
            pending.next();
        }
    })?;
    if pending.peek().is_some() {
        return None;
    }
    Some((repaired, insert_indicators(source, &edits)?))
}

fn tab_indent(input: &str, span: Range<usize>, parent: usize) -> Option<TabIndent> {
    let (header, content) = input.get(span.clone())?.split_once('\n')?;
    let marker = header.split_ascii_whitespace().next()?;
    if !matches!(marker, "|" | "|-" | "|+" | ">" | ">-" | ">+") {
        return None;
    }
    let mut line_start = span.start + header.len() + 1;
    let mut blank_indent = 0;
    for line in content.split_inclusive('\n') {
        let line_content = line.trim_end_matches('\n');
        let body = line_content.trim_start_matches(' ');
        let indent = line_content.len() - body.len();
        if !body.is_empty() {
            // Pi rejects an implicit scalar if a leading blank line is more
            // indented than its first content line.
            let increment = indent.checked_sub(parent)?;
            return (body.starts_with('\t')
                && indent >= blank_indent
                && (1..=9).contains(&increment))
            .then_some(TabIndent {
                marker: span.start,
                tab: line_start + indent,
                parent,
                increment: increment as u8,
            });
        }
        blank_indent = blank_indent.max(indent);
        line_start += line.len();
    }
    None
}

fn insert_indicators(input: &str, edits: &[TabIndent]) -> Option<String> {
    let mut output = String::with_capacity(input.len() + edits.len());
    let mut start = 0;
    for edit in edits {
        let end = edit.marker + 1;
        output.push_str(input.get(start..end)?);
        output.push(char::from(b'0' + edit.increment));
        start = end;
    }
    output.push_str(input.get(start..)?);
    Some(output)
}

fn scan_block_scalars(input: &str, mut visit: impl FnMut(Range<usize>, usize)) -> Option<()> {
    let parser = Parser::new(input)?;
    let mut indents = Vec::new();
    loop {
        let mut token = MaybeUninit::uninit();
        // SAFETY: the parser and source are live. A successful scan initializes
        // the token. Read the scalar union only for a scalar, then free it.
        let (kind, start, end, block_scalar) = unsafe {
            if yaml_parser_scan(parser.raw, token.as_mut_ptr()).fail {
                return None;
            }
            let mut token = token.assume_init();
            let kind = token.type_;
            let start = token.start_mark;
            let end = token.end_mark;
            let block_scalar = kind == YAML_SCALAR_TOKEN
                && matches!(
                    token.data.scalar.style,
                    YAML_LITERAL_SCALAR_STYLE | YAML_FOLDED_SCALAR_STYLE
                );
            yaml_token_delete(&mut token);
            (kind, start, end, block_scalar)
        };
        match kind {
            YAML_BLOCK_SEQUENCE_START_TOKEN | YAML_BLOCK_MAPPING_START_TOKEN => {
                indents.push(start.column as usize);
            }
            YAML_BLOCK_END_TOKEN => {
                indents.pop()?;
            }
            YAML_SCALAR_TOKEN if block_scalar => visit(
                start.index as usize..end.index as usize,
                indents.last().copied().unwrap_or_default(),
            ),
            YAML_STREAM_END_TOKEN => return Some(()),
            _ => {}
        }
    }
}
