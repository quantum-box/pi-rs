use std::borrow::Cow;
use std::ffi::CStr;
use std::mem::MaybeUninit;
use std::ops::Range;

use unsafe_libyaml::*;

use super::{Event, Parser};

struct TabIndent {
    marker: usize,
    tab: usize,
    parent: usize,
    indent: usize,
    content: Range<usize>,
}

struct BlockTab {
    marker: usize,
    tab: usize,
    parent: usize,
}

struct Repair {
    input: String,
    source: String,
    next: Option<BlockTab>,
}

pub(in crate::template_resources) fn repair_implicit_tab_indent(
    input: &str,
    source: &str,
    error: &serde_yaml::Error,
) -> Option<(String, String)> {
    // serde_yaml reports an unindented first content line as a second
    // document. The root event and token below must prove this shape.
    if error.location().is_none()
        && error.to_string()
            == "deserializing from YAML containing more than one document is not supported"
    {
        return repair_bare_root_text(input, source);
    }
    let error_index = block_tab_index(input, error)?;
    if let Some(root) = repair_bare_root_tab(input, source, error_index) {
        return Some(root);
    }
    // One equal-indent scalar may be bracketed by batches of positive-indent
    // scalars. Never retry the same diagnostic or accept a partial result.
    if let Some(repair) = repair_space_indented_tabs(input, source, error_index, true) {
        return match repair.next {
            None => Some((repair.input, repair.source)),
            Some(next) => finish_equal_indent(&repair.input, &repair.source, next),
        };
    }
    let Err(ScanFailure::BlockTab(first)) = scan_block_scalars(input, |_, _| {}) else {
        return None;
    };
    if first.tab != error_index {
        return None;
    }
    finish_equal_indent(input, source, first)
}

fn finish_equal_indent(input: &str, source: &str, failure: BlockTab) -> Option<(String, String)> {
    let repair = repair_equal_indent_tab(input, source, failure)?;
    match repair.next {
        None => Some((repair.input, repair.source)),
        Some(next) => {
            let last = repair_space_indented_tabs(&repair.input, &repair.source, next.tab, false)?;
            Some((last.input, last.source))
        }
    }
}

fn block_tab_index(input: &str, error: &serde_yaml::Error) -> Option<usize> {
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

    Some(error_index)
}

fn remaining_tab(
    input: &str,
    scan: Result<(), ScanFailure>,
    verified_end: usize,
    allow_next: bool,
) -> Option<Option<BlockTab>> {
    match scan {
        Ok(()) => Some(None),
        Err(ScanFailure::BlockTab(next))
            if allow_next && next.marker >= verified_end && next.tab > next.marker =>
        {
            // Check the original diagnostic contract again on the actual
            // repair. A scratch substitution never supplies this checkpoint.
            let error = serde_yaml::from_str::<serde_yaml::Value>(input).err()?;
            (block_tab_index(input, &error)? == next.tab).then_some(Some(next))
        }
        _ => None,
    }
}

fn repair_space_indented_tabs(
    input: &str,
    source: &str,
    error_index: usize,
    allow_next: bool,
) -> Option<Repair> {
    // The scanner fails before emitting a scalar token for a leading content
    // tab. Substitute a non-space byte for the scratch scan to retain offsets.
    let mut probe = input.as_bytes().to_vec();
    for line in probe.split_mut(|byte| *byte == b'\n') {
        if let Some(first @ b'\t') = line.iter_mut().find(|byte| **byte != b' ') {
            *first = b'x';
        }
    }
    let discover = |probe: &[u8]| {
        let mut edits = Vec::new();
        let scan = scan_block_scalars(std::str::from_utf8(probe).ok()?, |span, parent| {
            edits.extend(tab_indent(input, span, parent));
        });
        (edits.first()?.tab == error_index).then_some((edits, scan.is_ok()))
    };
    let (edits, complete_probe) = match discover(&probe) {
        Some((edits, true)) => (edits, true),
        first => {
            // A substitution before flow punctuation can turn whitespace into
            // YAML content. Retry once with substitutions limited to candidates.
            let retry = restore_unrelated_tabs(input, &mut probe, error_index)
                .then(|| discover(&probe))
                .flatten();
            // A partial probe supplies only candidate edits. The actual
            // rewrite must verify every span and expose the next tab error.
            match retry {
                Some((edits, true)) => (edits, true),
                retry if allow_next => retry.or(first)?,
                _ => return None,
            }
        }
    };

    let mut expected = Vec::new();
    let repaired = rewrite(input, &edits, false, |span| expected.push(span))?;

    // When reducing indentation, the following line could be pulled into
    // the block. Require the transformed token to end at the same boundary.
    let mut pending = expected.iter().peekable();
    let mut verified_end = 0;
    let scan = scan_block_scalars(&repaired, |span, parent| {
        if let Some(edit) = pending.peek()
            && span.start == edit.marker
            && span.contains(&edit.tab)
            && parent == edit.parent
            && edit.end.is_none_or(|end| end == span.end)
        {
            verified_end = span.end;
            pending.next();
        }
    });
    if pending.peek().is_some() {
        return None;
    }
    let next = remaining_tab(&repaired, scan, verified_end, allow_next)?;
    if !complete_probe && next.is_none() {
        return None;
    }
    if next.is_some() {
        let prefix = edits.last()?.content.end;
        if source.get(..prefix)? != input.get(..prefix)? {
            return None;
        }
    }

    // The metadata pass omits the fence newline. The keep-chomp path may
    // also trim an all-space line from the validation input.
    let mut extend_last = false;
    if let Some(last_deep) = edits
        .iter()
        .rev()
        .find(|edit| edit.indent > edit.parent + 9)
    {
        let shared = last_deep.content.end.min(source.len());
        if source.get(..shared)? != input.get(..shared)?
            || !matches!(input.get(shared..last_deep.content.end)?, "" | "\n")
        {
            return None;
        }
        extend_last = last_deep.content.end == input.len()
            && input.ends_with('\n')
            && source
                .strip_prefix(input)
                .is_some_and(|tail| !tail.is_empty() && tail.bytes().all(|byte| byte == b' '));
    }
    Some(Repair {
        input: repaired,
        source: rewrite(source, &edits, extend_last, |_| {})?,
        next,
    })
}

fn restore_unrelated_tabs(input: &str, probe: &mut [u8], error_index: usize) -> bool {
    let mut restored = false;
    let mut after_header = false;
    let mut offset = 0;
    for (original, scratch) in input
        .split('\n')
        .zip(probe.split_mut(|byte| *byte == b'\n'))
    {
        let start = offset;
        offset += original.len() + 1;
        let Some(column) = original.bytes().position(|byte| byte != b' ') else {
            continue;
        };
        if !after_header && start + column != error_index && original.as_bytes()[column] == b'\t' {
            scratch[column] = b'\t';
            restored = true;
        }
        // This hint only selects scratch substitutions. The existing
        // token and span checks determine whether an edit can be used.
        after_header = before_header_comment(original)
            .split_ascii_whitespace()
            .last()
            .is_some_and(is_implicit_marker);
    }
    restored
}

// Skip single-line quoted keys and properties when finding a header comment.
// This is only a hint for the second scratch scan.
fn before_header_comment(line: &str) -> &str {
    let mut bytes = line.bytes().enumerate().peekable();
    let mut previous = b' ';
    while let Some((index, byte)) = bytes.next() {
        if previous.is_ascii_whitespace() {
            if byte == b'#' {
                return &line[..index];
            }
            if matches!(byte, b'\'' | b'"') {
                while let Some((_, content)) = bytes.next() {
                    match (byte, content) {
                        (b'"', b'\\') => {
                            bytes.next();
                        }
                        (b'\'', b'\'') if bytes.next_if(|&(_, next)| next == b'\'').is_some() => {}
                        (_, closing) if closing == byte => break,
                        _ => {}
                    }
                }
            }
        }
        previous = byte;
    }
    line
}

fn is_implicit_marker(marker: &str) -> bool {
    matches!(marker, "|" | "|-" | "|+" | ">" | ">-" | ">+")
}

fn implicit_block(source: &str) -> Option<(&str, &str)> {
    let (header, content) = source.split_once('\n')?;
    is_implicit_marker(header.split_ascii_whitespace().next()?).then_some((header, content))
}

fn tab_indent(input: &str, span: Range<usize>, parent: usize) -> Option<TabIndent> {
    let (header, content) = implicit_block(input.get(span.clone())?)?;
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
            return (body.starts_with('\t') && indent >= blank_indent && increment > 0).then_some(
                TabIndent {
                    marker: span.start,
                    tab: line_start + indent,
                    parent,
                    indent,
                    content: span.start + header.len() + 1..span.end,
                },
            );
        }
        blank_indent = blank_indent.max(indent);
        line_start += line.len();
    }
    None
}

struct Expected {
    marker: usize,
    tab: usize,
    parent: usize,
    end: Option<usize>,
}

fn rewrite(
    input: &str,
    edits: &[TabIndent],
    extend_last: bool,
    mut expected: impl FnMut(Expected),
) -> Option<String> {
    let mut output = String::with_capacity(input.len() + edits.len());
    let mut start = 0;
    for (index, edit) in edits.iter().enumerate() {
        let increment = edit.indent - edit.parent;
        let after_marker = edit.marker + 1;
        output.push_str(input.get(start..after_marker)?);
        let marker = output.len() - 1;
        output.push(char::from(b'0' + increment.min(9) as u8));
        start = after_marker;

        let mut tab = output.len() + (edit.tab - start);
        let mut end = None;
        if increment > 9 {
            let content_end = if extend_last && index + 1 == edits.len() {
                input.len()
            } else {
                edit.content.end.min(input.len())
            };
            output.push_str(input.get(start..edit.content.start)?);
            let content = input.get(edit.content.start..content_end)?;
            if content.contains(['\u{0085}', '\u{2028}', '\u{2029}']) {
                return None;
            }
            let reduce = increment - 9;
            let mut line_start = edit.content.start;
            for line in content.split_inclusive('\n') {
                let rest = line.trim_start_matches(' ');
                let spaces = line.len() - rest.len();
                if !matches!(rest, "" | "\n") && spaces < edit.indent {
                    return None;
                }
                let line_end = line_start + line.len();
                let mut cut = spaces.min(reduce);
                if cut == line.len() && line_end == input.len() {
                    // Keep the unfinished all-space line visible to the metadata
                    // pass so it can account for the validation fence newline.
                    cut = cut.saturating_sub(1);
                }
                if (line_start..line_end).contains(&edit.tab) {
                    tab = output.len() + (edit.tab - line_start - cut);
                }
                output.push_str(&line[cut..]);
                line_start = line_end;
            }
            start = content_end;
            end = Some(output.len());
        }
        expected(Expected {
            marker,
            tab,
            parent: edit.parent,
            end,
        });
    }
    output.push_str(input.get(start..)?);
    Some(output)
}

enum ScanFailure {
    Other,
    BlockTab(BlockTab),
}

impl ScanFailure {
    fn read(parser: &Parser<'_>, parent: usize) -> Self {
        // SAFETY: the scanner has failed on this live parser. For the matching
        // scanner error, problem and context point to static C strings.
        unsafe {
            let raw = &*parser.raw;
            if raw.error == YAML_SCANNER_ERROR
                && !raw.context.is_null()
                && !raw.problem.is_null()
                && CStr::from_ptr(raw.context.cast()).to_bytes() == b"while scanning a block scalar"
                && CStr::from_ptr(raw.problem.cast()).to_bytes()
                    == b"found a tab character where an indentation space is expected"
            {
                Self::BlockTab(BlockTab {
                    marker: raw.context_mark.index as usize,
                    tab: raw.problem_mark.index as usize,
                    parent,
                })
            } else {
                Self::Other
            }
        }
    }
}

fn scan_block_scalars(
    input: &str,
    mut visit: impl FnMut(Range<usize>, usize),
) -> Result<(), ScanFailure> {
    let parser = Parser::new(input).ok_or(ScanFailure::Other)?;
    let mut indents = Vec::new();
    loop {
        let mut token = MaybeUninit::uninit();
        // SAFETY: the parser and source are live. A successful scan initializes
        // the token. Read the scalar union only for a scalar, then free it.
        let (kind, start, end, block_scalar) = unsafe {
            if yaml_parser_scan(parser.raw, token.as_mut_ptr()).fail {
                return Err(ScanFailure::read(
                    &parser,
                    indents.last().copied().unwrap_or_default(),
                ));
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
                indents.pop().ok_or(ScanFailure::Other)?;
            }
            YAML_SCALAR_TOKEN if block_scalar => visit(
                start.index as usize..end.index as usize,
                indents.last().copied().unwrap_or_default(),
            ),
            YAML_STREAM_END_TOKEN => return Ok(()),
            _ => {}
        }
    }
}

fn repair_equal_indent_tab(
    input: &str,
    source: &str,
    BlockTab {
        marker,
        tab: offending_tab,
        parent,
    }: BlockTab,
) -> Option<Repair> {
    if parent == 0 {
        return None;
    }
    let (header, content) = implicit_block(input.get(marker..)?)?;
    let content_start = marker + header.len() + 1;
    let mut end = content_start;
    let mut seen_tab = false;
    let mut comment_start = None;
    let mut resume = None;
    for line in content.split_inclusive('\n') {
        let line_body = line.strip_suffix('\n').unwrap_or(line);
        let after_spaces = line_body.trim_start_matches(' ');
        let spaces = line_body.len() - after_spaces.len();
        if after_spaces.starts_with('\t') {
            let next_token = after_spaces.trim_start_matches([' ', '\t']);
            if (!next_token.is_empty() && !next_token.starts_with('#'))
                || spaces < parent
                || (!seen_tab && (spaces != parent || end + spaces != offending_tab))
            {
                return None;
            }
            seen_tab = true;
            if !next_token.is_empty() {
                comment_start = Some(end + line_body.len() - next_token.len());
            }
        } else if seen_tab && spaces != 0 && after_spaces.starts_with('#') {
            // Pi consumes the leading spaces before the comment with the tab
            // run. Only an over-indented prefix contributes scalar content.
            resume = Some(end + spaces);
            if spaces <= parent {
                break;
            }
            comment_start = resume;
        } else if !after_spaces.is_empty() {
            // Pi consumes a sibling's same-indent spaces with the tab run.
            // It lexes the sibling token from column zero.
            if spaces != 0 && (spaces != parent || after_spaces.starts_with('#')) {
                return None;
            }
            resume = Some(end + spaces);
            break;
        } else if !seen_tab && spaces > parent {
            return None;
        }
        end += line.len();
        if comment_start.is_some() {
            break;
        }
    }
    if !seen_tab {
        return None;
    }
    let resume = resume.unwrap_or(end);
    let (repaired, repaired_end) = lift_whitespace(
        input,
        marker,
        content_start..end,
        resume,
        parent,
        comment_start,
    )?;
    let mut verified = false;
    let scan = scan_block_scalars(&repaired, |span, indent| {
        verified |= span.start == marker && span.end == repaired_end && indent == parent;
    });
    if !verified {
        return None;
    }
    let shared_resume = resume.min(source.len());
    if source.get(..shared_resume)? != input.get(..shared_resume)?
        || !matches!(input.get(shared_resume..resume)?, "" | "\n")
    {
        return None;
    }
    let next = remaining_tab(&repaired, scan, repaired_end, true)?;
    Some(Repair {
        input: repaired,
        source: lift_whitespace(
            source,
            marker,
            content_start..end.min(source.len()),
            shared_resume,
            parent,
            comment_start,
        )?
        .0,
        next,
    })
}

fn lift_whitespace(
    input: &str,
    marker: usize,
    content: Range<usize>,
    resume: usize,
    parent: usize,
    comment_start: Option<usize>,
) -> Option<(String, usize)> {
    let mut lifted = String::with_capacity(input.len());
    lifted.push_str(input.get(..marker + 1)?);
    lifted.push('1');
    lifted.push_str(input.get(marker + 1..content.start)?);
    let whitespace_end = comment_start.unwrap_or(content.end);
    for line in input
        .get(content.start..whitespace_end)?
        .split_inclusive('\n')
    {
        let spaces = line.len() - line.trim_start_matches(' ').len();
        if spaces >= parent {
            lifted.push(' ');
        }
        lifted.push_str(line);
    }
    if comment_start.is_some()
        && (resume < content.end || input.get(content.clone())?.ends_with('\n'))
    {
        lifted.push('\n');
    }
    let end = lifted.len();
    lifted.push_str(input.get(resume..)?);
    Some((lifted, end))
}

// Pi allows an implicit indentation of zero for a bare document-root block
// scalar. libyaml always imposes at least one space. Validate the real header
// as a root node before lifting the block, and leave any document boundary
// visible to the ordinary whole-document parser.
fn repair_bare_root_tab(
    input: &str,
    source: &str,
    offending_tab: usize,
) -> Option<(String, String)> {
    if input.as_bytes().get(offending_tab.checked_sub(1)?) != Some(&b'\n') {
        return None;
    }
    let Err(ScanFailure::BlockTab(BlockTab {
        marker,
        tab,
        parent: 0,
    })) = scan_block_scalars(input, |_, _| {})
    else {
        return None;
    };
    if tab != offending_tab {
        return None;
    }
    let (header, content) = implicit_block(input.get(marker..)?)?;
    let start = marker + header.len() + 1;
    // With zero indentation, a leading blank line may not contain spaces.
    if start + content.bytes().take_while(|byte| *byte == b'\n').count() != tab {
        return None;
    }
    let node = bare_root_block(input.get(..start)?)?;
    if node.0.start_mark.index as usize > marker || node.0.end_mark.index as usize != start {
        return None;
    }
    // SAFETY: bare_root_block returned a scalar event. Its tag remains live.
    let allow_non_breaks = unsafe {
        let tag = node.0.data.scalar.tag;
        tag.is_null() || CStr::from_ptr(tag.cast()).to_bytes() == b"tag:yaml.org,2002:str"
    };
    lift_bare_root(input, source, marker, start, allow_non_breaks)
}

fn repair_bare_root_text(input: &str, source: &str) -> Option<(String, String)> {
    let node = bare_root_block(input)?;
    // SAFETY: bare_root_block returned a scalar event, and event-owned tag
    // bytes remain live while the event is retained.
    unsafe {
        let tag = node.0.data.scalar.tag;
        if !tag.is_null() {
            let tag = CStr::from_ptr(tag.cast()).to_bytes();
            if !tag.starts_with(b"!")
                && !matches!(tag, b"tag:yaml.org,2002:str" | b"tag:yaml.org,2002:binary")
            {
                return None;
            }
        }
    }
    let root = node.0.start_mark.index as usize..node.0.end_mark.index as usize;
    let prefix = input.get(..root.end)?;
    let rest = input.get(root.end..)?;
    if !prefix.ends_with('\n')
        || rest
            .bytes()
            .next()
            .is_none_or(|byte| byte.is_ascii_whitespace() || byte == b'#')
        || document_boundary(rest)
    {
        return None;
    }

    // The event may start at a tag or anchor on an earlier line. Scan this
    // single prefix for the real block marker. Never try successive prefixes.
    let mut marker = None;
    scan_block_scalars(prefix, |span, parent| {
        if parent == 0 && root.contains(&span.start) && span.end == root.end {
            marker = Some(span.start);
        }
    })
    .ok()?;
    let marker = marker?;
    let (header, _) = implicit_block(input.get(marker..)?)?;
    let start = marker + header.len() + 1;
    // Only a block cut off before its first content line is recoverable.
    // A space-indented leading blank or real content sets a different indent.
    if !input
        .get(start..root.end)?
        .bytes()
        .all(|byte| byte == b'\n')
    {
        return None;
    }
    lift_bare_root(input, source, marker, start, false)
}

fn lift_bare_root(
    input: &str,
    source: &str,
    marker: usize,
    start: usize,
    allow_non_breaks: bool,
) -> Option<(String, String)> {
    let mut end = start;
    let mut has_non_breaks = false;
    for line in input.get(start..)?.split_inclusive('\n') {
        if document_boundary(line) {
            break;
        }
        if line.contains(['\u{0085}', '\u{2028}', '\u{2029}']) {
            if !allow_non_breaks {
                return None;
            }
            has_non_breaks = true;
        }
        end += line.len();
    }

    let shared = end.min(source.len());
    if input.get(..shared)? != source.get(..shared)?
        || !matches!(input.get(shared..end)?, "" | "\n")
    {
        return None;
    }
    let validation = if has_non_breaks {
        // YAML 1.2 treats these as content, while libyaml treats them as
        // breaks. Replace them only in the validation copy of this verified
        // bare root string. The scalar has no metadata keys. The replacements
        // have the same byte width and leave the real trailer and all other
        // characters visible to the whole-document parser.
        let mut validation = input.to_owned();
        let payload = input
            .get(start..end)?
            .replace('\u{0085}', "xx")
            .replace(['\u{2028}', '\u{2029}'], "xxx");
        validation.replace_range(start..end, &payload);
        Cow::Owned(validation)
    } else {
        Cow::Borrowed(input)
    };
    Some((
        lift_whitespace(&validation, marker, start..end, end, 0, None)?.0,
        lift_whitespace(source, marker, start..shared, shared, 0, None)?.0,
    ))
}

fn document_boundary(line: &str) -> bool {
    line.strip_prefix("...")
        .or_else(|| line.strip_prefix("---"))
        .is_some_and(|tail| tail.is_empty() || tail.starts_with([' ', '\t', '\n']))
}

fn bare_root_block(input: &str) -> Option<Event> {
    let mut parser = Parser::new(input)?;
    if parser.next_event()?.0.type_ != YAML_STREAM_START_EVENT
        || parser.next_event()?.0.type_ != YAML_DOCUMENT_START_EVENT
    {
        return None;
    }
    let node = parser.next_event()?;
    if node.0.type_ != YAML_SCALAR_EVENT {
        return None;
    }
    // SAFETY: the event type was checked before accessing the scalar union.
    let style = unsafe { node.0.data.scalar.style };
    matches!(style, YAML_LITERAL_SCALAR_STYLE | YAML_FOLDED_SCALAR_STYLE).then_some(node)
}
