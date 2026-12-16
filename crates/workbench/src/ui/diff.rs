//! Render native unified edit results with line numbers and word-level changes.
use unicode_segmentation::UnicodeSegmentation;

use super::{
    cell_width::{grapheme_width, text_width},
    render::{Line, Span, wrap, wrap_words},
    theme::Theme,
};
mod word_diff;
use word_diff::Tag;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Text,
    Context,
    Removed,
    Added,
}
struct Row {
    kind: Kind,
    number: Option<usize>,
    text: String,
    explicit_prefix: Option<String>,
}
impl Row {
    fn color(&self) -> &'static str {
        match self.kind {
            Kind::Removed => "toolDiffRemoved",
            Kind::Added => "toolDiffAdded",
            _ => "toolDiffContext",
        }
    }
    fn prefix(&self, digits: usize) -> String {
        if let Some(prefix) = &self.explicit_prefix {
            return prefix.clone();
        }
        let marker = match self.kind {
            Kind::Removed => '-',
            Kind::Added => '+',
            _ => ' ',
        };
        self.number
            .map_or_else(String::new, |number| format!("{marker}{number:>digits$} "))
    }
}
fn rows(text: &str) -> Vec<Row> {
    let mut position = None;
    text.split('\n')
        .map(|line| {
            if line.starts_with("@@ ") {
                let mut ranges = line.split_whitespace().skip(1);
                let start = |part: &str| part.get(1..)?.split(',').next()?.parse::<usize>().ok();
                position = ranges
                    .next()
                    .and_then(start)
                    .zip(ranges.next().and_then(start));
            }
            let kind = match (position, line.as_bytes().first()) {
                (Some(_), Some(b'-')) => Kind::Removed,
                (Some(_), Some(b'+')) => Kind::Added,
                (Some(_), Some(b' ')) => Kind::Context,
                _ => Kind::Text,
            };
            let number = position.as_mut().and_then(|(old, new)| match kind {
                Kind::Removed => {
                    let number = *old;
                    *old = old.saturating_add(1);
                    Some(number)
                }
                Kind::Added => {
                    let number = *new;
                    *new = new.saturating_add(1);
                    Some(number)
                }
                Kind::Context => {
                    let number = *new;
                    *old = old.saturating_add(1);
                    *new = new.saturating_add(1);
                    Some(number)
                }
                Kind::Text => None,
            });
            Row {
                kind,
                number,
                explicit_prefix: None,
                text: if number.is_some() { &line[1..] } else { line }.replace('\t', "   "),
            }
        })
        .collect()
}
fn changed_span(text: &str, row: &Row, theme: &Theme, changed: bool, first: bool) -> Vec<Span> {
    if !changed {
        return vec![Span::themed(text, theme, row.color())];
    }
    let trimmed = if first {
        text.trim_start_matches(word_diff::ws)
    } else {
        text
    };
    let mut spans = vec![Span::themed(
        &text[..text.len() - trimmed.len()],
        theme,
        row.color(),
    )];
    let mut span = Span::themed(trimmed, theme, row.color());
    span.inverse = true;
    spans.push(span);
    spans
}
pub fn render(text: &str, theme: &Theme, width: usize) -> Vec<Line> {
    let rows = rows(text);
    let digits = rows
        .iter()
        .filter_map(|row| row.number)
        .max()
        .unwrap_or(1)
        .to_string()
        .len();
    render_rows(&rows, digits, theme, width, wrap, |_, _| {})
}

pub fn render_numbered(text: &str, theme: &Theme, width: usize) -> Vec<Line> {
    render_rows(&numbered_rows(text), 1, theme, width, wrap_words, |_, _| {})
}

pub(super) fn render_numbered_preview(
    text: &str,
    theme: &Theme,
    width: usize,
    height: usize,
) -> Vec<Line> {
    let rows = numbered_rows(text);
    let (mut removed, mut added) = (None, None);
    let lines = render_rows(&rows, 1, theme, width, wrap_words, |index, start| {
        match rows[index].kind {
            Kind::Removed => removed.get_or_insert((index, start)),
            Kind::Added => added.get_or_insert((index, start)),
            _ => return,
        };
    });
    if lines.len() <= height {
        return lines;
    }
    if height == 0 {
        return Vec::new();
    }
    let gap = || Line::themed("...", theme, "toolDiffContext");
    let focused = match (removed, added) {
        (Some((old, old_start)), Some((new, new_start)))
            if height >= 2
                && new > old
                && (rows[old..new].iter().all(|row| row.kind == Kind::Removed)
                    || (new == old + 2
                        && rows[old + 1].kind == Kind::Text
                        && rows[old + 1].text == " ..."
                        && rows[old].prefix(1)[1..].trim() == rows[new].prefix(1)[1..].trim())) =>
        {
            let shared = rows[old]
                .text
                .graphemes(true)
                .zip(rows[new].text.graphemes(true))
                .take_while(|(old, new)| old == new)
                .map(|(glyph, _)| glyph.len())
                .sum();
            focus_wrapped_changes(
                &[
                    (&rows[old], &lines[old_start]),
                    (&rows[new], &lines[new_start]),
                ],
                shared,
                width,
            )
        }
        (Some((index, start)), None) | (None, Some((index, start))) => {
            let row = &rows[index];
            let first_text = row
                .text
                .grapheme_indices(true)
                .find(|(_, glyph)| !glyph.trim().is_empty())
                .map_or(0, |(offset, _)| offset);
            // A one-sided diff has room for height - 1 lines before the gap.
            // Keep that window when the wrapped text is already visible so
            // later edits and context retain all of their available rows.
            let continuation_visible = lines[start + 1..]
                .iter()
                .take(height.saturating_sub(2))
                .any(|line| line.spans.iter().any(|span| !span.text.trim().is_empty()));
            if continuation_visible {
                None
            } else {
                focus_wrapped_changes(&[(row, &lines[start])], first_text, width)
            }
        }
        _ => None,
    };
    if let Some(focused) = focused {
        let mut excerpt = render_rows(&focused, 1, theme, width, wrap_words, |_, _| {});
        if height > focused.len() {
            excerpt.push(gap());
        }
        return excerpt;
    }

    let mut changes = [
        removed.map(|(_, start)| start),
        added.map(|(_, start)| start),
    ];
    changes.sort_unstable();
    let mut changes = changes.into_iter().flatten();
    let first = changes.next().unwrap_or(0);
    let second = changes.next();
    let show_gap = height > 1 + usize::from(second.is_some());
    let count = height - usize::from(show_gap);
    if let Some(second) = second.filter(|&second| second - first >= count)
        && count >= 2
    {
        // These changes cannot share a contiguous window. Sample both sides in order.
        let tail = (count / 2).min(lines.len() - second);
        let mut excerpt = Vec::with_capacity(height);
        excerpt.extend_from_slice(&lines[first..first + count - tail]);
        if show_gap {
            excerpt.push(gap());
        }
        excerpt.extend_from_slice(&lines[second..second + tail]);
        return excerpt;
    }

    let start = first.min(lines.len() - count);
    let end = start + count;
    let mut excerpt = lines[start..end].to_vec();
    if show_gap {
        if end < lines.len() {
            excerpt.push(gap());
        } else {
            excerpt.insert(0, gap());
        }
    }
    excerpt
}

fn focus_wrapped_changes(sides: &[(&Row, &Line)], change: usize, width: usize) -> Option<Vec<Row>> {
    // A word can wrap as a unit even when its first changed grapheme would
    // fit beside the gutter. Check the rows that the excerpt would show.
    if sides.iter().all(|&(row, first_line)| {
        let change_end = row.text[change..]
            .graphemes(true)
            .next()
            .map_or(change, |glyph| change + glyph.len());
        if change_end == 0 {
            return true;
        }
        let visible: String = first_line
            .spans
            .iter()
            .map(|span| span.text.as_str())
            .collect();
        visible
            .strip_prefix(row.prefix(1).as_str())
            .is_some_and(|text| text.starts_with(&row.text[..change_end]))
    }) {
        return None;
    }

    let change_width = sides
        .iter()
        .filter_map(|(row, _)| row.text[change..].graphemes(true).next())
        .map(grapheme_width)
        .max()?;
    // Leave enough cells for the first changed grapheme on each side.
    let gutter = sides
        .iter()
        .map(|(row, _)| text_width(&row.prefix(1)))
        .max()?;
    let available = width.checked_sub(gutter)?;
    let marker = if change > 0 && available >= change_width + text_width("… ") {
        "… "
    } else {
        ""
    };
    let available = available - text_width(marker);
    let context_width = (available.checked_sub(change_width)? / 3).min(12);
    let mut cells = 0;
    let mut start = change;
    for (offset, glyph) in sides.first()?.0.text[..change].grapheme_indices(true).rev() {
        cells += grapheme_width(glyph);
        if cells > context_width {
            break;
        }
        start = offset;
    }

    let excerpt = |row: &Row| {
        let mut text = marker.to_owned();
        let mut cells = 0;
        for glyph in row.text[start..].graphemes(true) {
            let size = grapheme_width(glyph);
            if cells + size > available {
                if cells < available {
                    text.push('…');
                }
                break;
            }
            cells += size;
            text.push_str(glyph);
        }
        Row {
            kind: row.kind,
            number: row.number,
            text,
            explicit_prefix: row.explicit_prefix.clone(),
        }
    };
    Some(sides.iter().map(|(row, _)| excerpt(row)).collect())
}

fn numbered_rows(text: &str) -> Vec<Row> {
    // Pi parses the display gutter on each line independently, including empty
    // line numbers. Preserve that gutter instead of normalizing its padding.
    // JavaScript's \s includes the BOM and excludes U+0085; its dot also
    // excludes CR and Unicode line separators.
    static DIFF_LINE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(concat!(
            r"^([+\-\x{0009}-\x{000D}\x{0020}\x{00A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}\x{FEFF}])",
            r"([\x{0009}-\x{000D}\x{0020}\x{00A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}\x{FEFF}]*[0-9]*)",
            r"[\x{0009}-\x{000D}\x{0020}\x{00A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}\x{FEFF}]",
            r"([^\r\n\x{2028}\x{2029}]*)$"
        )).unwrap()
    });
    text.split('\n')
        .map(|line| {
            if let Some(captures) = DIFF_LINE.captures(line) {
                let marker = &captures[1];
                let kind = match marker {
                    "-" => Kind::Removed,
                    "+" => Kind::Added,
                    _ => Kind::Context,
                };
                let marker = if kind == Kind::Context { " " } else { marker };
                return Row {
                    kind,
                    number: None,
                    explicit_prefix: Some(format!("{marker}{} ", &captures[2])),
                    text: captures[3].replace('\t', "   "),
                };
            }
            Row {
                kind: Kind::Text,
                number: None,
                explicit_prefix: None,
                text: line.into(),
            }
        })
        .collect()
}

fn render_rows(
    rows: &[Row],
    digits: usize,
    theme: &Theme,
    width: usize,
    wrap_row: fn(&[Span], usize) -> Vec<Line>,
    mut on_row: impl FnMut(usize, usize),
) -> Vec<Line> {
    let mut lines = Vec::new();
    let mut index = 0;
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(100);
    while index < rows.len() {
        let row = &rows[index];
        on_row(index, lines.len());
        let paired = std::time::Instant::now() < deadline
            && row.kind == Kind::Removed
            && rows
                .get(index + 1)
                .is_some_and(|row| row.kind == Kind::Added)
            && (index == 0 || rows[index - 1].kind != Kind::Removed)
            && rows
                .get(index + 2)
                .is_none_or(|row| row.kind != Kind::Added);
        let changes = paired
            .then(|| word_diff::diff_lines(&row.text, &rows[index + 1].text, deadline))
            .flatten();
        if let Some((indent, changes)) = changes {
            let added = &rows[index + 1];
            let mut removed_spans = vec![Span::themed(
                format!("{}{indent}", row.prefix(digits)),
                theme,
                row.color(),
            )];
            let mut added_spans = vec![Span::themed(
                format!("{}{indent}", added.prefix(digits)),
                theme,
                added.color(),
            )];
            let (mut first_removed, mut first_added) = (true, true);
            for change in changes {
                if change.tag != Tag::Insert {
                    removed_spans.extend(changed_span(
                        &change.text,
                        row,
                        theme,
                        change.tag == Tag::Delete,
                        first_removed,
                    ));
                    if change.tag == Tag::Delete {
                        first_removed = false;
                    }
                }
                if change.tag != Tag::Delete {
                    added_spans.extend(changed_span(
                        &change.text,
                        added,
                        theme,
                        change.tag == Tag::Insert,
                        first_added,
                    ));
                    if change.tag == Tag::Insert {
                        first_added = false;
                    }
                }
            }
            lines.extend(wrap_row(&removed_spans, width));
            on_row(index + 1, lines.len());
            lines.extend(wrap_row(&added_spans, width));
            index += 2;
        } else {
            lines.extend(wrap_row(
                &[Span::themed(
                    format!("{}{}", row.prefix(digits), row.text),
                    theme,
                    row.color(),
                )],
                width,
            ));
            index += 1;
        }
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn numbered_edit_preview_keeps_both_change_markers_when_a_line_wraps() {
        let theme = Theme::system();
        let preview = "-1 removed-content-that-wraps\n+1 added-content-that-wraps";
        let rows = render_numbered_preview(preview, &theme, 12, 2);
        assert_eq!(rows.len(), 2);
        assert!(rows[0].spans[0].text.starts_with("-1"));
        assert!(rows[1].spans[0].text.starts_with("+1"));

        let preview = " 1 context-that-wraps\n+2 added-content-that-wraps";
        let rows = render_numbered_preview(preview, &theme, 12, 2);
        assert!(rows[0].spans[0].text.starts_with("+2"));
    }

    #[test]
    fn clipped_numbered_preview_shows_the_two_changes_after_a_common_prefix() {
        let theme = Theme::system();
        let prefix = "猫e\u{301}".repeat(512);
        for (between, after) in [
            ("", ""),
            (" ...\n", ""),
            ("- 2 second-before\n", "\n+ 2 second-after"),
        ] {
            let diff = format!("- 1 {prefix}前suffix\n{between}+ 1 {prefix}後suffix{after}");
            let rows = render_numbered_preview(&diff, &theme, 24, 2);
            let text = |row: &Line| {
                row.spans
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect::<String>()
            };
            assert_eq!(rows.len(), 2);
            let old = text(&rows[0]);
            let new = text(&rows[1]);
            assert!(old.starts_with("- 1 … ") && old.contains("前"), "{old}");
            assert!(new.starts_with("+ 1 … ") && new.contains("後"), "{new}");
            assert!(text_width(&old) <= 24 && text_width(&new) <= 24);
            assert!(!old.contains('\u{fffd}') && !new.contains('\u{fffd}'));

            let full = render_numbered(&diff, &theme, 24);
            let fitting = render_numbered_preview(&diff, &theme, 24, full.len());
            assert_eq!(
                fitting.iter().map(text).collect::<Vec<_>>(),
                full.iter().map(text).collect::<Vec<_>>(),
            );
        }
    }

    #[test]
    fn clipped_numbered_preview_shows_changes_in_unbroken_words() {
        let theme = Theme::system();
        let prefix = "x".repeat(20);
        let suffix = "x".repeat(100);
        for (between, after) in [("", ""), ("-2 second-before\n", "\n+2 second-after")] {
            let diff = format!("-1 {prefix}A{suffix}\n{between}+1 {prefix}B{suffix}{after}");
            let text = |row: &Line| -> String {
                row.spans.iter().map(|span| span.text.as_str()).collect()
            };
            let full = render_numbered(&diff, &theme, 77);
            assert_eq!(text(&full[0]), "-1");
            assert!(full.iter().any(|row| text(row) == "+1"));

            let preview = render_numbered_preview(&diff, &theme, 77, 2);
            assert_eq!(preview.len(), 2);
            let old = text(&preview[0]);
            let new = text(&preview[1]);
            assert!(old.starts_with("-1 ") && old.contains('A'), "{old}");
            assert!(new.starts_with("+1 ") && new.contains('B'), "{new}");

            let narrow = render_numbered_preview(&diff, &theme, 4, 2);
            assert_eq!(
                narrow.iter().map(text).collect::<Vec<_>>(),
                ["-1 A", "+1 B"]
            );
        }
    }

    #[test]
    fn clipped_numbered_preview_shows_text_in_one_sided_edits() {
        let theme = Theme::system();
        let text =
            |row: &Line| -> String { row.spans.iter().map(|span| span.text.as_str()).collect() };
        for (gutter, start) in [("+2", "added"), ("-2", "removed")] {
            for indent in ["", "   "] {
                let diff = format!(" 1 anchor\n{gutter} {indent}{start}{}", "x".repeat(120));
                let full = render_numbered(&diff, &theme, 77);
                assert_eq!(text(&full[1]), gutter);

                for height in [1, 2] {
                    let preview = render_numbered_preview(&diff, &theme, 77, height);
                    let first = text(&preview[0]);
                    assert_eq!(preview.len(), height);
                    assert!(
                        first.starts_with(gutter) && first.contains(start),
                        "{first}"
                    );
                    assert!(text_width(&first) <= 77, "{first}");
                }

                let narrow = render_numbered_preview(&diff, &theme, 4, 1);
                assert_eq!(text(&narrow[0]), format!("{gutter} {}", &start[..1]));
            }
        }
    }

    #[test]
    fn one_sided_preview_keeps_edits_after_a_wrapped_line() {
        let theme = Theme::system();
        let text =
            |row: &Line| -> String { row.spans.iter().map(|span| span.text.as_str()).collect() };
        for sign in ['+', '-'] {
            let long = "x".repeat(75);
            let diff = format!(" 1 anchor\n{sign}2 {long}\n{sign}3 important\n 4 tail");
            let preview = render_numbered_preview(&diff, &theme, 77, 4);
            assert_eq!(preview.len(), 4);
            assert_eq!(text(&preview[0]), format!("{sign}2"));
            assert_eq!(text(&preview[1]).trim(), long);
            assert_eq!(text(&preview[2]), format!("{sign}3 important"));
            assert_eq!(text(&preview[3]), "...");
        }
    }

    #[test]
    fn numbered_diff_wraps_words_and_keeps_highlighting_across_rows() {
        let theme = Theme::system();
        let text = |line: &Line| {
            line.spans
                .iter()
                .map(|span| span.text.as_str())
                .collect::<String>()
        };
        for (source, width, expected) in [
            ("-1 red blue", 8, vec!["-1 red", "blue"]),
            ("+1 red chartreuse", 8, vec!["+1 red", "chartreu", "se"]),
            ("-9     alpha  beta", 8, vec!["-9", "alpha", "beta"]),
            ("+1 abc 日本語 test", 9, vec!["+1 abc 日", "本語 test"]),
            ("+1 🧑‍💻 after", 8, vec!["+1 🧑‍💻", "after"]),
        ] {
            let rows = render_numbered(source, &theme, width);
            assert_eq!(rows.iter().map(text).collect::<Vec<_>>(), expected);
        }
        let rows = render_numbered(
            "-1 first oldword suffix\n+1 first newword suffix",
            &theme,
            10,
        );
        assert_eq!(
            rows.iter().map(text).collect::<Vec<_>>(),
            [
                "-1 first", "oldword", "suffix", "+1 first", "newword", "suffix"
            ]
        );
        assert!(
            rows[1]
                .spans
                .iter()
                .all(|span| span.inverse && span.color == theme.color("toolDiffRemoved"))
        );
        assert!(
            rows[4]
                .spans
                .iter()
                .all(|span| span.inverse && span.color == theme.color("toolDiffAdded"))
        );
        assert!(rows[5].spans.iter().all(|span| !span.inverse));
    }

    #[test]
    fn grouped_changes_match_pi_whitespace_highlighting() {
        let lines = render_numbered("-1 A x B y\n+1 A  c B  d", &Theme::system(), 80);
        let highlighted = |line: &Line| {
            line.spans
                .iter()
                .filter(|s| s.inverse)
                .map(|s| s.text.as_str())
                .collect::<String>()
        };
        assert_eq!(highlighted(&lines[0]), "xy");
        assert_eq!(highlighted(&lines[1]), "c d");
        assert_eq!(
            lines[1]
                .spans
                .iter()
                .map(|s| s.text.as_str())
                .collect::<String>(),
            "+1 A  c B  d"
        );

        let lines = render_numbered("-1 abc def\n+1 xyz ghi", &Theme::system(), 80);
        assert_eq!(highlighted(&lines[0]), "abc def");
        assert_eq!(highlighted(&lines[1]), "xyz ghi");
    }
    #[test]
    fn numbered_diff_preserves_indent_without_inverting_it() {
        for source in [
            include_str!("../../assets/themes/dark.json"),
            include_str!("../../assets/themes/light.json"),
        ] {
            let theme = Theme::parse(source, None).unwrap();
            for (old, new, expected_old, expected_new, removed, added) in [
                (
                    "    foo",
                    "    bar foo",
                    "    foo",
                    "    bar foo",
                    "",
                    "bar ",
                ),
                ("  foo", "    bar foo", "  foo", "    bar foo", "", "bar "),
                ("\tfoo", "   bar foo", "   foo", "   bar foo", "", "bar "),
                (
                    "  old suffix",
                    "   new suffix",
                    "  old suffix",
                    "   new suffix",
                    "old",
                    "new",
                ),
            ] {
                let rows = render_numbered(&format!("- 12 {old}\n+ 13 {new}"), &theme, 80);
                assert_eq!(rows.len(), 2);
                for (row, expected, changed, role) in [
                    (
                        &rows[0],
                        format!("- 12 {expected_old}"),
                        removed,
                        "toolDiffRemoved",
                    ),
                    (
                        &rows[1],
                        format!("+ 13 {expected_new}"),
                        added,
                        "toolDiffAdded",
                    ),
                ] {
                    assert_eq!(
                        row.spans
                            .iter()
                            .map(|span| span.text.as_str())
                            .collect::<String>(),
                        expected,
                    );
                    assert_eq!(
                        row.spans
                            .iter()
                            .filter(|span| span.inverse)
                            .map(|span| span.text.as_str())
                            .collect::<String>(),
                        changed,
                    );
                    assert!(row.spans.iter().all(|span| span.color == theme.color(role)));
                }
            }
        }
    }

    #[test]
    fn numbered_edits_keep_explicit_padding_and_word_highlighting() {
        let theme = Theme::system();
        let lines = render_numbered(
            "     ...\n-  6 old value\n+  6 new value\n  10 unchanged",
            &theme,
            80,
        );
        let text = |line: &Line| {
            line.spans
                .iter()
                .map(|span| span.text.as_str())
                .collect::<String>()
        };
        assert_eq!(text(&lines[0]), "     ...");
        assert_eq!(text(&lines[1]), "-  6 old value");
        assert_eq!(text(&lines[2]), "+  6 new value");
        assert!(
            lines[2]
                .spans
                .iter()
                .any(|span| span.inverse && span.text == "new")
        );
    }

    #[test]
    fn numbered_gutters_and_unnumbered_changes_follow_pi() {
        for source in [
            include_str!("../../assets/themes/dark.json"),
            include_str!("../../assets/themes/light.json"),
        ] {
            let theme = Theme::parse(source, None).unwrap();
            let lines = render_numbered(
                "-  6 old value\n+6 new value\n  10 unchanged\n- before\n+ after\n     ...\nplain",
                &theme,
                80,
            );
            let text = |line: &Line| {
                line.spans
                    .iter()
                    .map(|s| s.text.as_str())
                    .collect::<String>()
            };
            assert_eq!(
                lines.iter().map(text).collect::<Vec<_>>(),
                [
                    "-  6 old value",
                    "+6 new value",
                    "  10 unchanged",
                    "- before",
                    "+ after",
                    "     ...",
                    "plain",
                ]
            );
            for (index, role, changed) in [
                (0, "toolDiffRemoved", "old"),
                (1, "toolDiffAdded", "new"),
                (3, "toolDiffRemoved", "before"),
                (4, "toolDiffAdded", "after"),
            ] {
                assert!(
                    lines[index]
                        .spans
                        .iter()
                        .all(|s| s.color == theme.color(role))
                );
                assert!(
                    lines[index]
                        .spans
                        .iter()
                        .any(|s| s.inverse && s.text == changed)
                );
            }
            assert!(
                lines[5]
                    .spans
                    .iter()
                    .all(|s| s.color == theme.color("toolDiffContext"))
            );
        }
    }

    #[test]
    fn numbered_diff_uses_ecmascript_whitespace_and_line_terminators() {
        let theme = Theme::parse(include_str!("../../assets/themes/dark.json"), None).unwrap();
        let lines = render_numbered(
            "-\u{feff}1 old\n+\u{feff}1 new\n-\u{85}1 old\n+\u{85}1 new\n-1 old\rinside\n+1 new\rinside",
            &theme,
            80,
        );
        assert!(
            lines[0]
                .spans
                .iter()
                .any(|span| span.inverse && span.text == "old")
        );
        assert!(
            lines[1]
                .spans
                .iter()
                .any(|span| span.inverse && span.text == "new")
        );
        for line in &lines[2..] {
            assert!(
                line.spans
                    .iter()
                    .all(|span| !span.inverse && span.color == theme.color("toolDiffContext"))
            );
        }
    }

    #[test]
    fn unnumbered_multi_line_changes_are_not_paired() {
        let lines = render_numbered("- first\n- second\n+ replacement", &Theme::system(), 80);
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .all(|span| !span.inverse)
        );
    }

    #[test]
    fn unified_edits_show_line_numbers_and_changed_words() {
        let theme = Theme::system();
        let lines = render(
            "--- before\n+++ after\n@@ -10,2 +10,2 @@\n-let old = 1;\n+let new = 1;\n unchanged\n",
            &theme,
            80,
        );
        let text = |line: &Line| {
            line.spans
                .iter()
                .map(|span| span.text.as_str())
                .collect::<String>()
        };
        assert_eq!(text(&lines[3]), "-10 let old = 1;");
        assert_eq!(text(&lines[4]), "+10 let new = 1;");
        assert_eq!(text(&lines[5]), " 11 unchanged");
        assert!(
            lines[3]
                .spans
                .iter()
                .any(|span| span.inverse && span.text == "old")
        );
        assert!(
            lines[4]
                .spans
                .iter()
                .any(|span| span.inverse && span.text == "new")
        );
        assert!(
            lines[0]
                .spans
                .iter()
                .all(|span| span.color == theme.color("toolDiffContext"))
        );
    }
    #[test]
    fn unicode_and_tabs_fit_narrow_columns_and_multiple_hunks_reset_numbers() {
        use unicode_width::UnicodeWidthStr;
        let lines = render(
            "@@ -1 +1 @@\n-\t日本語\n+\t日本人\n@@ -20 +21 @@\n last",
            &Theme::system(),
            8,
        );
        assert!(lines.iter().all(|line| {
            line.spans
                .iter()
                .map(|span| UnicodeWidthStr::width(span.text.as_str()))
                .sum::<usize>()
                <= 8
        }));
        let text = lines
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(text.contains(" 21 last"));
        assert!(!text.contains('\t'));
    }
}
