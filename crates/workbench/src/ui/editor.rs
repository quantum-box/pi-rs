//! Grapheme-safe editor with line movement, a kill ring, and undo snapshots.
use std::borrow::Cow;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::LazyLock;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use super::{
    cell_width::{grapheme_width, text_width},
    editor_layout::Layout,
};
use unicode_segmentation::UnicodeSegmentation;
#[cfg(test)]
use unicode_width::UnicodeWidthStr;

pub(crate) struct ExtensionEditor {
    pub(crate) component: pi_rs::UiEditorComponent,
    bindings: Vec<(KeyEvent, &'static str)>,
}

impl ExtensionEditor {
    pub(crate) fn new(component: pi_rs::UiEditorComponent) -> pi_rs::Result<Self> {
        use pi_rs::UiEditorAction;
        let mut bindings = Vec::with_capacity(component.keybindings.len());
        for binding in &component.keybindings {
            let key = super::keys::parse(&binding.key)?;
            if bindings.iter().any(|(existing, _)| *existing == key) {
                return Err(pi_rs::Error::Config(
                    "extension editor component repeats a keybinding".into(),
                ));
            }
            let action = match binding.action {
                UiEditorAction::CursorLeft => "tui.editor.cursorLeft",
                UiEditorAction::CursorRight => "tui.editor.cursorRight",
                UiEditorAction::CursorWordLeft => "tui.editor.cursorWordLeft",
                UiEditorAction::CursorWordRight => "tui.editor.cursorWordRight",
                UiEditorAction::CursorLineStart => "tui.editor.cursorLineStart",
                UiEditorAction::CursorLineEnd => "tui.editor.cursorLineEnd",
                UiEditorAction::DeleteCharBackward => "tui.editor.deleteCharBackward",
                UiEditorAction::DeleteCharForward => "tui.editor.deleteCharForward",
                UiEditorAction::DeleteWordBackward => "tui.editor.deleteWordBackward",
                UiEditorAction::DeleteWordForward => "tui.editor.deleteWordForward",
                UiEditorAction::Undo => "tui.editor.undo",
            };
            bindings.push((key, action));
        }
        Ok(Self {
            component,
            bindings,
        })
    }

    pub(crate) fn action<'a>(&self, key: KeyEvent, default: &'a str) -> &'a str {
        if !default.is_empty() && !default.starts_with("tui.editor.") {
            return default;
        }
        let key = super::keys::normalize(key);
        self.bindings
            .iter()
            .find(|(binding, _)| binding.code == key.code && binding.modifiers == key.modifiers)
            .map_or(default, |(_, action)| *action)
    }
}

static PASTE_CTRL_LETTER: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"\x1b\[([0-9]+);5u").expect("paste Ctrl-letter pattern"));

const WORD_PUNCTUATION: &str = "(){}[]<>.,;:'\"!?+-=*/\\|&%^$#@~`";

fn word_segments(text: &str) -> Vec<(usize, usize, bool)> {
    let segmenter = icu_segmenter::WordSegmenter::new_dictionary(Default::default());
    let mut start = 0;
    let mut segments = Vec::new();
    for (end, kind) in segmenter.segment_str(text).iter_with_word_type() {
        if end > start {
            // ICU4X can classify a Hebrew segment ending in an ASCII
            // apostrophe as non-word while Intl.Segmenter marks it word-like.
            // Do not promote arbitrary alphabetic segments: a ZWJ emoji
            // sequence can include letters while remaining non-word.
            let segment = &text[start..end];
            let hebrew_apostrophe = segment.ends_with('\'')
                && segment
                    .chars()
                    .any(|c| ('\u{0590}'..='\u{05ff}').contains(&c) && c.is_alphabetic())
                && !segment.contains('\u{200d}');
            let word = kind.is_word_like() || hebrew_apostrophe;
            segments.push((start, end, word));
        }
        start = end;
    }
    segments
}

fn word_space(text: &str) -> bool {
    text.chars()
        .any(|c| (c.is_whitespace() && c != '\u{0085}') || c == '\u{feff}')
}

fn word_boundary(text: &str, backward: bool) -> usize {
    let mut segments = word_segments(text);
    if backward {
        while segments
            .last()
            .is_some_and(|&(a, b, _)| word_space(&text[a..b]))
        {
            segments.pop();
        }
        let Some(&(start, end, word)) = segments.last() else {
            return 0;
        };
        if word {
            text[start..end]
                .grapheme_indices(true)
                .rev()
                .find(|&(_, grapheme)| grapheme.chars().any(|c| WORD_PUNCTUATION.contains(c)))
                .map_or(start, |(i, grapheme)| {
                    let after = start + i + grapheme.len();
                    if after == end { start + i } else { after }
                })
        } else {
            segments
                .iter()
                .rev()
                .take_while(|&&(a, b, word)| !word && !word_space(&text[a..b]))
                .last()
                .map_or(start, |&(a, _, _)| a)
        }
    } else {
        let mut iter = segments.into_iter().peekable();
        let mut end = 0;
        while iter
            .peek()
            .is_some_and(|&(a, b, _)| word_space(&text[a..b]))
        {
            end = iter.next().unwrap().1;
        }
        let Some((start, finish, word)) = iter.next() else {
            return end;
        };
        if word {
            text[start..finish]
                .char_indices()
                .find(|&(_, c)| WORD_PUNCTUATION.contains(c))
                .map_or(finish, |(i, _)| start + i)
        } else {
            end = finish;
            while iter
                .peek()
                .is_some_and(|&(a, b, word)| !word && !word_space(&text[a..b]))
            {
                end = iter.next().unwrap().1;
            }
            end
        }
    }
}

#[derive(Clone)]
struct CollapsedPaste {
    source: Range<usize>,
    marker: String,
}

// Draft consumers use the original text. Only layout and navigation use markers.
struct DraftDisplay<'a> {
    text: Cow<'a, str>,
    ranges: Vec<(Range<usize>, Range<usize>)>,
}

impl<'a> DraftDisplay<'a> {
    fn project(source: &'a str, pastes: impl Iterator<Item = (Range<usize>, &'a str)>) -> Self {
        let mut pastes = pastes.peekable();
        if pastes.peek().is_none() {
            return Self {
                text: Cow::Borrowed(source),
                ranges: Vec::new(),
            };
        }
        let mut text = String::new();
        let mut ranges = Vec::new();
        let mut previous_end = 0;
        for (range, marker) in pastes {
            text.push_str(&source[previous_end..range.start]);
            let start = text.len();
            text.push_str(marker);
            previous_end = range.end;
            ranges.push((range, start..text.len()));
        }
        text.push_str(&source[previous_end..]);
        Self {
            text: Cow::Owned(text),
            ranges,
        }
    }

    fn display_offset(&self, original: usize) -> usize {
        let mut source_end = 0;
        let mut display_end = 0;
        for (source, display) in &self.ranges {
            if original < source.end {
                break;
            }
            source_end = source.end;
            display_end = display.end;
        }
        display_end + original - source_end
    }

    fn original_offset(&self, offset: usize, forward: bool) -> usize {
        let mut source_end = 0;
        let mut display_end = 0;
        for (source, display) in &self.ranges {
            if offset <= display.start {
                break;
            }
            if offset < display.end {
                return if forward { source.end } else { source.start };
            }
            source_end = source.end;
            display_end = display.end;
        }
        source_end + offset - display_end
    }
}

const UNDO_LIMIT: usize = 1_000;

#[derive(Clone)]
struct Snapshot {
    session_bound: Vec<Range<usize>>,
    text: String,
    cursor: usize,
    collapsed: Vec<CollapsedPaste>,
    paste_count: usize,
}

#[derive(Clone)]
struct Kill {
    text: String,
    session_bound: Vec<Range<usize>>,
}

/// A byte range that follows edits until an edit overlaps it or replaces the draft.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct TrackedRange(u64);

fn shift_source_range(source: &mut Range<usize>, edit: &Range<usize>, delta: isize) -> bool {
    if source.start >= edit.end {
        source.start = source.start.saturating_add_signed(delta);
        source.end = source.end.saturating_add_signed(delta);
        true
    } else {
        source.end <= edit.start
    }
}

// This marker belongs to the current edit, never to a history or undo snapshot.
struct FileCompletionTrigger {
    start: usize,
    before: String,
    inserted: String,
    trailing_space: bool,
}

pub(crate) fn completion_separator(ch: char) -> bool {
    ch == '\u{feff}'
        || (ch != '\u{85}' && ch.is_whitespace())
        || "，．：；！？（）［］｛｝“”‘’…—、。".contains(ch)
}

pub(crate) fn completion_quotes(text: &str) -> impl Iterator<Item = usize> + '_ {
    let mut escaped = false;
    text.char_indices().filter_map(move |(index, ch)| {
        let quote = !escaped && ch == '"';
        escaped = !cfg!(windows) && !escaped && ch == '\\';
        quote.then_some(index)
    })
}

#[derive(Default)]
pub struct Editor {
    // Byte ranges of the current text withdrawn from the source session.
    session_bound: Vec<Range<usize>>,
    pub text: String,
    pub cursor: usize,
    undo: VecDeque<Snapshot>,
    collapsed: Vec<CollapsedPaste>,
    paste_count: usize,
    typing_word: bool,
    kills: Vec<Kill>,
    last_kill: bool,
    yank: Option<Range<usize>>,
    preferred_column: Option<usize>,
    scroll_offset: usize,
    jump_forward: Option<bool>,
    tracked_ranges: std::collections::BTreeMap<TrackedRange, Range<usize>>,
    next_tracked_range: u64,
    file_completion_trigger: Option<FileCompletionTrigger>,
}
enum InputMode {
    Text,
    TranscriptSearch,
    SettingsSearch,
}

impl Editor {
    fn remember(&mut self) {
        if self.undo.len() == UNDO_LIMIT {
            self.undo.pop_front();
        }
        self.undo.push_back(Snapshot {
            session_bound: self.session_bound.clone(),
            text: self.text.clone(),
            cursor: self.cursor,
            collapsed: self.collapsed.clone(),
            paste_count: self.paste_count,
        });
        self.end_edit();
    }

    fn end_edit(&mut self) {
        self.yank = None;
        self.last_kill = false;
        self.preferred_column = None;
        self.jump_forward = None;
        self.typing_word = false;
    }

    /// Keep the current draft and its collapsed pastes, but leave prior
    /// input and tracked ranges in the source session.
    pub(crate) fn forget_session_history(&mut self) {
        self.end_edit();
        self.undo.clear();
        self.kills.clear();
        self.tracked_ranges.clear();
    }

    /// Set a single-line input's value and end the current typing, kill or yank.
    pub(super) fn set_value(&mut self, text: String) {
        self.forget_file_completion_trigger();
        if text == self.text {
            self.end_edit();
            self.cursor = self.text.len();
        } else {
            self.replace(text);
        }
    }

    pub fn replace(&mut self, text: String) {
        self.forget_file_completion_trigger();
        self.remember();
        self.session_bound.clear();
        self.text = text;
        self.cursor = self.text.len();
        self.collapsed.clear();
        self.tracked_ranges.clear();
        self.paste_count = 0;
    }

    pub(crate) fn has_session_bound_text(&self) -> bool {
        !self.session_bound.is_empty()
    }

    pub(crate) fn session_bound_ranges(&self) -> &[Range<usize>] {
        &self.session_bound
    }

    pub(crate) fn mark_session_bound(&mut self, offset: usize, ranges: &[Range<usize>]) {
        self.session_bound.extend(
            ranges
                .iter()
                .map(|range| offset + range.start..offset + range.end),
        );
    }

    pub(crate) fn clear_undo_history(&mut self) {
        self.undo.clear();
    }

    pub(crate) fn forget_sent_withdrawal(&mut self) {
        self.clear_undo_history();
        self.kills.retain(|entry| entry.session_bound.is_empty());
    }

    /// Remove source-session bytes while keeping the other text and paste markers.
    pub(crate) fn discard_session_bound_text(&mut self) -> bool {
        let mut ranges = std::mem::take(&mut self.session_bound);
        let had_bound_text = !ranges.is_empty()
            || self
                .undo
                .iter()
                .any(|snapshot| !snapshot.session_bound.is_empty())
            || self
                .kills
                .iter()
                .any(|entry| !entry.session_bound.is_empty());
        ranges.sort_unstable_by_key(|range| range.start);
        for range in ranges.into_iter().rev() {
            self.cursor -= self.cursor.min(range.end).saturating_sub(range.start);
            self.edit(range, "");
        }
        had_bound_text
    }

    pub(crate) fn prepend_draft(&mut self, prefix: &str, session_bound: &[Range<usize>]) {
        self.replace_range(0..0, prefix);
        self.mark_session_bound(0, session_bound);
        self.cursor = self.text.len();
    }

    /// Apply a group of edits as one undo step.
    pub(crate) fn edit_group(&mut self, edit: impl FnOnce(&mut Self)) {
        self.remember();
        edit(self);
    }

    /// Keep source ranges attached to their original text as the draft changes.
    /// The caller owns the undo snapshot and caret movement.
    pub(crate) fn edit(&mut self, range: Range<usize>, replacement: &str) {
        let delta = replacement.len() as isize - range.len() as isize;
        self.collapsed
            .retain_mut(|paste| shift_source_range(&mut paste.source, &range, delta));
        self.tracked_ranges
            .retain(|_, source| shift_source_range(source, &range, delta));
        if self.has_session_bound_text() {
            // Preserve the bytes on either side of an edit, including when
            // ordinary text is inserted inside a withdrawn span.
            let mut surviving = Vec::with_capacity(self.session_bound.len());
            for mut source in self.session_bound.drain(..) {
                if shift_source_range(&mut source, &range, delta) {
                    surviving.push(source);
                } else {
                    if source.start < range.start {
                        surviving.push(source.start..range.start);
                    }
                    if range.end < source.end {
                        surviving.push(
                            range.start + replacement.len()
                                ..source.end.saturating_add_signed(delta),
                        );
                    }
                }
            }
            self.session_bound = surviving;
        }
        self.text.replace_range(range, replacement);
        if self.text.is_empty() {
            self.tracked_ranges.clear();
        }
    }

    pub(crate) fn track_range(&mut self, range: Range<usize>) -> TrackedRange {
        let marker = TrackedRange(self.next_tracked_range);
        self.next_tracked_range += 1;
        self.tracked_ranges.insert(marker, range);
        marker
    }

    pub(crate) fn tracked_range(&self, marker: TrackedRange) -> Option<Range<usize>> {
        let range = self.tracked_ranges.get(&marker)?;
        self.text.get(range.clone())?;
        Some(range.clone())
    }

    pub(crate) fn untrack_range(&mut self, marker: TrackedRange) {
        self.tracked_ranges.remove(&marker);
    }

    fn visible_pastes(&self) -> impl Iterator<Item = &CollapsedPaste> {
        self.collapsed.iter().filter(|paste| {
            // A cursor moved programmatically into pasted text can edit it directly.
            !(paste.source.start < self.cursor && self.cursor < paste.source.end)
        })
    }

    fn display(&self) -> DraftDisplay<'_> {
        DraftDisplay::project(
            &self.text,
            self.visible_pastes()
                .map(|paste| (paste.source.clone(), paste.marker.as_str())),
        )
    }

    /// Remap preserved payloads into another draft. The leftmost and rightmost
    /// ordered placements must agree, so identical or missing text is never guessed.
    fn remap_pastes(&self, text: &str, pastes: &[&CollapsedPaste]) -> Option<Vec<Range<usize>>> {
        let mut start = 0;
        let mut mapped = Vec::with_capacity(pastes.len());
        for paste in pastes {
            let payload = &self.text[paste.source.clone()];
            let offset = start + text[start..].find(payload)?;
            start = offset + payload.len();
            mapped.push(offset..start);
        }

        let mut end = text.len();
        for (paste, range) in pastes.iter().zip(&mapped).rev() {
            let payload = &self.text[paste.source.clone()];
            end = text[..end].rfind(payload)?;
            if end != range.start {
                return None;
            }
        }
        Some(mapped)
    }

    fn completion_projection<'a>(
        &'a self,
        text: &'a str,
        cursor: usize,
    ) -> Option<DraftDisplay<'a>> {
        if !text.is_char_boundary(cursor) {
            return None;
        }
        let display = if text == self.text {
            self.display()
        } else if let Some(trigger) = self.removed_file_trigger()
            && text
                .strip_prefix(&self.text[..trigger])
                .and_then(|rest| rest.strip_prefix('@'))
                == Some(&self.text[trigger..])
        {
            // The restored trigger fixes the paste offsets independently of the forwarded caret.
            DraftDisplay::project(
                text,
                self.visible_pastes().map(|paste| {
                    // The restored trigger is outside every visible paste.
                    let shift = usize::from(trigger <= paste.source.start);
                    (
                        paste.source.start + shift..paste.source.end + shift,
                        paste.marker.as_str(),
                    )
                }),
            )
        } else {
            let pastes: Vec<_> = self.visible_pastes().collect();
            let mapped = self.remap_pastes(text, &pastes)?;
            DraftDisplay::project(
                text,
                mapped
                    .into_iter()
                    .zip(pastes)
                    .map(|(range, paste)| (range, paste.marker.as_str())),
            )
        };
        if display
            .ranges
            .iter()
            .any(|(source, _)| source.start < cursor && cursor < source.end)
        {
            return None;
        }
        Some(display)
    }

    /// Use the forwarded caret with the editor's projected paste boundaries.
    pub(crate) fn completion_editor(&self, text: &str, cursor: usize) -> Option<Self> {
        let display = self.completion_projection(text, cursor)?;
        let collapsed = display
            .ranges
            .into_iter()
            .map(|(source, marker)| CollapsedPaste {
                source,
                marker: display.text[marker].to_owned(),
            })
            .collect();
        Some(Self {
            text: text.to_owned(),
            cursor,
            collapsed,
            ..Self::default()
        })
    }

    /// Project the original editor markers onto the completion draft.
    /// The safe display region does not include any hidden pasted data.
    pub(crate) fn completion_display<'a>(
        &'a self,
        text: &'a str,
        cursor: usize,
    ) -> Option<(Cow<'a, str>, usize, Range<usize>)> {
        let display = self.completion_projection(text, cursor)?;
        let cursor = display.display_offset(cursor);
        let split = display
            .ranges
            .partition_point(|(_, range)| range.end <= cursor);
        let start = split
            .checked_sub(1)
            .map_or(0, |index| display.ranges[index].1.end);
        let end = display
            .ranges
            .get(split)
            .map_or(display.text.len(), |(_, range)| range.start);
        Some((display.text, cursor, start..end))
    }

    fn completion_boundary(&self) -> usize {
        self.collapsed
            .iter()
            .rev()
            .find(|paste| paste.source.end <= self.cursor)
            .map_or(0, |paste| paste.source.end)
    }

    pub fn completion_prefix(&self) -> Option<(usize, &str)> {
        let paste_end = self.completion_boundary();
        if paste_end > 0 && paste_end == self.cursor {
            return None;
        }
        let visible = &self.text[paste_end..self.cursor];
        let line_start = paste_end + visible.rfind('\n').map_or(0, |index| index + 1);
        Some((line_start, &self.text[line_start..self.cursor]))
    }

    /// A completion span can begin after a paste marker on the same visible line.
    pub(crate) fn completion_starts_at_line(&self, start: usize) -> bool {
        start == 0 || start > self.completion_boundary()
    }

    fn file_completion_token(&self) -> Option<(&FileCompletionTrigger, &str)> {
        let trigger = self.file_completion_trigger.as_ref()?;
        // The collapsed paste separates the cursor from a token on its left,
        // even if the underlying pasted text contains no token separators.
        if trigger.start < self.completion_boundary() {
            return None;
        }
        let before_cursor = self.text.get(..self.cursor)?;
        let line_start = before_cursor.rfind('\n').map_or(0, |index| index + 1);
        if before_cursor.get(line_start..trigger.start)? != trigger.before {
            return None;
        }
        let token = before_cursor.get(trigger.start..)?;
        token
            .starts_with(trigger.inserted.as_str())
            .then_some((trigger, token))
    }

    pub(crate) fn removed_file_trigger(&self) -> Option<usize> {
        let (trigger, token) = self.file_completion_token()?;
        let in_token = match token.strip_prefix('"') {
            Some(rest) => completion_quotes(rest).next().is_none(),
            None => !token.chars().any(completion_separator),
        };
        in_token.then_some(trigger.start)
    }

    pub(crate) fn remember_file_completion_trigger(
        &mut self,
        start: usize,
        inserted_end: usize,
        trailing_space: bool,
    ) {
        let line_start = self.text[..start].rfind('\n').map_or(0, |index| index + 1);
        self.file_completion_trigger = Some(FileCompletionTrigger {
            start,
            before: self.text[line_start..start].to_owned(),
            inserted: self.text[start..inserted_end].to_owned(),
            trailing_space,
        });
    }

    pub(crate) fn forget_file_completion_trigger(&mut self) {
        self.file_completion_trigger = None;
    }

    pub(crate) fn retain_file_completion_trigger(&mut self) {
        // The inserted space is not part of the token. Keep the marker there so a
        // backspace immediately after accepting a file can return to completion.
        if self.removed_file_trigger().is_none()
            && !self
                .file_completion_token()
                .is_some_and(|(trigger, token)| {
                    trigger.trailing_space
                        && token.strip_suffix(' ') == Some(trigger.inserted.as_str())
                })
        {
            self.forget_file_completion_trigger();
        }
    }

    pub fn visible_neighbors(&self) -> (Option<char>, Option<char>) {
        let before = self
            .collapsed
            .iter()
            .find(|paste| paste.source.end == self.cursor)
            .map_or_else(
                || self.text[..self.cursor].chars().next_back(),
                |paste| paste.marker.chars().next_back(),
            );
        let after = self
            .collapsed
            .iter()
            .find(|paste| paste.source.start == self.cursor)
            .map_or_else(
                || self.text[self.cursor..].chars().next(),
                |paste| paste.marker.chars().next(),
            );
        (before, after)
    }

    /// Paste at the current cursor as one undoable edit.
    pub fn paste(&mut self, text: &str) {
        // tmux can encode literal Ctrl-letter bytes inside bracketed paste.
        let decoded = PASTE_CTRL_LETTER.replace_all(text, |capture: &regex::Captures<'_>| {
            match capture[1].parse::<u8>() {
                Ok(byte) if byte.is_ascii_alphabetic() => String::from(char::from(byte & 0x1f)),
                _ => capture[0].to_owned(),
            }
        });
        let normalized = decoded.replace("\r\n", "\n").replace('\r', "\n");
        let mut text = super::render::clean(&normalized);
        if text.starts_with(['/', '~', '.'])
            && self
                .visible_neighbors()
                .0
                .is_some_and(|previous| previous.is_ascii_alphanumeric() || previous == '_')
        {
            text.insert(0, ' ');
        }
        if text.is_empty() {
            return;
        }
        let lines = text.bytes().filter(|byte| *byte == b'\n').count() + 1;
        let chars = text.encode_utf16().count();
        let start = self.cursor;
        self.insert_clean(&text);
        if lines > 10 || chars > 1000 {
            self.paste_count += 1;
            let count = self.paste_count;
            let amount = if lines > 10 {
                format!("+{lines} lines")
            } else {
                format!("{chars} chars")
            };
            let at = self
                .collapsed
                .partition_point(|paste| paste.source.start < start);
            self.collapsed.insert(
                at,
                CollapsedPaste {
                    source: start..self.cursor,
                    marker: format!("[paste #{count} {amount}]"),
                },
            );
        }
    }

    pub fn insert(&mut self, text: &str) {
        self.insert_clean(&super::render::clean(text));
    }

    fn insert_clean(&mut self, text: &str) {
        self.replace_range(self.cursor..self.cursor, text);
    }

    pub fn replace_range(&mut self, range: Range<usize>, text: &str) {
        self.remember();
        let cursor = range.start + text.len();
        self.edit(range, text);
        self.cursor = cursor;
    }

    /// A projected delegated edit can span unchanged pastes when it also
    /// changes visible text on both sides. Keep their markers when remappable.
    pub(crate) fn replace_completion_range(
        &mut self,
        range: Range<usize>,
        text: &str,
        cursor: usize,
    ) {
        let mut preserved = None;
        if self
            .collapsed
            .iter()
            .any(|paste| range.start < paste.source.end && paste.source.start < range.end)
        {
            let mut result = self.text.clone();
            result.replace_range(range.clone(), text);
            let pastes: Vec<_> = self.collapsed.iter().collect();
            preserved = self.remap_pastes(&result, &pastes).map(|mapped| {
                mapped
                    .into_iter()
                    .zip(pastes)
                    .map(|(source, paste)| CollapsedPaste {
                        source,
                        marker: paste.marker.clone(),
                    })
                    .collect()
            });
        }
        self.replace_range(range, text);
        if let Some(pastes) = preserved {
            self.collapsed = pastes;
        }
        self.cursor = cursor;
    }

    // Only transcript search retains U+0085 internally. Rendering remains
    // sanitized by Span; all other control characters stay excluded.
    pub(super) fn insert_search(&mut self, text: &str) {
        let text: String = text
            .chars()
            .filter(|character| !character.is_control() || *character == '\u{85}')
            .collect();
        self.insert_clean(&text);
    }
    pub(super) fn insert_settings_search(&mut self, text: &str) {
        // Pi's single-line input removes CR/LF and expands tabs.
        // Retain the other input characters for matching and sanitize at render.
        self.insert_clean(&text.replace(['\r', '\n'], "").replace('\t', "    "));
    }
    /// Insert a typed character, grouping consecutive typing as Pi does.
    /// Paste and programmatic insertion continue to use the atomic `insert`.
    pub fn type_character(&mut self, character: char) {
        self.type_character_text(character, &super::render::clean(&character.to_string()));
    }
    pub(super) fn type_settings_search(&mut self, character: char) {
        let mut utf8 = [0; 4];
        let text = match character {
            '\r' | '\n' => return,
            '\t' => "    ",
            _ => character.encode_utf8(&mut utf8),
        };
        self.type_character_text(character, text);
    }

    fn type_character_text(&mut self, character: char, text: &str) {
        if text.is_empty() {
            return;
        }
        // JavaScript's /\s/ includes BOM but not U+0085.
        let whitespace =
            (character.is_whitespace() && character != '\u{0085}') || character == '\u{feff}';
        if whitespace || !self.typing_word {
            self.remember();
        } else {
            self.yank = None;
            self.last_kill = false;
            self.preferred_column = None;
            self.jump_forward = None;
        }
        self.edit(self.cursor..self.cursor, text);
        self.cursor += text.len();
        self.typing_word = true;
    }
    pub fn left(&mut self) {
        self.typing_word = false;
        let display = self.display();
        let offset = display.display_offset(self.cursor);
        let next = display.text[..offset]
            .grapheme_indices(true)
            .next_back()
            .map_or(0, |(index, _)| index);
        self.cursor = display.original_offset(next, false);
    }
    pub fn right(&mut self) {
        self.typing_word = false;
        let display = self.display();
        let offset = display.display_offset(self.cursor);
        let next = offset
            + display.text[offset..]
                .graphemes(true)
                .next()
                .map_or(0, str::len);
        self.cursor = display.original_offset(next, true);
    }
    pub fn line_start(&self) -> usize {
        let display = self.display();
        let offset = display.display_offset(self.cursor);
        let start = display.text[..offset]
            .rfind('\n')
            .map_or(0, |index| index + 1);
        display.original_offset(start, false)
    }
    fn line_end(&self) -> usize {
        let display = self.display();
        let offset = display.display_offset(self.cursor);
        let end = display.text[offset..]
            .find('\n')
            .map_or(display.text.len(), |index| offset + index);
        display.original_offset(end, true)
    }
    fn word_left(&mut self) {
        self.typing_word = false;
        let display = self.display();
        let offset = display.display_offset(self.cursor);
        let start = display.text[..offset]
            .rfind('\n')
            .map_or(0, |index| index + 1);
        let next = if offset == start {
            offset.saturating_sub(1)
        } else {
            start + word_boundary(&display.text[start..offset], true)
        };
        self.cursor = display.original_offset(next, false);
    }
    fn word_right(&mut self) {
        self.typing_word = false;
        let display = self.display();
        let offset = display.display_offset(self.cursor);
        let end = display.text[offset..]
            .find('\n')
            .map_or(display.text.len(), |index| offset + index);
        let next = if offset == end {
            (end + 1).min(display.text.len())
        } else {
            offset + word_boundary(&display.text[offset..end], false)
        };
        self.cursor = display.original_offset(next, true);
    }
    fn remove(&mut self, range: Range<usize>, kill: Option<bool>) {
        if range.is_empty() {
            return;
        }
        let accumulate = self.last_kill;
        self.remember();
        if let Some(backward) = kill {
            let removed = &self.text[range.clone()];
            let mut session_bound: Vec<_> = self
                .session_bound
                .iter()
                .filter_map(|source| {
                    let start = source.start.max(range.start);
                    let end = source.end.min(range.end);
                    (start < end).then(|| start - range.start..end - range.start)
                })
                .collect();
            if accumulate && !self.kills.is_empty() {
                let entry = &mut self.kills[0];
                if backward {
                    entry.text.insert_str(0, removed);
                    for source in &mut entry.session_bound {
                        source.start += removed.len();
                        source.end += removed.len();
                    }
                } else {
                    let offset = entry.text.len();
                    entry.text.push_str(removed);
                    for source in &mut session_bound {
                        source.start += offset;
                        source.end += offset;
                    }
                }
                entry.session_bound.extend(session_bound);
            } else {
                self.kills.insert(
                    0,
                    Kill {
                        text: removed.into(),
                        session_bound,
                    },
                );
                self.kills.truncate(30);
            }
            self.last_kill = true;
        }
        self.edit(range.clone(), "");
        self.cursor = range.start;
    }
    pub fn backspace(&mut self) {
        let end = self.cursor;
        self.left();
        let start = self.cursor;
        self.cursor = end;
        self.remove(start..end, None);
    }
    pub fn delete(&mut self) {
        let start = self.cursor;
        self.right();
        let end = self.cursor;
        self.cursor = start;
        self.remove(start..end, None);
    }
    fn record_yank(&mut self, start: usize, entry: Kill) {
        let inserted = start..self.cursor;
        if !entry.session_bound.is_empty() && !inserted.is_empty() {
            if &self.text[inserted.clone()] == entry.text.as_str() {
                self.session_bound.extend(
                    entry
                        .session_bound
                        .into_iter()
                        .map(|range| start + range.start..start + range.end),
                );
            } else {
                // Sanitized input may change byte offsets.
                self.session_bound.push(inserted.clone());
            }
        }
        self.yank = Some(inserted);
    }

    pub fn take(&mut self) -> String {
        self.forget_file_completion_trigger();
        self.remember();
        self.cursor = 0;
        self.collapsed.clear();
        self.tracked_ranges.clear();
        self.paste_count = 0;
        self.session_bound.clear();
        std::mem::take(&mut self.text)
    }
    /// Returns false at the first/last logical line so the caller can browse history.
    pub fn vertical(&mut self, down: bool) -> bool {
        self.typing_word = false;
        self.last_kill = false;
        self.yank = None;
        let start = self.line_start();
        let end = self.line_end();
        let target = if down {
            if end == self.text.len() {
                return false;
            }
            end + 1
        } else {
            if start == 0 {
                return false;
            }
            self.text[..start - 1]
                .rfind('\n')
                .map_or(0, |index| index + 1)
        };
        let column = text_width(&self.text[start..self.cursor]);
        let target_end = target
            + self.text[target..]
                .find('\n')
                .unwrap_or(self.text.len() - target);
        let mut used = 0;
        self.cursor = target;
        for grapheme in self.text[target..target_end].graphemes(true) {
            used += grapheme_width(grapheme);
            if used > column {
                break;
            }
            self.cursor += grapheme.len();
        }
        true
    }
    pub fn visible_rows(&mut self, width: usize, height: usize) -> (Vec<String>, usize, usize) {
        let display = self.display();
        let offset = display.display_offset(self.cursor);
        let layout = Layout::new(&display.text, width);
        let row = layout.row(offset);
        let column = layout.column(&display.text, row, offset).min(width - 1);
        let scroll_offset = self
            .scroll_offset
            .clamp(row.saturating_sub(height - 1), row)
            .min(layout.len().saturating_sub(height));
        let lines = layout
            .visible(&display.text, scroll_offset, height)
            .map(str::to_owned)
            .collect();
        self.scroll_offset = scroll_offset;
        (lines, row - scroll_offset, column)
    }

    /// False at a viewport boundary, where the caller may switch to history navigation.
    pub fn visual_move(&mut self, width: usize, delta: isize) -> bool {
        self.typing_word = false;
        self.last_kill = false;
        self.yank = None;
        let display = self.display();
        let offset = display.display_offset(self.cursor);
        let layout = Layout::new(&display.text, width);
        let row = layout.row(offset);
        let target = row.saturating_add_signed(delta).min(layout.len() - 1);
        if row == target {
            return false;
        }
        let column = self
            .preferred_column
            .unwrap_or_else(|| layout.column(&display.text, row, offset));
        let target = layout.cursor_at(&display.text, target, column);
        self.cursor = display.original_offset(target, delta > 0);
        self.preferred_column = Some(column);
        true
    }

    /// Arm a character jump, or consume the next printable key as its case-sensitive target.
    pub fn jump_key(&mut self, action: &str, key: KeyEvent) -> bool {
        let direction = match action {
            "tui.editor.jumpForward" => Some(true),
            "tui.editor.jumpBackward" => Some(false),
            _ => None,
        };
        if let Some(direction) = direction {
            self.typing_word = false;
            self.last_kill = false;
            self.yank = None;
            self.jump_forward = if self.jump_forward.is_some() {
                None
            } else {
                Some(direction)
            };
            return true;
        }
        let Some(forward) = self.jump_forward.take() else {
            return false;
        };
        self.typing_word = false;
        if let KeyCode::Char(character) = key.code
            && !character.is_control()
            && !key
                .modifiers
                .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER)
        {
            let display = self.display();
            let cursor = display.display_offset(self.cursor);
            let mut glyphs = display.text.grapheme_indices(true);
            let matched = if forward {
                glyphs.find(|(offset, glyph)| *offset > cursor && glyph.contains(character))
            } else {
                glyphs.rfind(|(offset, glyph)| *offset < cursor && glyph.contains(character))
            };
            if let Some((offset, _)) = matched {
                self.cursor = display.original_offset(offset, forward);
            }
            self.preferred_column = None;
            self.yank = None;
            return true;
        }
        false
    }

    pub fn continued_line(&mut self) -> bool {
        if self.visible_neighbors().0 != Some('\\') {
            return false;
        }
        self.remember();
        self.edit(self.cursor - 1..self.cursor, "\n");
        true
    }

    pub fn action(&mut self, action: &str) -> bool {
        self.action_inner(action, InputMode::Text)
    }

    pub(super) fn search_action(&mut self, action: &str) -> bool {
        self.action_inner(action, InputMode::TranscriptSearch)
    }

    pub(super) fn settings_search_action(&mut self, action: &str) -> bool {
        self.action_inner(action, InputMode::SettingsSearch)
    }

    fn action_inner(&mut self, action: &str, mode: InputMode) -> bool {
        if !matches!(
            action,
            "tui.editor.deleteWordBackward"
                | "tui.editor.deleteWordForward"
                | "tui.editor.deleteToLineStart"
                | "tui.editor.deleteToLineEnd"
        ) {
            self.last_kill = false;
        }
        match action {
            "tui.editor.cursorLeft" => self.left(),
            "tui.editor.cursorRight" => self.right(),
            "tui.editor.cursorWordLeft" => self.word_left(),
            "tui.editor.cursorWordRight" => self.word_right(),
            "tui.editor.cursorLineStart" => self.cursor = self.line_start(),
            "tui.editor.cursorLineEnd" => self.cursor = self.line_end(),
            "tui.editor.deleteCharBackward" => self.backspace(),
            "tui.editor.deleteCharForward" => self.delete(),
            "tui.editor.deleteWordBackward" => {
                let end = self.cursor;
                if self.cursor == self.line_start() && self.cursor > 0 {
                    self.left();
                } else {
                    let line_start = self.line_start();
                    self.word_left();
                    self.cursor = self.cursor.max(line_start);
                }
                let start = self.cursor;
                self.cursor = end;
                self.remove(start..end, Some(true));
            }
            "tui.editor.deleteWordForward" => {
                let start = self.cursor;
                let line_end = self.line_end();
                if self.cursor == line_end && self.cursor < self.text.len() {
                    self.right();
                } else {
                    self.word_right();
                    self.cursor = self.cursor.min(line_end);
                }
                let end = self.cursor;
                self.cursor = start;
                self.remove(start..end, Some(false));
            }
            "tui.editor.deleteToLineStart" => {
                let start = self.line_start();
                self.remove(
                    if start == self.cursor {
                        start.saturating_sub(1)
                    } else {
                        start
                    }..self.cursor,
                    Some(true),
                );
            }
            "tui.editor.deleteToLineEnd" => {
                let end = self.line_end();
                self.remove(
                    self.cursor..if end == self.cursor && end < self.text.len() {
                        end + 1
                    } else {
                        end
                    },
                    Some(false),
                );
            }
            "tui.editor.yank" => {
                if let Some(entry) = self.kills.first().cloned() {
                    let start = self.cursor;
                    match mode {
                        InputMode::Text => self.insert(&entry.text),
                        InputMode::TranscriptSearch => self.insert_search(&entry.text),
                        InputMode::SettingsSearch => self.insert_settings_search(&entry.text),
                    }
                    self.record_yank(start, entry);
                }
            }
            "tui.editor.yankPop" => {
                if let Some(range) = self.yank.take().filter(|_| self.kills.len() > 1) {
                    self.remember();
                    self.kills.rotate_left(1);
                    let entry = self.kills[0].clone();
                    let start = range.start;
                    self.edit(range, &entry.text);
                    self.cursor = start + entry.text.len();
                    self.record_yank(start, entry);
                }
            }
            "tui.editor.undo" => {
                if let Some(snapshot) = self.undo.pop_back() {
                    self.session_bound = snapshot.session_bound;
                    self.forget_file_completion_trigger();
                    self.text = snapshot.text;
                    self.cursor = snapshot.cursor;
                    self.collapsed = snapshot.collapsed;
                    self.paste_count = snapshot.paste_count;
                    self.yank = None;
                    self.tracked_ranges.clear();
                }
            }
            "tui.input.newLine" => self.insert("\n"),
            _ => return false,
        }
        self.typing_word = false;
        self.preferred_column = None;
        if !matches!(action, "tui.editor.yank" | "tui.editor.yankPop") {
            self.yank = None;
        }
        true
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracked_ranges_shift_with_edits_and_drop_overlapping_ranges() {
        let mut editor = Editor::default();
        editor.replace("B\n\nlater".into());
        let separator = editor.track_range(1..3);
        let end = editor.track_range(8..8);
        editor.cursor = 1;
        editor.paste("\n\n猫");
        assert_eq!(editor.tracked_range(separator), Some(6..8));
        assert_eq!(editor.tracked_range(end), Some(13..13));

        editor.cursor = 6;
        editor.delete();
        assert_eq!(editor.tracked_range(separator), None);
        assert_eq!(editor.tracked_range(end), Some(12..12));
    }

    #[test]
    fn tracked_ranges_do_not_survive_replace_take_or_undo() {
        for reset in [
            (|editor: &mut Editor| editor.replace("x\n\ny".into())) as fn(&mut Editor),
            |editor| {
                editor.take();
                editor.insert("x\n\ny");
            },
            |editor| {
                editor.action("tui.editor.undo");
            },
        ] {
            let mut editor = Editor::default();
            editor.replace("x\n\ny".into());
            editor.replace("x\n\ny".into());
            let old = editor.track_range(1..3);
            reset(&mut editor);
            assert_eq!(editor.text, "x\n\ny");
            let current = editor.track_range(1..3);
            assert_eq!(editor.tracked_range(old), None);
            assert_eq!(editor.tracked_range(current), Some(1..3));
        }
    }

    fn type_text(editor: &mut Editor, text: &str) {
        for character in text.chars() {
            // The interactive loop first tries a keybinding for each key.
            assert!(!editor.action(""));
            editor.type_character(character);
        }
    }

    #[test]
    fn setting_the_same_input_value_forgets_the_file_trigger() {
        let mut editor = Editor::default();
        editor.replace("src/".into());
        editor.remember_file_completion_trigger(0, editor.text.len(), false);
        assert!(editor.removed_file_trigger().is_some());
        editor.set_value("src/".into());
        assert_eq!(editor.text, "src/");
        assert!(editor.removed_file_trigger().is_none());
    }

    #[test]
    fn setting_input_value_breaks_kill_and_yank_without_losing_the_ring() {
        let mut editor = Editor::default();
        editor.set_value("one two".into());
        editor.action("tui.editor.deleteWordBackward");
        editor.set_value("first".into());
        editor.action("tui.editor.deleteWordBackward");
        editor.action("tui.editor.yank");
        assert_eq!(editor.text, "first");

        editor.set_value("first".into());
        editor.action("tui.editor.yankPop");
        assert_eq!(editor.text, "first");
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "");
        editor.action("tui.editor.yank");
        editor.action("tui.editor.yankPop");
        assert_eq!(editor.text, "two");

        editor.set_value("abcdef".into());
        editor.action("tui.editor.yankPop");
        assert_eq!(editor.text, "abcdef");
        assert_eq!(editor.cursor, 6);
    }

    #[test]
    fn completion_display_requires_an_unambiguous_forwarded_paste() {
        let mut editor = Editor::default();
        let payload = "A".repeat(1010);
        editor.paste(&payload);
        editor.insert("#m");

        let forwarded = format!("猫 {payload}#n RIGHT");
        let cursor = forwarded.len() - " RIGHT".len();
        let (display, visible_cursor, visible) =
            editor.completion_display(&forwarded, cursor).unwrap();
        assert_eq!(display, "猫 [paste #1 1010 chars]#n RIGHT");
        assert_eq!(&display[visible.start..visible_cursor], "#n");
        assert_eq!(&display[visible_cursor..visible.end], " RIGHT");

        let ambiguous = format!("A{payload}#n");
        assert!(
            editor
                .completion_display(&ambiguous, ambiguous.len())
                .is_none()
        );
        assert!(editor.completion_display("#n", 2).is_none());
    }

    #[test]
    fn paste_collapses_long_draft_visually_and_keeps_source_for_reads_and_submit() {
        let mut editor = Editor::default();
        editor.replace("左右".into());
        editor.cursor = "左".len();
        let paste = std::iter::repeat_n("私", 11)
            .collect::<Vec<_>>()
            .join("\r\n");
        let normalized = paste.replace("\r\n", "\n");

        editor.paste(&paste);
        let (rows, _, column) = editor.visible_rows(80, 6);
        assert_eq!(rows, ["左[paste #1 +11 lines]右"]);
        assert_eq!(column, UnicodeWidthStr::width("左[paste #1 +11 lines]"));
        assert_eq!(editor.text, format!("左{normalized}右"));
        editor.left();
        assert_eq!(editor.cursor, "左".len());
        editor.right();
        assert_eq!(editor.cursor, "左".len() + normalized.len());
        assert_eq!(editor.take(), format!("左{normalized}右"));
        assert!(editor.text.is_empty());
        editor.action("tui.editor.undo");
        assert_eq!(editor.visible_rows(80, 6).0, ["左[paste #1 +11 lines]右"]);
    }

    #[test]
    fn paste_tokens_survive_neighboring_edits_undo_and_literal_marker_text() {
        let mut editor = Editor::default();
        editor.replace("beforeafter".into());
        editor.cursor = "before".len();
        let paste = "🙂".repeat(501);
        editor.paste(&paste);
        let end = editor.cursor;
        let marker = "[paste #1 1002 chars]";
        assert_eq!(
            editor.visible_rows(80, 6).0,
            [format!("before{marker}after")]
        );

        editor.replace_range(0..6, "pre");
        editor.left();
        editor.insert(marker);
        assert_eq!(
            editor.visible_rows(80, 6).0,
            [format!("pr{marker}e{marker}after")]
        );
        assert_eq!(editor.text, format!("pr{marker}e{paste}after"));

        editor.action("tui.editor.undo");
        editor.action("tui.editor.undo");
        assert_eq!(editor.cursor, end);
        editor.backspace();
        assert_eq!(editor.text, "beforeafter");
        editor.action("tui.editor.undo");
        assert_eq!(
            editor.visible_rows(80, 6).0,
            [format!("before{marker}after")]
        );
        editor.action("tui.editor.undo");
        assert_eq!(editor.visible_rows(80, 6).0, ["beforeafter"]);
    }

    #[test]
    fn paste_editing_uses_marker_boundaries_instead_of_hidden_characters() {
        let mut editor = Editor::default();
        editor.paste(&format!("{}\\", "z".repeat(1001)));
        assert!(!editor.continued_line());
        assert_eq!(editor.text.as_bytes().last(), Some(&b'\\'));

        editor.cursor = 0;
        assert!(editor.jump_key(
            "tui.editor.jumpForward",
            KeyEvent::new(KeyCode::Char(']'), KeyModifiers::CONTROL)
        ));
        assert!(editor.jump_key("", KeyEvent::new(KeyCode::Char('z'), KeyModifiers::NONE)));
        assert_eq!(editor.cursor, 0);

        editor.right();
        let paste_end = editor.cursor;
        assert_eq!(editor.visible_neighbors().0, Some(']'));
        editor.paste("/tmp");
        assert_eq!(&editor.text[paste_end..], "/tmp");
    }

    #[test]
    fn paste_normalizes_line_endings_and_tabs_and_separates_paths() {
        let mut editor = Editor::default();
        editor.insert("see");
        editor.paste("/tmp/file\r\t♡\r\nnext\x1b[106;5ulast\x1b");
        assert_eq!(editor.text, "see /tmp/file\n    ♡\nnext\nlast");
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "see");
    }

    #[test]
    fn word_navigation_matches_punctuation_and_line_boundaries() {
        let mut editor = Editor::default();
        editor.replace("foo...bar/baz\n次の行".into());
        editor.cursor = 0;
        for position in [3, 6, 9, 10, 13, 14] {
            editor.action("tui.editor.cursorWordRight");
            assert_eq!(editor.cursor, position);
        }
        editor.action("tui.editor.cursorWordLeft");
        assert_eq!(editor.cursor, 13);
        editor.action("tui.editor.cursorWordLeft");
        assert_eq!(editor.cursor, 10);
    }

    #[test]
    fn word_navigation_handles_cjk_and_combining_text() {
        let mut editor = Editor::default();
        editor.replace("你好世界 test e\u{301}lan".into());
        editor.cursor = 0;
        editor.action("tui.editor.cursorWordRight");
        assert_eq!(&editor.text[..editor.cursor], "你好");
        editor.action("tui.editor.cursorWordRight");
        assert_eq!(&editor.text[..editor.cursor], "你好世界");
        editor.cursor = editor.text.len();
        editor.action("tui.editor.cursorWordLeft");
        assert_eq!(&editor.text[editor.cursor..], "e\u{301}lan");
        editor.action("tui.editor.deleteWordBackward");
        assert_eq!(editor.text, "你好世界 e\u{301}lan");
    }

    #[test]
    fn non_word_numeric_symbols_move_and_delete_with_adjacent_emoji() {
        let mut editor = Editor::default();
        editor.replace("😀²abc".into());
        editor.cursor = 0;
        editor.action("tui.editor.cursorWordRight");
        assert_eq!(editor.cursor, "😀²".len());
        editor.action("tui.editor.cursorWordLeft");
        assert_eq!(editor.cursor, 0);
        editor.action("tui.editor.deleteWordForward");
        assert_eq!(editor.text, "abc");
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "😀²abc");
        editor.cursor = "😀²".len();
        editor.action("tui.editor.deleteWordBackward");
        assert_eq!(editor.text, "abc");

        editor.replace("שלום test".into());
        editor.cursor = 0;
        editor.action("tui.editor.cursorWordRight");
        assert_eq!(editor.cursor, "שלום".len());
    }

    #[test]
    fn zwj_emoji_segments_remain_non_word_with_hebrew_fallback() {
        let mut editor = Editor::default();
        for text in ["a‍😀!b", "א‍😀!b"] {
            editor.replace(text.into());
            editor.cursor = 0;
            editor.action("tui.editor.cursorWordRight");
            assert_eq!(&editor.text[..editor.cursor], &text[..text.len() - 1]);
            editor.action("tui.editor.cursorWordLeft");
            assert_eq!(editor.cursor, 0);
            editor.action("tui.editor.deleteWordForward");
            assert_eq!(editor.text, "b");
            editor.action("tui.editor.undo");
            editor.cursor = text.len() - 1;
            editor.action("tui.editor.deleteWordBackward");
            assert_eq!(editor.text, "b");
        }
        editor.replace("אב'".into());
        editor.cursor = 0;
        editor.action("tui.editor.cursorWordRight");
        assert_eq!(&editor.text[..editor.cursor], "אב");
    }

    #[test]
    fn backward_word_actions_advance_and_preserve_punctuation_graphemes() {
        let mut editor = Editor::default();
        editor.replace("אב'".into());
        editor.action("tui.editor.cursorWordLeft");
        assert_eq!(&editor.text[..editor.cursor], "אב");
        editor.action("tui.editor.cursorWordLeft");
        assert_eq!(editor.cursor, 0);
        editor.cursor = editor.text.len();
        editor.action("tui.editor.deleteWordBackward");
        assert_eq!(editor.text, "אב");
        editor.action("tui.editor.deleteWordBackward");
        assert_eq!(editor.text, "");

        editor.replace("a.\u{301}b".into());
        editor.action("tui.editor.cursorWordLeft");
        assert_eq!(&editor.text[..editor.cursor], "a.\u{301}");
        editor.cursor = editor.text.len();
        editor.action("tui.editor.deleteWordBackward");
        assert_eq!(editor.text, "a.\u{301}");
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "a.\u{301}b");
    }

    #[test]
    fn word_deletion_uses_punctuation_and_preserves_undo() {
        let mut editor = Editor::default();
        editor.replace("foo.bar".into());
        editor.cursor = editor.text.len();
        editor.action("tui.editor.deleteWordBackward");
        assert_eq!(editor.text, "foo.");
        editor.action("tui.editor.deleteWordBackward");
        assert_eq!(editor.text, "foo");
        editor.action("tui.editor.yank");
        assert_eq!(editor.text, "foo.bar");
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "foo");
    }

    #[test]
    fn typing_undo_groups_words_and_individual_spaces() {
        let mut editor = Editor::default();
        type_text(&mut editor, "hello world  ");
        for expected in ["hello world ", "hello world", "hello", ""] {
            assert!(editor.action("tui.editor.undo"));
            assert_eq!(editor.text, expected);
            assert_eq!(editor.cursor, expected.len());
        }
    }

    #[test]
    fn undo_keeps_the_latest_thousand_steps_in_prompts_and_single_line_inputs() {
        for (insert, action) in [
            (
                Editor::insert as fn(&mut Editor, &str),
                Editor::action as fn(&mut Editor, &str) -> bool,
            ),
            (
                Editor::insert_settings_search,
                Editor::settings_search_action,
            ),
        ] {
            let mut editor = Editor::default();
            for _ in 0..1_005 {
                insert(&mut editor, "猫");
            }
            for count in (5..1_005).rev() {
                assert!(action(&mut editor, "tui.editor.undo"));
                assert_eq!(editor.text.len(), count * "猫".len());
                assert_eq!(editor.cursor, editor.text.len());
            }
            assert!(action(&mut editor, "tui.editor.undo"));
            assert_eq!(editor.text, "猫猫猫猫猫");
            let (rows, cursor_row, cursor_column) = editor.visible_rows(20, 5);
            assert_eq!(rows, ["猫猫猫猫猫"]);
            assert_eq!((cursor_row, cursor_column), (0, 10));
        }
    }

    #[test]
    fn typing_undo_respects_newlines_movement_and_atomic_insertion() {
        let mut editor = Editor::default();
        type_text(&mut editor, "hello");
        editor.action("tui.input.newLine");
        type_text(&mut editor, "world");
        for expected in ["hello\n", "hello", ""] {
            editor.action("tui.editor.undo");
            assert_eq!(editor.text, expected);
        }

        type_text(&mut editor, "abc");
        editor.action("tui.editor.cursorLeft");
        type_text(&mut editor, "XY");
        assert_eq!(editor.text, "abXYc");
        editor.action("tui.editor.undo");
        assert_eq!((&*editor.text, editor.cursor), ("abc", 2));
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "");

        type_text(&mut editor, "before");
        editor.insert(" pasted text");
        type_text(&mut editor, "after");
        for expected in ["before pasted text", "before", ""] {
            editor.action("tui.editor.undo");
            assert_eq!(editor.text, expected);
        }
    }

    #[test]
    fn typing_undo_preserves_unicode_and_resets_after_navigation() {
        let mut editor = Editor::default();
        type_text(&mut editor, "日本\u{00a0}e\u{301}👩\u{200d}💻");
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "日本");
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "");

        type_text(&mut editor, "ab");
        assert!(!editor.visual_move(80, -1));
        type_text(&mut editor, "c");
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "ab");
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "");
    }
    #[test]
    fn consecutive_kills_accumulate_in_direction_and_across_lines() {
        let mut editor = Editor::default();
        editor.insert("one two\n三 four");
        for _ in 0..4 {
            editor.action("tui.editor.deleteWordBackward");
        }
        assert_eq!(editor.text, "one ");
        editor.action("tui.editor.yank");
        assert_eq!(editor.text, "one two\n三 four");

        editor.action("tui.editor.cursorLineStart");
        editor.action("tui.editor.deleteToLineStart");
        editor.action("tui.editor.deleteToLineStart");
        editor.action("tui.editor.yank");
        assert_eq!(editor.text, "one two\n三 four");

        editor.cursor = 0;
        editor.action("tui.editor.cursorLineStart");
        editor.action("tui.editor.deleteToLineEnd");
        editor.action("tui.editor.deleteToLineEnd");
        editor.action("tui.editor.deleteToLineEnd");
        editor.action("tui.editor.yank");
        assert_eq!(editor.text, "one two\n三 four");
    }

    #[test]
    fn kill_ring_limits_separate_entries_but_accumulates_consecutive_kills() {
        let mut editor = Editor::default();
        for index in 0..35 {
            editor.replace(format!("entry{index}"));
            editor.action("tui.editor.deleteToLineStart");
        }
        assert_eq!(editor.kills.len(), 30);
        assert_eq!(editor.kills.first().unwrap().text, "entry34");
        assert_eq!(editor.kills.last().unwrap().text, "entry5");

        editor.replace("joined tail".into());
        editor.action("tui.editor.deleteWordBackward");
        editor.action("tui.editor.deleteWordBackward");
        assert_eq!(editor.kills.len(), 30);
        assert_eq!(editor.kills.first().unwrap().text, "joined tail");
        assert_eq!(editor.kills.last().unwrap().text, "entry6");
        editor.action("tui.editor.yank");
        assert_eq!(editor.text, "joined tail");
    }

    #[test]
    fn undo_word_deletion_restores_original_cursor_in_both_directions() {
        for (action, cursor, result) in [
            (
                "tui.editor.deleteWordBackward",
                "first\n".len(),
                "firstsecond",
            ),
            ("tui.editor.deleteWordForward", "first".len(), "firstsecond"),
            (
                "tui.editor.deleteWordBackward",
                "first\nsecond".len(),
                "first\n",
            ),
            ("tui.editor.deleteWordForward", 0, "\nsecond"),
        ] {
            let mut editor = Editor::default();
            editor.insert("first\nsecond");
            editor.cursor = cursor;
            editor.action(action);
            assert_eq!(editor.text, result, "{action}");
            editor.action("tui.editor.undo");
            assert_eq!(editor.text, "first\nsecond", "{action}");
            assert_eq!(editor.cursor, cursor, "{action}");
        }
    }

    #[test]
    fn undo_character_deletion_restores_original_cursor() {
        for (action, cursor) in [
            ("tui.editor.deleteCharBackward", 1),
            ("tui.editor.deleteCharForward", 0),
        ] {
            let mut editor = Editor::default();
            editor.insert("ab");
            editor.cursor = cursor;
            editor.action(action);
            editor.action("tui.editor.undo");
            assert_eq!(editor.text, "ab");
            assert_eq!(editor.cursor, cursor, "{action}");
        }
    }

    #[test]
    fn interrupted_kills_rotate_yanks_and_yank_pop_is_undoable() {
        let mut editor = Editor::default();
        editor.insert("alpha beta gamma");
        editor.action("tui.editor.deleteWordBackward");
        editor.action("tui.editor.cursorLeft");
        editor.action("tui.editor.cursorRight");
        editor.action("tui.editor.deleteWordBackward");
        editor.action("tui.editor.yank");
        assert_eq!(editor.text, "alpha beta ");
        editor.action("tui.editor.yankPop");
        assert_eq!(editor.text, "alpha gamma");
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "alpha beta ");
        // Pi rotates the ring itself, so a later yank uses the rotated entry.
        editor.action("tui.editor.yank");
        assert_eq!(editor.text, "alpha beta gamma");
    }

    #[test]
    fn yank_pop_and_undo_preserve_the_origin_of_the_current_text() {
        let mut editor = Editor::default();
        editor.replace("ordinary".into());
        editor.action("tui.editor.deleteToLineStart");
        editor.prepend_draft(
            "withdrawn text",
            std::slice::from_ref(&(0.."withdrawn text".len())),
        );
        editor.action("tui.editor.deleteWordBackward");
        editor.action("tui.editor.deleteWordBackward");
        assert!(editor.text.is_empty());
        assert!(!editor.has_session_bound_text());

        editor.insert("prefix ");
        editor.action("tui.editor.yank");
        assert_eq!(editor.text, "prefix withdrawn text");
        assert!(editor.has_session_bound_text());
        editor.action("tui.editor.yankPop");
        assert_eq!(editor.text, "prefix ordinary");
        assert!(!editor.has_session_bound_text());
        editor.action("tui.editor.yankPop");
        assert_eq!(editor.text, "prefix withdrawn text");
        assert!(editor.has_session_bound_text());

        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "prefix ordinary");
        assert!(!editor.has_session_bound_text());
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "prefix withdrawn text");
        assert!(editor.has_session_bound_text());
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "prefix ");
        assert!(!editor.has_session_bound_text());

        editor.replace("prefix ".into());
        editor.prepend_draft("withdrawn ", std::slice::from_ref(&(0.."withdrawn ".len())));
        editor.action("tui.editor.yank");
        editor.action("tui.editor.yankPop");
        assert_eq!(editor.text, "withdrawn prefix ordinary");
        assert!(editor.has_session_bound_text());
    }

    #[test]
    fn mixed_kills_keep_only_the_withdrawn_bytes_bound_after_yank() {
        let mut editor = Editor::default();
        editor.prepend_draft("猫犬", std::slice::from_ref(&(0.."猫犬".len())));
        editor.replace_range("猫".len().."猫".len(), "ordinary");
        editor.action("tui.editor.cursorLineEnd");
        editor.action("tui.editor.deleteToLineStart");
        editor.action("tui.editor.yank");
        assert_eq!(editor.text, "猫ordinary犬");

        editor.backspace();
        assert!(editor.has_session_bound_text());
        editor.action("tui.editor.cursorLineStart");
        editor.delete();
        assert_eq!(editor.text, "ordinary");
        assert!(!editor.has_session_bound_text());

        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "猫ordinary");
        assert!(editor.has_session_bound_text());
    }

    #[test]
    fn jumps_across_lines_without_inserting_the_target() {
        let mut editor = Editor::default();
        editor.insert("最初\n東京 京");
        let key = KeyEvent::new(KeyCode::Char('京'), KeyModifiers::NONE);
        editor.jump_key("tui.editor.jumpBackward", key);
        assert!(editor.jump_key("", key));
        assert_eq!(editor.cursor, "最初\n東京 ".len());
        editor.jump_key("tui.editor.jumpBackward", key);
        assert!(editor.jump_key("", key));
        assert_eq!(editor.cursor, "最初\n東".len());
        editor.jump_key("tui.editor.jumpForward", key);
        editor.jump_key("", key);
        assert_eq!(editor.cursor, "最初\n東京 ".len());
        assert_eq!(editor.text, "最初\n東京 京");

        editor.insert("\\");
        assert!(editor.continued_line());
        assert_eq!(editor.text, "最初\n東京 \n京");
        assert!(editor.action("tui.editor.undo"));
        assert_eq!(editor.text, "最初\n東京 \\京");
    }

    #[test]
    fn kill_yank_undo_and_multiline_movement_preserve_unicode() {
        let mut editor = Editor::default();
        editor.insert("日本\nhello world");
        editor.action("tui.editor.deleteWordBackward");
        assert_eq!(editor.text, "日本\nhello ");
        editor.action("tui.editor.yank");
        assert_eq!(editor.text, "日本\nhello world");
        editor.action("tui.editor.undo");
        assert_eq!(editor.text, "日本\nhello ");
        assert!(editor.vertical(false));
        assert_eq!(editor.cursor, "日本".len());
        editor.action("tui.editor.cursorLineStart");
        assert_eq!(editor.cursor, 0);
    }
}
