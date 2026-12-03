//! Correlate background autocomplete calls with the draft that requested them.
use std::ops::Range;

use crossterm::event::KeyEvent;
use pi_rs::{
    AutocompleteCall, AutocompleteCallback, AutocompleteDraft, AutocompleteReply,
    UiAutocompleteItem,
};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Cli, Editor, Picker, View, Worker, builtin_candidates, catalog_candidates};

fn token_separator(ch: char) -> bool {
    ch.is_whitespace() || "，．：；！？（）［］｛｝“”‘’…—、。".contains(ch)
}

fn wrapper_end(ch: char) -> Option<char> {
    match ch {
        '(' => Some(')'),
        '[' => Some(']'),
        '{' => Some('}'),
        '<' => Some('>'),
        '`' => Some('`'),
        _ => None,
    }
}

fn strip_wrappers(prefix: &str, start: usize) -> usize {
    let mut start = start;
    while let Some(open) = prefix[start..].chars().next() {
        let Some(close) = wrapper_end(open) else {
            break;
        };
        let after = start + open.len_utf8();
        if prefix[after..].contains(close) {
            break;
        }
        start = after;
    }
    start
}

fn unclosed_quote(prefix: &str) -> Option<usize> {
    let mut open = None;
    for (index, _) in prefix.match_indices('"') {
        open = if open.is_some() { None } else { Some(index) };
    }
    let quote = open?;
    let start = if prefix[..quote].ends_with('@') {
        quote - 1
    } else {
        quote
    };
    let before = prefix[..start].trim_end_matches(|ch| wrapper_end(ch).is_some());
    (before.is_empty() || before.ends_with(|ch| token_separator(ch) || matches!(ch, '=' | '\'')))
        .then_some(start)
}

pub(super) fn symbol_token_start(prefix: &str) -> usize {
    if let Some(start) = unclosed_quote(prefix)
        && prefix[start..].starts_with("@\"")
    {
        return start;
    }
    let start = prefix.rfind(token_separator).map_or(0, |index| {
        index + prefix[index..].chars().next().unwrap().len_utf8()
    });
    strip_wrappers(prefix, start)
}

pub(super) fn path_token_start(prefix: &str) -> usize {
    if let Some(start) = unclosed_quote(prefix) {
        return start;
    }
    let start = prefix
        .rfind(|ch| token_separator(ch) || matches!(ch, '=' | '\'' | '"'))
        .map_or(0, |index| {
            index + prefix[index..].chars().next().unwrap().len_utf8()
        });
    strip_wrappers(prefix, start)
}

pub(super) fn slash_name(prefix: &str) -> bool {
    !prefix.contains('\n')
        && prefix
            .trim_start()
            .strip_prefix('/')
            .is_some_and(|name| !name.contains(|ch: char| ch.is_whitespace() || ch == '/'))
}

pub(super) fn natural_builtin(view: &View) -> bool {
    view.editor
        .completion_prefix()
        .is_some_and(|(boundary, prefix)| {
            boundary == 0 && slash_name(prefix)
                || prefix[symbol_token_start(prefix)..].starts_with('@')
        })
}

fn literal_prefix_range(draft: &AutocompleteDraft, prefix: &str) -> Option<Range<usize>> {
    let left = draft.text[..draft.cursor].rsplit('\n').next()?;
    left.strip_suffix(prefix)?;
    Some(draft.cursor - prefix.len()..draft.cursor)
}

pub(super) fn default_edit(
    draft: &str,
    mut range: std::ops::Range<usize>,
    value: &str,
) -> (std::ops::Range<usize>, usize) {
    let prefix = &draft[range.clone()];
    let quoted = prefix.starts_with('"') || prefix.starts_with("@\"");
    let mut cursor = range.start + value.len();
    if quoted && value.ends_with('"') {
        if draft[range.end..].starts_with('"') {
            range.end += 1;
        }
        if value.ends_with("/\"") {
            cursor -= 1;
        }
    }
    (range, cursor)
}

fn native_edit(draft: &AutocompleteDraft, range: Range<usize>, value: &str) -> AutocompleteReply {
    let (range, cursor) = default_edit(&draft.text, range, value);
    AutocompleteReply::Edit {
        start: range.start,
        end: range.end,
        text: value.to_owned(),
        cursor,
    }
}

fn utf16_byte_offset(line: &str, mut units: usize) -> Option<usize> {
    for (byte, ch) in line.char_indices() {
        if units == 0 {
            return Some(byte);
        }
        units = units.checked_sub(ch.len_utf16())?;
    }
    (units == 0).then_some(line.len())
}

/// Pi's CombinedAutocompleteProvider applies a prefix in UTF-16 coordinates.
fn combined_edit(
    draft: &AutocompleteDraft,
    prefix: &str,
    item: &UiAutocompleteItem,
) -> Option<AutocompleteReply> {
    let before = &draft.text[..draft.cursor];
    let line_start = before.rfind('\n').map_or(0, |index| index + 1);
    let after = &draft.text[draft.cursor..];
    let line_end = draft.cursor + after.find('\n').unwrap_or(after.len());
    let line = &draft.text[line_start..line_end];
    let column = before[line_start..].encode_utf16().count();
    let prefix_len = prefix.encode_utf16().count();
    // A negative end in JavaScript's slice(0, end) is relative to the line end.
    let kept = if column >= prefix_len {
        column - prefix_len
    } else {
        line.encode_utf16()
            .count()
            .saturating_sub(prefix_len - column)
    };
    let kept = utf16_byte_offset(line, kept)?;
    let before_prefix = &line[..kept];
    let quoted = prefix.starts_with('"') || prefix.starts_with("@\"");
    let item_closes_quote = item.value.ends_with('"');
    let end = draft.cursor + usize::from(quoted && item_closes_quote && after.starts_with('"'));
    let slash = prefix.strip_prefix('/').is_some_and(|name| {
        before_prefix
            .chars()
            .all(|ch| ch == '\u{feff}' || (ch != '\u{0085}' && ch.is_whitespace()))
            && !name.contains('/')
    });
    let directory = item.label.as_deref().unwrap_or(&item.value).ends_with('/');
    let attachment_space = prefix.starts_with('@') && !directory;
    let suffix = if slash || attachment_space { " " } else { "" };
    let opening = if slash { "/" } else { "" };
    let cursor = line_start + kept + opening.len() + item.value.len() + suffix.len()
        - usize::from(!slash && directory && item_closes_quote);
    let (start, kept_right) = if line_start + kept <= draft.cursor {
        (line_start + kept, "")
    } else {
        (draft.cursor, &before_prefix[draft.cursor - line_start..])
    };
    Some(AutocompleteReply::Edit {
        start,
        end,
        text: format!("{kept_right}{opening}{}{suffix}", item.value),
        cursor,
    })
}

#[derive(Default)]
pub(super) struct DynamicAutocomplete {
    providers: Vec<AutocompleteCallback>,
    pending: Option<Pending>,
    cancelled: Option<Uuid>,
    menu: Option<Menu>,
    submit: Option<KeyEvent>,
}

struct Menu {
    draft: AutocompleteDraft,
    prefix: String,
    replacement: Option<Range<usize>>,
    command: bool,
}

struct Pending {
    id: Uuid,
    call: AutocompleteCall,
    fallback: Option<AutocompleteReply>,
    original_token: Option<Range<usize>>,
    command: bool,
    submit: Option<KeyEvent>,
}

impl DynamicAutocomplete {
    pub(super) fn register(
        &mut self,
        key: String,
        extension: Option<String>,
        triggers: Vec<char>,
    ) -> bool {
        let index = self
            .providers
            .iter()
            .position(|provider| provider.key == key);
        if let Some(extension) = extension {
            let provider = AutocompleteCallback {
                key,
                extension,
                triggers,
            };
            if let Some(index) = index {
                self.providers[index] = provider;
            } else if self.providers.len() < 32 {
                self.providers.push(provider);
            } else {
                return false;
            }
        } else if let Some(index) = index {
            self.providers.remove(index);
        }
        true
    }

    pub(super) fn clear(&mut self) -> bool {
        let changed = !self.providers.is_empty();
        self.providers.clear();
        self.invalidate();
        changed
    }

    pub(super) fn invalidate(&mut self) {
        if let Some(pending) = self.pending.take() {
            self.cancelled = Some(pending.id);
        }
        self.menu = None;
        self.submit = None;
    }

    pub(super) fn is_suggesting(&self) -> bool {
        matches!(
            self.pending.as_ref().map(|pending| &pending.call),
            Some(AutocompleteCall::GetSuggestions { .. })
        )
    }

    pub(super) fn is_applying(&self) -> bool {
        self.pending
            .as_ref()
            .is_some_and(|pending| matches!(pending.call, AutocompleteCall::ApplyCompletion { .. }))
    }

    pub(super) fn submits_command(&self) -> bool {
        self.menu.as_ref().is_some_and(|menu| menu.command)
    }

    pub(super) fn defer_submit(&mut self, key: KeyEvent) -> bool {
        if let Some(pending) = &mut self.pending
            && matches!(pending.call, AutocompleteCall::ApplyCompletion { .. })
        {
            pending.submit = Some(key);
            return true;
        }
        false
    }

    pub(super) fn take_submit(&mut self) -> Option<KeyEvent> {
        self.submit.take()
    }

    fn send(
        &mut self,
        worker: &mut Worker,
        call: AutocompleteCall,
        fallback: Option<AutocompleteReply>,
        original_token: Option<Range<usize>>,
        command: bool,
    ) -> bool {
        self.invalidate();
        let id = Uuid::new_v4();
        if worker
            .send(json!({
                "type":"autocomplete", "id":id, "providers":self.providers,
                "call":call, "fallback":fallback,
            }))
            .is_err()
        {
            return false;
        }
        self.pending = Some(Pending {
            id,
            call,
            fallback,
            original_token,
            command,
            submit: None,
        });
        true
    }
}

impl View {
    fn autocomplete_draft(&self) -> AutocompleteDraft {
        AutocompleteDraft {
            text: self.editor.text.clone(),
            cursor: self.editor.cursor,
        }
    }

    fn autocomplete_current(&self, draft: &AutocompleteDraft) -> bool {
        self.editor.text == draft.text && self.editor.cursor == draft.cursor
    }

    pub(super) fn check_dynamic_autocomplete(&mut self, worker: Option<&mut Worker>) {
        let blocks = !self.dialogs.is_empty()
            || self.local_editor.is_some()
            || self.search.is_some()
            || self
                .picker
                .as_ref()
                .is_some_and(|picker| !picker.is_completion());
        let stale = self
            .dynamic_autocomplete
            .pending
            .as_ref()
            .is_some_and(|pending| blocks || !self.autocomplete_current(pending.call.draft()))
            || self
                .dynamic_autocomplete
                .menu
                .as_ref()
                .is_some_and(|menu| blocks || !self.autocomplete_current(&menu.draft));
        if stale {
            self.close_extension_completion();
        }
        if let Some(id) = self.dynamic_autocomplete.cancelled.take()
            && let Some(worker) = worker
        {
            let _ = worker.send(json!({"type":"cancel_autocomplete", "id":id}));
        }
    }

    fn original_completion_token(&self) -> Option<Range<usize>> {
        let (boundary, prefix) = self.editor.completion_prefix()?;
        let line = prefix.rsplit('\n').next()?;
        let offset = if boundary == 0 && slash_name(prefix) {
            line.len() - line.trim_start().len()
        } else {
            let start = symbol_token_start(line);
            let trigger = line[start..].chars().next()?;
            let registered = self
                .dynamic_autocomplete
                .providers
                .iter()
                .any(|provider| provider.triggers.contains(&trigger))
                || self
                    .autocomplete_providers
                    .iter()
                    .any(|(_, provider)| provider.trigger == trigger);
            if !matches!(trigger, '#' | '@') && !registered {
                return None;
            }
            start
        };
        Some(self.editor.cursor - line.len() + offset..self.editor.cursor)
    }

    pub(super) fn request_dynamic_suggestions(
        &mut self,
        args: &Cli,
        worker: Option<&mut Worker>,
        explicit: bool,
        refresh: bool,
    ) -> bool {
        let Some(worker) = worker else { return false };
        if self.dynamic_autocomplete.providers.is_empty() || self.editor.text.len() > 128 * 1024 {
            return false;
        }
        let slash = self
            .editor
            .completion_prefix()
            .is_some_and(|(boundary, prefix)| boundary == 0 && slash_name(prefix));
        let original_token = self.original_completion_token();
        if !explicit && !refresh && original_token.is_none() {
            return false;
        }
        let force = explicit && !slash;
        let draft = self.autocomplete_draft();
        let (fallback, command) = if let Some(catalog) =
            catalog_candidates(&self.editor, &self.autocomplete_providers, explicit)
        {
            (Some(catalog), false)
        } else {
            let builtin = (explicit || natural_builtin(self))
                .then(|| builtin_candidates(args, &self.editor, &self.resources, true))
                .flatten();
            let command = builtin.as_ref().is_some_and(|(range, _)| {
                draft.text[..range.start].trim().is_empty()
                    && draft.text[range.start..].starts_with('/')
            });
            (builtin, command)
        };
        let fallback = fallback.map(|(range, items)| AutocompleteReply::Suggestions {
            prefix: draft.text[range].to_owned(),
            items,
        });
        self.dynamic_autocomplete.send(
            worker,
            AutocompleteCall::GetSuggestions { draft, force },
            fallback,
            original_token,
            command,
        )
    }

    pub(super) fn apply_dynamic_completion(
        &mut self,
        worker: Option<&mut Worker>,
        item: &UiAutocompleteItem,
    ) -> bool {
        let Some(Menu {
            draft,
            prefix,
            replacement,
            ..
        }) = self.dynamic_autocomplete.menu.take()
        else {
            return false;
        };
        if !self.autocomplete_current(&draft) {
            return true;
        }
        let fallback = if let Some(range) = replacement {
            Some(native_edit(&draft, range, &item.value))
        } else {
            let visible = self
                .editor
                .completion_prefix()
                .map(|(boundary, _)| boundary);
            combined_edit(&draft, &prefix, item).filter(|reply| {
                matches!(reply, AutocompleteReply::Edit { start, .. }
                    if visible.is_some_and(|boundary| *start >= boundary))
            })
        };
        if let Some(worker) = worker
            && self.dynamic_autocomplete.send(
                worker,
                AutocompleteCall::ApplyCompletion {
                    draft,
                    prefix,
                    item: item.clone(),
                },
                fallback.clone(),
                None,
                false,
            )
        {
            return true;
        }
        if let Some(AutocompleteReply::Edit {
            start,
            end,
            text,
            cursor,
        }) = fallback
        {
            self.editor.replace_range(start..end, &text);
            self.editor.cursor = cursor;
        }
        true
    }

    pub(super) fn reply_autocomplete_fallback(
        &self,
        args: &Cli,
        worker: &mut Worker,
        event: &Value,
    ) -> pi_rs::Result<()> {
        let id = serde_json::from_value::<Uuid>(event["id"].clone())?;
        let query = serde_json::from_value::<Uuid>(event["query"].clone())?;
        let call = serde_json::from_value::<AutocompleteCall>(event["call"].clone())?;
        let reply = self
            .dynamic_autocomplete
            .pending
            .as_ref()
            .filter(|pending| pending.id == id && self.autocomplete_current(pending.call.draft()))
            .and_then(|_| self.delegated_fallback(args, &call));
        worker.send(json!({"type":"autocomplete_fallback","id":id,"query":query,"reply":reply}))
    }

    fn delegated_fallback(&self, args: &Cli, call: &AutocompleteCall) -> Option<AutocompleteReply> {
        if !call.valid_input() {
            return None;
        }
        match call {
            AutocompleteCall::GetSuggestions { draft, force } => {
                // Pi's lower provider sees the supplied current line, even when the
                // line differs from the interactive editor's current line.
                let before = &draft.text[..draft.cursor];
                let line = before.rsplit_once('\n').map_or(before, |(_, line)| line);
                let mut editor = Editor::default();
                editor.replace(line.to_owned());
                let candidates = catalog_candidates(&editor, &self.autocomplete_providers, *force)
                    .or_else(|| {
                        let path = &line[path_token_start(line)..];
                        let builtin = *force
                            || slash_name(line)
                            || path.starts_with(['@', '"', '.'])
                            || path.contains('/')
                            || (!line.is_empty() && path.is_empty());
                        builtin
                            .then(|| builtin_candidates(args, &editor, &self.resources, !force))
                            .flatten()
                    })?;
                let (range, items) = candidates;
                Some(AutocompleteReply::Suggestions {
                    prefix: line[range].to_owned(),
                    items,
                })
            }
            AutocompleteCall::ApplyCompletion {
                draft,
                prefix,
                item,
            } => literal_prefix_range(draft, prefix)
                .map(|range| native_edit(draft, range, &item.value))
                .or_else(|| combined_edit(draft, prefix, item)),
            _ => None,
        }
    }

    pub(super) fn receive_dynamic_autocomplete(
        &mut self,
        args: &Cli,
        worker: &mut Worker,
        event: &Value,
    ) -> bool {
        let Ok(id) = serde_json::from_value::<Uuid>(event["id"].clone()) else {
            return false;
        };
        let Some(pending) = &self.dynamic_autocomplete.pending else {
            return false;
        };
        if pending.id != id {
            return false;
        }
        let pending = self
            .dynamic_autocomplete
            .pending
            .take()
            .expect("matched autocomplete");
        let draft = pending.call.draft().clone();
        if !self.autocomplete_current(&draft) {
            return false;
        }
        let override_reply = serde_json::from_value::<AutocompleteReply>(event["reply"].clone())
            .ok()
            .filter(|reply| reply.valid_for(&pending.call));
        let overridden = override_reply.is_some();
        let reply = override_reply.or(pending.fallback);
        match (pending.call, reply) {
            (
                AutocompleteCall::GetSuggestions { force, .. },
                Some(AutocompleteReply::Suggestions { prefix, items }),
            ) => {
                // The wrapper's prefix belongs to its supplied snapshot. Keep it for
                // ApplyCompletion. Prefer a literal or captured native range before
                // falling back to Pi's default application on the original draft.
                let replacement = literal_prefix_range(&draft, &prefix)
                    .filter(|range| {
                        self.editor
                            .completion_prefix()
                            .is_some_and(|(boundary, _)| range.start >= boundary)
                    })
                    .or(pending.original_token);
                let command = if overridden {
                    prefix.starts_with('/')
                        && replacement.as_ref().is_some_and(|range| {
                            draft.text[..range.start].trim().is_empty()
                                && draft.text[range.clone()].starts_with('/')
                        })
                } else {
                    pending.command
                };
                let range = replacement.clone().unwrap_or(draft.cursor..draft.cursor);
                self.dynamic_autocomplete.menu = Some(Menu {
                    draft,
                    prefix: prefix.clone(),
                    replacement,
                    command,
                });
                if force && items.len() == 1 {
                    self.apply_dynamic_completion(Some(worker), &items[0]);
                } else {
                    let mut picker = Picker::extension_completion(
                        items,
                        range,
                        args.settings.autocomplete_max_visible(),
                    );
                    picker.focus_completion(&prefix);
                    self.picker = Some(picker);
                }
            }
            (
                AutocompleteCall::ApplyCompletion { .. },
                Some(AutocompleteReply::Edit {
                    start,
                    end,
                    text,
                    cursor,
                }),
            ) => {
                self.editor.replace_range(start..end, &text);
                self.editor.cursor = cursor;
                self.dynamic_autocomplete.submit = pending.submit;
            }
            _ => {}
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn autocomplete_virtual_prefix_matches_upstream_combined_application() {
        // These results came from CombinedAutocompleteProvider.applyCompletion
        // at upstream Pi 4fcd17e92, with the same lines, cursor, item, and prefix.
        let samples = [
            (
                "say plain",
                " RIGHT",
                "/hotk",
                "/hotkeys",
                "/hotkeys",
                "say /hotkeys",
                " RIGHT",
            ),
            (
                "猫 café plain",
                " RIGHT",
                "/hotk",
                "/hotkeys",
                "/hotkeys",
                "猫 café /hotkeys",
                " RIGHT",
            ),
            (
                "x",
                " RIGHT",
                "/hotk",
                "/hotkeys",
                "/hotkeys",
                "x R/hotkeys",
                " RIGHT",
            ),
            (
                "abc",
                "\" right",
                "@\"a",
                "@\"archive/\"",
                "archive/",
                "@\"archive/",
                "\" right",
            ),
            (
                "abc",
                "\" right",
                "@\"a",
                "@\"read me\"",
                "read me",
                "@\"read me\" ",
                " right",
            ),
            ("abc", " RIGHT", "/xx", "quit", "quit", "/quit ", " RIGHT"),
        ];
        for (left, right, prefix, value, label, expected_left, expected_right) in samples {
            let draft = AutocompleteDraft {
                text: format!("{left}{right}"),
                cursor: left.len(),
            };
            let item = UiAutocompleteItem {
                value: value.into(),
                label: Some(label.into()),
                description: None,
            };
            let Some(AutocompleteReply::Edit {
                start,
                end,
                text,
                cursor,
            }) = combined_edit(&draft, prefix, &item)
            else {
                panic!("expected a representable edit for {left:?}");
            };
            let mut actual = draft.text;
            actual.replace_range(start..end, &text);
            assert_eq!(
                (&actual[..cursor], &actual[cursor..]),
                (expected_left, expected_right)
            );
        }
    }

    #[test]
    fn autocomplete_virtual_prefix_does_not_split_a_surrogate_pair() {
        let draft = AutocompleteDraft {
            text: "😀abc RIGHT".into(),
            cursor: "😀abc".len(),
        };
        let item = UiAutocompleteItem {
            value: "done".into(),
            label: None,
            description: None,
        };
        // Pi returns a string containing an unpaired high surrogate for this input.
        assert!(combined_edit(&draft, "xxxx", &item).is_none());
    }
}
