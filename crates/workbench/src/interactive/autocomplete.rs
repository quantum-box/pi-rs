//! Correlate background autocomplete calls with the draft that requested them.
use std::collections::VecDeque;
use std::ops::Range;

use crossterm::event::{Event, KeyEvent};
use pi_rs::{
    AutocompleteCall, AutocompleteCallback, AutocompleteDraft, AutocompleteReply,
    UiAutocompleteItem,
};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Cli, Editor, Picker, View, Worker, builtin_candidates, catalog_candidates};

fn token_separator(ch: char) -> bool {
    pi_whitespace(ch) || "，．：；！？（）［］｛｝“”‘’…—、。".contains(ch)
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

fn at_file_prefix(prefix: &str) -> bool {
    prefix[path_token_start(prefix)..].starts_with('@')
}

pub(super) fn slash_name(prefix: &str) -> bool {
    !prefix.contains('\n')
        && prefix
            .trim_start_matches(pi_whitespace)
            .strip_prefix('/')
            .is_some_and(|name| !name.contains([' ', '/']))
        // Pi lets an active file token take precedence over the slash name.
        && !at_file_prefix(prefix)
}

/// Return the command name and the normalized command text for terminal submission.
pub(super) fn slash_submission(input: &str) -> Option<(&str, &str)> {
    let command = input.trim_matches(pi_whitespace);
    let name = command.split(pi_whitespace).next()?;
    // Picking a multi-component path only edits the draft. Submitting it
    // explicitly still consults the worker, which owns extension commands
    // whose names may contain a slash.
    name.starts_with('/').then_some((name, command))
}

pub(super) fn command_completion_rank(query: &[String], value: &str) -> Option<(bool, f64)> {
    use crate::ui::session_search::fuzzy_score_exact;

    let name = value.strip_prefix('/')?;
    let score = |text: &str| {
        let text = text.to_lowercase();
        query.iter().try_fold(0.0, |sum, token| {
            fuzzy_score_exact(token, &text).map(|score| sum + score)
        })
    };
    if let Some(skill_name) = name.strip_prefix("skill:") {
        // Pi appends matches found only through the full skill invocation
        // after all bare-name matches.
        score(skill_name)
            .map(|score| (false, score))
            .or_else(|| score(name).map(|score| (true, score)))
    } else {
        score(name).map(|score| (false, score))
    }
}

pub(super) fn natural_builtin(view: &View) -> bool {
    view.editor
        .completion_prefix()
        .is_some_and(|(boundary, prefix)| {
            boundary == 0 && slash_name(prefix) || at_file_prefix(prefix)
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

/// Native commands carry a leading slash. Pi's provider supplies bare names
/// because its application step inserts the slash.
fn pi_command_items(items: &mut [UiAutocompleteItem]) {
    for item in items {
        if let Some(name) = item.value.strip_prefix('/') {
            item.value = name.to_owned();
        }
        let label = item.label.as_deref().unwrap_or(&item.value);
        item.label = Some(label.strip_prefix('/').unwrap_or(label).to_owned());
    }
}

pub(super) fn pi_whitespace(ch: char) -> bool {
    ch == '\u{feff}' || (ch != '\u{0085}' && ch.is_whitespace())
}

/// Pi's CombinedAutocompleteProvider applies a prefix in UTF-16 coordinates.
fn combined_edit(
    draft: &AutocompleteDraft,
    prefix: &str,
    item: &UiAutocompleteItem,
) -> Option<AutocompleteReply> {
    combined_edit_within(draft, prefix, item, 0..draft.text.len())
}

fn combined_edit_within(
    draft: &AutocompleteDraft,
    prefix: &str,
    item: &UiAutocompleteItem,
    visible: Range<usize>,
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
    let editable_start = visible.start.max(line_start) - line_start;
    let editable_end = visible.end.min(line_end) - line_start;
    let kept = if editable_start == 0 && editable_end == line.len() {
        utf16_byte_offset(line, kept)?
    } else {
        let editable = &line[editable_start..editable_end];
        let before_editable = line[..editable_start].encode_utf16().count();
        let clipped = kept
            .saturating_sub(before_editable)
            .min(editable.encode_utf16().count());
        editable_start + utf16_byte_offset(editable, clipped)?
    };
    let before_prefix = &line[..kept];
    let quoted = prefix.starts_with('"') || prefix.starts_with("@\"");
    let item_closes_quote = item.value.ends_with('"');
    let end = (draft.cursor + usize::from(quoted && item_closes_quote && after.starts_with('"')))
        .min(visible.end);
    let slash = prefix
        .strip_prefix('/')
        .is_some_and(|name| before_prefix.chars().all(pi_whitespace) && !name.contains('/'));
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
    input: VecDeque<Event>,
}

struct Menu {
    draft: AutocompleteDraft,
    prefix: String,
    application: DefaultApplication,
    command: bool,
}

enum DefaultApplication {
    Native(Option<Range<usize>>),
    Combined,
}

struct Pending {
    id: Uuid,
    call: AutocompleteCall,
    fallback: Option<AutocompleteReply>,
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

    fn is_applying(&self) -> bool {
        self.pending
            .as_ref()
            .is_some_and(|pending| matches!(pending.call, AutocompleteCall::ApplyCompletion { .. }))
    }

    pub(super) fn defer_input(&mut self, event: Event) -> Option<Event> {
        if self.is_applying() && matches!(event, Event::Key(_) | Event::Paste(_) | Event::Mouse(_))
        {
            self.input.push_back(event);
            None
        } else {
            Some(event)
        }
    }

    pub(super) fn next_input(&mut self) -> Option<Event> {
        if self.is_applying() {
            None
        } else {
            self.input.pop_front()
        }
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
        command: bool,
    ) -> bool {
        self.invalidate();
        let id = Uuid::new_v4();
        let mut provider_fallback = fallback.clone();
        if command
            && let Some(AutocompleteReply::Suggestions { items, .. }) = &mut provider_fallback
        {
            pi_command_items(items);
        }

        if worker
            .send(json!({
                "type":"autocomplete", "id":id, "providers":self.providers,
                "call":call, "fallback":provider_fallback,
            }))
            .is_err()
        {
            return false;
        }
        self.pending = Some(Pending {
            id,
            call,
            fallback,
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
        if let Some(cancellation) = self.take_autocomplete_cancellation()
            && let Some(worker) = worker
        {
            let _ = worker.send(cancellation);
        }
    }

    fn take_autocomplete_cancellation(&mut self) -> Option<Value> {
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
        self.dynamic_autocomplete
            .cancelled
            .take()
            .map(|id| json!({"type":"cancel_autocomplete", "id":id}))
    }

    fn has_autocomplete_trigger(&self) -> bool {
        let Some((boundary, prefix)) = self.editor.completion_prefix() else {
            return false;
        };
        if boundary == 0 && slash_name(prefix) {
            return true;
        }
        let line = prefix.rsplit('\n').next().unwrap_or_default();
        if at_file_prefix(line) {
            return true;
        }
        let Some(trigger) = line[symbol_token_start(line)..].chars().next() else {
            return false;
        };
        matches!(trigger, '#' | '@')
            || self
                .dynamic_autocomplete
                .providers
                .iter()
                .any(|provider| provider.triggers.contains(&trigger))
            || self
                .autocomplete_providers
                .iter()
                .any(|(_, provider)| provider.trigger == trigger)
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
        if !explicit && !refresh && !self.has_autocomplete_trigger() {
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
            let command = slash && builtin.is_some();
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
            command,
        )
    }

    fn combined_editor_edit(
        &self,
        draft: &AutocompleteDraft,
        prefix: &str,
        item: &UiAutocompleteItem,
    ) -> Option<AutocompleteReply> {
        let (text, visible_cursor, visible) =
            self.editor.completion_display(&draft.text, draft.cursor)?;
        if matches!(text, std::borrow::Cow::Borrowed(_)) {
            return combined_edit(draft, prefix, item);
        }
        let projected = AutocompleteDraft {
            text: text.into_owned(),
            cursor: visible_cursor,
        };
        let AutocompleteReply::Edit {
            start,
            end,
            text,
            cursor,
        } = combined_edit_within(&projected, prefix, item, visible)?
        else {
            return None;
        };
        // Both endpoints are in the same visible span as the cursor, so its
        // relative offsets map directly back to the expanded draft.
        let original_start = draft.cursor - (visible_cursor - start);
        Some(AutocompleteReply::Edit {
            start: original_start,
            end: draft.cursor + (end - visible_cursor),
            text,
            cursor: original_start + (cursor - start),
        })
    }

    pub(super) fn apply_dynamic_completion(
        &mut self,
        worker: Option<&mut Worker>,
        item: &UiAutocompleteItem,
    ) -> bool {
        let Some(Menu {
            draft,
            prefix,
            application,
            command,
        }) = self.dynamic_autocomplete.menu.take()
        else {
            return false;
        };
        if !self.autocomplete_current(&draft) {
            return true;
        }
        let mut provider_item = item.clone();
        if command && matches!(application, DefaultApplication::Native(_)) {
            pi_command_items(std::slice::from_mut(&mut provider_item));
        }
        let fallback = match application {
            DefaultApplication::Native(range) => {
                range.map(|range| native_edit(&draft, range, &item.value))
            }
            DefaultApplication::Combined => self.combined_editor_edit(&draft, &prefix, item),
        };
        if let Some(worker) = worker
            && self.dynamic_autocomplete.send(
                worker,
                AutocompleteCall::ApplyCompletion {
                    draft,
                    prefix,
                    item: provider_item,
                },
                fallback.clone(),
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
            self.editor
                .replace_completion_range(start..end, &text, cursor);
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
                let (range, items) = if let Some(catalog) =
                    catalog_candidates(&editor, &self.autocomplete_providers, *force)
                {
                    catalog
                } else {
                    let path = &line[path_token_start(line)..];
                    let slash = slash_name(line);
                    let builtin = *force
                        || slash
                        || path.starts_with(['@', '"', '.'])
                        || path.contains('/')
                        || (!line.is_empty() && path.is_empty());
                    let (range, mut items) = builtin
                        .then(|| builtin_candidates(args, &editor, &self.resources, !force))
                        .flatten()?;
                    if slash && !force {
                        pi_command_items(&mut items);
                    }
                    (range, items)
                };
                Some(AutocompleteReply::Suggestions {
                    prefix: line[range].to_owned(),
                    items,
                })
            }
            AutocompleteCall::ApplyCompletion {
                draft,
                prefix,
                item,
            } => self.combined_editor_edit(draft, prefix, item),
            _ => None,
        }
    }

    pub(super) fn receive_dynamic_autocomplete(
        &mut self,
        args: &Cli,
        worker: Option<&mut Worker>,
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
        let native = override_reply.is_none() || event["native_fallback"] == true;
        let reply = if native {
            pending.fallback
        } else {
            override_reply
        };
        match (pending.call, reply) {
            (
                AutocompleteCall::GetSuggestions { force, .. },
                Some(AutocompleteReply::Suggestions { prefix, items }),
            ) => {
                let native_range = if native {
                    literal_prefix_range(&draft, &prefix).filter(|range| {
                        self.editor
                            .completion_prefix()
                            .is_some_and(|(boundary, _)| range.start >= boundary)
                    })
                } else {
                    None
                };
                let command = if native {
                    pending.command
                } else {
                    prefix.starts_with('/') && slash_name(&draft.text[..draft.cursor])
                };
                let range = native_range.clone().unwrap_or(draft.cursor..draft.cursor);
                self.dynamic_autocomplete.menu = Some(Menu {
                    draft,
                    prefix: prefix.clone(),
                    application: if native {
                        DefaultApplication::Native(native_range)
                    } else {
                        DefaultApplication::Combined
                    },
                    command,
                });
                if force && items.len() == 1 {
                    self.apply_dynamic_completion(worker, &items[0]);
                } else {
                    let mut picker = Picker::extension_completion(
                        items,
                        range,
                        args.settings.autocomplete_max_visible(),
                    );
                    if !(native && command) {
                        picker.focus_completion(&prefix);
                    }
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
                self.editor
                    .replace_completion_range(start..end, &text, cursor);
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

    fn set_pending(view: &mut View, call: AutocompleteCall) -> Uuid {
        let id = Uuid::new_v4();
        view.dynamic_autocomplete.pending = Some(Pending {
            id,
            call,
            fallback: None,
            command: false,
            submit: None,
        });
        id
    }

    #[test]
    fn autocomplete_input_is_queued_until_apply_reply_and_replayed_in_order() {
        use clap::Parser;
        use crossterm::event::{KeyCode, KeyModifiers};

        let args = Cli::parse_from(["pi"]);
        let mut view = View::default();
        view.editor.replace("(#tail".into());
        view.editor.cursor = 2;
        let draft = view.autocomplete_draft();
        let id = set_pending(
            &mut view,
            AutocompleteCall::ApplyCompletion {
                draft,
                prefix: "#".into(),
                item: UiAutocompleteItem {
                    value: "#right".into(),
                    label: None,
                    description: None,
                },
            },
        );

        let x = Event::Key(KeyEvent::new(KeyCode::Char('X'), KeyModifiers::NONE));
        let paste = Event::Paste("Y".into());
        let resize = Event::Resize(100, 30);
        assert_eq!(
            view.dynamic_autocomplete.defer_input(resize.clone()),
            Some(resize)
        );
        assert!(view.dynamic_autocomplete.defer_input(x.clone()).is_none());
        assert!(
            view.dynamic_autocomplete
                .defer_input(paste.clone())
                .is_none()
        );
        assert_eq!(view.dynamic_autocomplete.input, [x.clone(), paste.clone()]);
        assert!(view.dynamic_autocomplete.next_input().is_none());
        assert_eq!(view.editor.text, "(#tail");

        let result = json!({"id":id,"reply":{
            "type":"edit","start":1,"end":2,"text":"<#right>","cursor":8,
        }});
        assert!(view.receive_dynamic_autocomplete(&args, None, &result));
        assert_eq!(view.editor.text, "(<#right>tail");
        assert_eq!(view.dynamic_autocomplete.next_input(), Some(x.clone()));
        assert_eq!(view.dynamic_autocomplete.next_input(), Some(paste));
        assert!(view.dynamic_autocomplete.next_input().is_none());
        // The same key arriving after the reply bypasses the pending queue.
        assert_eq!(view.dynamic_autocomplete.defer_input(x.clone()), Some(x));
        assert!(view.dynamic_autocomplete.next_input().is_none());
    }

    #[test]
    fn at_file_completion_precedes_slash_name_ranking() {
        use super::super::{complete_input, complete_natural_input};
        use crate::ui::keys::Keys;
        use crate::ui::theme::Theme;
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("report.md"), "").unwrap();
        std::fs::write(directory.path().join("annual notes.md"), "").unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        let mut view = View::default();

        for (before, token, completed) in [
            ("/model\t", "@rep", "@report.md"),
            ("/model\u{a0}", "@rep", "@report.md"),
            ("/model\u{202f}", "@rep", "@report.md"),
            ("/model\u{feff}", "@rep", "@report.md"),
            ("/model，", "@rep", "@report.md"),
            ("/model=", "@rep", "@report.md"),
            ("/model\t(", "@\"annual n", "@\"annual notes.md\""),
        ] {
            view.editor.replace(format!("{before}{token} RIGHT"));
            view.editor.cursor = before.len() + token.len();
            complete_natural_input(&args, &mut view);
            let picker = view.picker.take().expect("file suggestions");
            for name in ["dark", "light"] {
                let theme = Theme::load(name, &[], directory.path(), false, false).unwrap();
                let rows = picker.render(&theme, 80, 10, &Keys::default());
                assert!(
                    rows.iter().any(|row| {
                        row.background == Some(theme.color("selectedBg"))
                            && row.spans.iter().any(|span| {
                                span.text == completed && span.color == theme.color("accent")
                            })
                    }),
                    "{before:?}"
                );
            }

            complete_input(&args, &mut view);
            assert_eq!(view.editor.text, format!("{before}{completed} RIGHT"));
            assert_eq!(view.editor.cursor, before.len() + completed.len());
        }
    }

    #[test]
    fn delegated_at_file_completion_precedes_slash_name_ranking() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("report.md"), "").unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        let mut view = View::default();

        for separator in ['\t', '\u{a0}', '='] {
            view.editor.replace(format!("/model{separator}@rep"));
            assert!(!slash_name(&view.editor.text));
            assert!(view.has_autocomplete_trigger());

            let reply = view.delegated_fallback(
                &args,
                &AutocompleteCall::GetSuggestions {
                    draft: view.autocomplete_draft(),
                    force: false,
                },
            );
            let Some(AutocompleteReply::Suggestions { prefix, items }) = reply else {
                panic!("expected file suggestions after {separator:?}");
            };
            assert_eq!(prefix, "@rep");
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].value, "@report.md");
        }
    }

    #[test]
    fn slash_submission_normalizes_whitespace_only_for_command_inputs() {
        for (draft, expected) in [
            ("\u{feff}/model", Some(("/model", "/model"))),
            (
                " \u{feff}\u{a0}/model fixture/alternate\t",
                Some(("/model", "/model fixture/alternate")),
            ),
            (
                "/model\u{feff}fixture",
                Some(("/model", "/model\u{feff}fixture")),
            ),
            ("  \u{feff}ordinary message  ", None),
            (
                " \u{feff}/ops/status  ",
                Some(("/ops/status", "/ops/status")),
            ),
            (
                "/ops/status probe",
                Some(("/ops/status", "/ops/status probe")),
            ),
            (" \u{feff} \t", None),
        ] {
            assert_eq!(slash_submission(draft), expected, "{draft:?}");
        }
    }

    #[test]
    fn slash_completion_keeps_the_first_native_choice_when_an_extension_passes_through() {
        use super::super::Selection;
        use clap::Parser;
        use crossterm::event::{KeyCode, KeyModifiers};

        let args = Cli::parse_from(["pi"]);
        let mut view = View::default();
        view.editor.replace("/mo".into());
        let draft = view.autocomplete_draft();
        let id = set_pending(
            &mut view,
            AutocompleteCall::GetSuggestions {
                draft,
                force: false,
            },
        );
        let pending = view.dynamic_autocomplete.pending.as_mut().unwrap();
        pending.command = true;
        pending.fallback = Some(AutocompleteReply::Suggestions {
            prefix: "/mo".into(),
            items: ["/skill:mo", "/model"]
                .into_iter()
                .map(|value| UiAutocompleteItem {
                    value: value.into(),
                    label: None,
                    description: None,
                })
                .collect(),
        });
        assert!(view.receive_dynamic_autocomplete(
            &args,
            None,
            &json!({
                "id": id,
                "native_fallback": true,
            })
        ));
        let selection = view.picker.as_mut().unwrap().input(
            KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE),
            &crate::ui::keys::Keys::default(),
        );
        assert!(matches!(
            selection,
            crate::ui::picker::Input::Select(Selection::Completion { text, .. })
                if text == "/skill:mo"
        ));
    }

    #[test]
    fn autocomplete_edit_cancels_current_request_and_rejects_late_reply() {
        use clap::Parser;

        let args = Cli::parse_from(["pi"]);
        let mut view = View::default();
        view.editor.insert("#");
        let draft = view.autocomplete_draft();
        let suggestions = AutocompleteCall::GetSuggestions {
            draft,
            force: false,
        };
        let old_id = set_pending(&mut view, suggestions.clone());
        assert!(view.take_autocomplete_cancellation().is_none());
        assert!(view.dynamic_autocomplete.is_suggesting());

        // Editing closes the completion menu before dispatching the next query.
        view.close_completion_menu();
        view.editor.insert("f");
        let cancel = view.take_autocomplete_cancellation();
        assert_eq!(
            cancel,
            Some(json!({"type":"cancel_autocomplete","id":old_id}))
        );
        assert!(!view.dynamic_autocomplete.is_suggesting());
        assert!(view.take_autocomplete_cancellation().is_none());

        // Restore the old text before either result arrives. The draft check
        // alone cannot distinguish these requests.
        view.editor.replace("#".into());
        let new_id = set_pending(&mut view, suggestions);
        let reply = |id, label| {
            json!({"id":id,"reply":{
                "type":"suggestions","prefix":"#","items":[{"value":"#right","label":label}],
            }})
        };
        assert!(!view.receive_dynamic_autocomplete(&args, None, &reply(old_id, "Stale")));
        assert!(view.picker.is_none());
        assert!(view.dynamic_autocomplete.is_suggesting());
        assert!(view.receive_dynamic_autocomplete(&args, None, &reply(new_id, "Fresh")));
        assert!(
            view.picker
                .as_ref()
                .is_some_and(Picker::is_extension_completion)
        );
    }

    #[test]
    fn autocomplete_virtual_prefix_matches_upstream_combined_application() {
        // These results came from CombinedAutocompleteProvider.applyCompletion
        // at upstream Pi 4fcd17e92, with the same lines, cursor, item, and prefix.
        let samples = [
            (
                "plain",
                " RIGHT",
                "/hotk",
                "hotkeys",
                "hotkeys",
                "/hotkeys ",
                " RIGHT",
            ),
            (
                "say #m",
                " RIGHT",
                "/hotk",
                "/hotkeys",
                "/hotkeys",
                "s/hotkeys",
                " RIGHT",
            ),
            (
                "猫 café #m",
                " RIGHT",
                "/hotk",
                "/hotkeys",
                "/hotkeys",
                "猫 ca/hotkeys",
                " RIGHT",
            ),
            ("/hotk", "", "#alias", "/quit", "/quit", "/hot/quit", ""),
            ("@le", "", "@le", "@legacy", "@legacy", "@legacy ", ""),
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
    fn completion_clips_before_converting_a_protected_prefix_to_bytes() {
        let marker = "😀[paste #1 1010 chars]";
        let left = format!("{marker}#m");
        let draft = AutocompleteDraft {
            text: format!("{left} RIGHT"),
            cursor: left.len(),
        };
        let prefix = "x".repeat(left.encode_utf16().count() - 1);
        let item = UiAutocompleteItem {
            value: "hotkeys".into(),
            label: None,
            description: None,
        };
        let result = combined_edit_within(&draft, &prefix, &item, marker.len()..draft.text.len());
        assert_eq!(
            result,
            Some(AutocompleteReply::Edit {
                start: marker.len(),
                end: draft.cursor,
                text: "hotkeys".into(),
                cursor: marker.len() + "hotkeys".len(),
            })
        );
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
