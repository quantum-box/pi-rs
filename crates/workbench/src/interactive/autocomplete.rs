//! Correlate background autocomplete calls with the draft that requested them.
use std::ops::Range;

use crossterm::event::KeyEvent;
use pi_rs::{
    AutocompleteCall, AutocompleteCallback, AutocompleteDraft, AutocompleteReply,
    UiAutocompleteItem,
};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    Cli, Editor, Picker, View, Worker, builtin_candidates, catalog_candidates, insert_completion,
};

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
        let fallback = replacement.clone().map(|range| {
            let (range, cursor) = default_edit(&draft.text, range, &item.value);
            AutocompleteReply::Edit {
                start: range.start,
                end: range.end,
                text: item.value.clone(),
                cursor,
            }
        });
        if let Some(worker) = worker
            && self.dynamic_autocomplete.send(
                worker,
                AutocompleteCall::ApplyCompletion {
                    draft,
                    prefix,
                    item: item.clone(),
                },
                fallback,
                None,
                false,
            )
        {
            return true;
        }
        if let Some(range) = replacement {
            insert_completion(self, range, &item.value);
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
            } => {
                let range = literal_prefix_range(draft, prefix)?;
                let (range, cursor) = default_edit(&draft.text, range, &item.value);
                Some(AutocompleteReply::Edit {
                    start: range.start,
                    end: range.end,
                    text: item.value.clone(),
                    cursor,
                })
            }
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
                // ApplyCompletion, and use only a verified range in the editor fallback.
                let replacement = literal_prefix_range(&draft, &prefix)
                    .filter(|range| {
                        self.editor
                            .completion_prefix()
                            .is_some_and(|(boundary, _)| range.start >= boundary)
                    })
                    .or(pending.original_token);
                let command = if overridden {
                    replacement.as_ref().is_some_and(|range| {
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
