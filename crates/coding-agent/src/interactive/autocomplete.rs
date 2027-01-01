//! Correlate background autocomplete calls with the draft that requested them.
use std::borrow::Cow;
use std::collections::{BTreeSet, VecDeque};
use std::ops::Range;

use crossterm::event::{Event, KeyEvent};
use pi_rs::{
    AutocompleteCall, AutocompleteCallback, AutocompleteDraft, AutocompleteReply,
    UiAutocompleteItem,
};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    BUILTIN_SLASH_COMPLETIONS, Cli, Editor, Picker, Provider, TuiMode, View, Worker,
    builtin_candidates, catalog_candidates, model_picker_presentation,
};
use crate::backend::AutocompleteSuggestionFiles;
use crate::model_selection::{ScopedChoice, cached_catalogs, compare_rank};
use crate::ui::editor::{completion_quotes, completion_separator};
use crate::ui::keys::Keys;
use crate::ui::picker::Selection;
use crate::ui::session_search::fuzzy_score_units;

fn token_separator(ch: char) -> bool {
    pi_whitespace(ch) || "，．：；！？（）［］｛｝“”‘’…—、。".contains(ch)
}

fn path_separator(ch: char) -> bool {
    token_separator(ch) || matches!(ch, '\'' | '"')
}

fn after_last_separator(prefix: &str, separator: impl FnMut(char) -> bool) -> usize {
    prefix.rfind(separator).map_or(0, |index| {
        index + prefix[index..].chars().next().unwrap().len_utf8()
    })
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
    for index in completion_quotes(prefix) {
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
    strip_wrappers(prefix, after_last_separator(prefix, token_separator))
}

pub(super) fn path_token_start(prefix: &str) -> usize {
    if let Some(start) = unclosed_quote(prefix) {
        return start;
    }
    let start = after_last_separator(prefix, |ch| path_separator(ch) || ch == '=');
    strip_wrappers(prefix, start)
}

pub(super) fn at_file_start(prefix: &str) -> Option<usize> {
    if let Some(start) = unclosed_quote(prefix) {
        return prefix[start..].starts_with('@').then_some(start);
    }
    // An equals sign can introduce a new @ token or belong to a path whose
    // trigger already appeared. Neither case can cross a quote or whitespace.
    let start = after_last_separator(prefix, path_separator);
    prefix[start..]
        .rmatch_indices('=')
        .map(|(index, _)| start + index + 1)
        .chain(std::iter::once(start))
        .map(|start| strip_wrappers(prefix, start))
        .find(|&start| prefix[start..].starts_with('@'))
}

pub(super) fn slash_name(prefix: &str) -> bool {
    !prefix.contains('\n')
        && prefix
            .trim_start_matches(pi_whitespace)
            .strip_prefix('/')
            .is_some_and(|name| !name.contains([' ', '/']))
        // Pi lets an active file token take precedence over the slash name.
        && at_file_start(prefix).is_none()
}

pub(super) fn native_slash_name(editor: &Editor) -> bool {
    completion_prefix(editor).is_some_and(|(boundary, prefix)| boundary == 0 && slash_name(&prefix))
}

pub(super) fn model_argument_range(editor: &Editor, delegated: bool) -> Option<Range<usize>> {
    let (boundary, line) = completion_prefix(editor)?;
    if (boundary != 0 && !(delegated && editor.completion_starts_at_line(boundary)))
        || editor.removed_file_trigger().is_some()
        || at_file_start(&line).is_some()
    {
        return None;
    }
    let arguments = line
        .trim_start_matches(pi_whitespace)
        .strip_prefix("/model")?;
    if !arguments.starts_with(pi_whitespace) {
        return None;
    }
    let query = arguments.trim_start_matches(pi_whitespace);
    let end = boundary + line.len();
    Some(end - query.len()..end)
}

pub(super) struct ModelArgumentConfirmation {
    draft: AutocompleteDraft,
    selected: String,
}

pub(super) enum CompletionRefresh {
    Menu,
    ModelArgument,
}

enum ModelArgumentSource {
    Scoped(Vec<ScopedChoice>),
    Available(Vec<String>),
    Startup(Vec<(String, String)>),
}

pub(super) struct ModelArgumentCatalog {
    profiles_revision: String,
    keys_revision: String,
    provider: Provider,
    endpoint: String,
    proxy: Option<String>,
    source: ModelArgumentSource,
    rows: Vec<ModelArgumentRow>,
}

struct ModelArgumentRow {
    item: UiAutocompleteItem,
    search: Vec<u16>,
    rank: f64,
}

impl ModelArgumentCatalog {
    fn new(args: &Cli, available: &[String]) -> Self {
        let (source, references) = if args.has_model_scope() {
            let references = args
                .model_scope
                .iter()
                .filter(|choice| choice.in_openrouter_catalog(args))
                .map(ScopedChoice::qualified)
                .collect();
            (
                ModelArgumentSource::Scoped(args.model_scope.clone()),
                references,
            )
        } else if available.is_empty() {
            let references = cached_catalogs(args)
                .into_iter()
                .flat_map(|catalog| {
                    catalog
                        .models
                        .into_iter()
                        .map(move |id| format!("{}/{id}", catalog.provider.id()))
                })
                .collect();
            (
                ModelArgumentSource::Startup(args.discovered_models.clone()),
                references,
            )
        } else {
            (
                ModelArgumentSource::Available(available.to_vec()),
                available.to_vec(),
            )
        };
        let presentation = model_picker_presentation(args, &references);
        let rows = references
            .into_iter()
            .map(|reference| {
                let (provider, id) = reference.split_once('/').unwrap_or(("", &reference));
                let metadata = presentation.get(&reference);
                // Match Pi's argument search text, including the leading bare ID.
                let mut search = format!("{id} {provider} {provider}/{id} {provider} {id}");
                if let Some(metadata) = metadata {
                    for text in [&metadata.name, &metadata.label].into_iter().flatten() {
                        search.push(' ');
                        search.push_str(text);
                    }
                }
                let label = Some(id.to_owned());
                let description = metadata
                    .and_then(|metadata| metadata.label.as_deref())
                    .filter(|label| !label.is_empty())
                    .map_or_else(
                        || provider.to_owned(),
                        |label| format!("{provider} · {label}"),
                    );
                ModelArgumentRow {
                    item: UiAutocompleteItem {
                        value: reference,
                        label,
                        description: Some(description),
                    },
                    search: search.to_lowercase().encode_utf16().collect(),
                    rank: metadata.map_or(0.0, |metadata| metadata.rank),
                }
            })
            .collect();
        Self {
            profiles_revision: args.model_profiles.revision().into(),
            keys_revision: args.model_keys.revision().into(),
            provider: args.provider.clone(),
            endpoint: args.endpoint.clone(),
            proxy: args.settings.string("httpProxy").map(str::to_owned),
            source,
            rows,
        }
    }

    fn is_current(&self, args: &Cli, available: &[String]) -> bool {
        if self.profiles_revision != args.model_profiles.revision()
            || self.keys_revision != args.model_keys.revision()
            || self.provider != args.provider
            || self.endpoint != args.endpoint
            || self.proxy.as_deref() != args.settings.string("httpProxy")
        {
            return false;
        }
        match &self.source {
            ModelArgumentSource::Scoped(scope) => {
                args.has_model_scope() && scope == &args.model_scope
            }
            ModelArgumentSource::Available(models) => {
                !args.has_model_scope() && models.as_slice() == available
            }
            ModelArgumentSource::Startup(discovered) => {
                !args.has_model_scope()
                    && available.is_empty()
                    && discovered == &args.discovered_models
            }
        }
    }

    fn suggestions(&self, query: &str) -> Vec<UiAutocompleteItem> {
        let query = query.to_lowercase();
        let tokens: Vec<Vec<u16>> = query
            .split(|ch| ch == '/' || pi_whitespace(ch))
            .filter(|token| !token.is_empty())
            .map(|token| token.encode_utf16().collect())
            .collect();
        if tokens.is_empty() {
            return self.rows.iter().map(|row| row.item.clone()).collect();
        }
        let mut matches: Vec<_> = self
            .rows
            .iter()
            .filter_map(|row| {
                let score = tokens.iter().try_fold(0.0, |total, token| {
                    fuzzy_score_units(token, &row.search).map(|score| total + score)
                })?;
                Some((&row.item, score + row.rank * 5.0))
            })
            .collect();
        matches.sort_by(|(_, left), (_, right)| compare_rank(*left, *right));
        matches.into_iter().map(|(item, _)| item.clone()).collect()
    }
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

pub(super) fn completion_prefix(editor: &Editor) -> Option<(usize, Cow<'_, str>)> {
    let (boundary, prefix) = editor.completion_prefix()?;
    let prefix = if let Some(start) = editor.removed_file_trigger() {
        let mut prefix = prefix.to_owned();
        prefix.insert(start - boundary, '@');
        Cow::Owned(prefix)
    } else {
        Cow::Borrowed(prefix)
    };
    Some((boundary, prefix))
}

pub(super) fn natural_builtin(view: &View) -> bool {
    completion_prefix(&view.editor).is_some_and(|(boundary, prefix)| {
        view.editor.removed_file_trigger().is_some()
            || boundary == 0 && slash_name(&prefix)
            || at_file_start(&prefix).is_some()
    })
}

pub(super) fn unquote_file_query(path: &str) -> Cow<'_, str> {
    if cfg!(windows) || !path.contains('\\') {
        return Cow::Borrowed(path);
    }
    let mut result = String::with_capacity(path.len());
    let mut characters = path.chars().peekable();
    while let Some(ch) = characters.next() {
        if ch == '\\' && matches!(characters.peek().copied(), Some('\\' | '"')) {
            result.push(characters.next().expect("peeked escape"));
        } else {
            result.push(ch);
        }
    }
    Cow::Owned(result)
}

pub(super) fn at_file_value(path: &str, quoted: bool) -> String {
    let path = if path.starts_with('!') {
        Cow::Owned(format!("./{path}"))
    } else {
        Cow::Borrowed(path)
    };
    // A leading slash can dispatch a built-in or an extension command.
    if quoted
        || path.starts_with('/')
        || path.contains('"')
        || path.chars().any(completion_separator)
    {
        let mut value = String::from("@\"");
        for ch in path.chars() {
            if matches!(ch, '"' | '\\') {
                value.push('\\');
            }
            value.push(ch);
        }
        value.push('"');
        value
    } else {
        format!("@{path}")
    }
}

fn literal_prefix_range(draft: &AutocompleteDraft, prefix: &str) -> Option<Range<usize>> {
    let left = draft.text[..draft.cursor].rsplit('\n').next()?;
    left.strip_suffix(prefix)?;
    Some(draft.cursor - prefix.len()..draft.cursor)
}

fn native_edit(
    editor: &Editor,
    draft: &AutocompleteDraft,
    mut range: Range<usize>,
    value: &str,
    at_file: bool,
) -> AutocompleteReply {
    let prefix = &draft.text[range.clone()];
    let quoted = prefix.starts_with('"') || prefix.starts_with("@\"");
    let closes_quote = value.ends_with('"');
    let directory = value.strip_suffix('"').unwrap_or(value).ends_with('/');
    let caret_before_quote = closes_quote && directory && (quoted || at_file);
    if quoted && closes_quote && editor.visible_neighbors().1 == Some('"') {
        range.end += 1;
    }
    let mut cursor = range.start + value.len() - usize::from(caret_before_quote);
    let mut text = value.to_owned();
    if at_file && !directory {
        text.push(' ');
        cursor += 1;
    }
    AutocompleteReply::Edit {
        start: range.start,
        end: range.end,
        text,
        cursor,
    }
}

#[derive(Clone)]
enum FileCompletion {
    None,
    Suggestions(AutocompleteSuggestionFiles),
    Selected { start: usize, value: String },
}

impl FileCompletion {
    fn suggestion_files(&self) -> Option<AutocompleteSuggestionFiles> {
        match self {
            Self::Suggestions(files) => Some(*files),
            _ => None,
        }
    }
}

struct SuggestionFallback {
    reply: AutocompleteReply,
    slash: SlashCompletion,
    file_completion: FileCompletion,
}

fn native_file_rows(
    items: &[UiAutocompleteItem],
    mut native: Vec<UiAutocompleteItem>,
) -> Vec<bool> {
    let mut rows = vec![false; items.len()];
    // Match the full item before looking at decorations so a wrapper's new
    // row cannot take the trigger from an exact native row later in the menu.
    for (item, row) in items.iter().zip(&mut rows) {
        if let Some(index) = native.iter().position(|candidate| candidate == item) {
            native.swap_remove(index);
            *row = true;
        }
    }
    for (item, row) in items.iter().zip(&mut rows) {
        if !*row
            && items
                .iter()
                .filter(|other| other.value == item.value)
                .take(2)
                .count()
                == 1
        {
            let mut matches = native
                .iter()
                .filter(|candidate| candidate.value == item.value);
            *row = matches.next().is_some() && matches.next().is_none();
        }
    }
    rows
}

fn accepted_file_edit(
    editor: &Editor,
    draft: &AutocompleteDraft,
    token: usize,
    value: &str,
    range: &Range<usize>,
    text: &str,
    cursor: usize,
) -> Option<bool> {
    let prefix = draft.text.get(token..draft.cursor)?;
    if !prefix.starts_with('@') || !value.starts_with('@') || cursor <= token {
        return None;
    }
    let closing_quote = prefix.starts_with("@\"") && editor.visible_neighbors().1 == Some('"');
    let token_end = draft.cursor + usize::from(closing_quote);
    let before = draft.text.get(token..range.start)?;
    let after = draft.text.get(range.end..token_end)?;
    let concrete = format!("{before}{text}{after}");
    let suffix = concrete.strip_prefix(value)?;
    if !suffix.is_empty() && !suffix.starts_with(completion_separator) {
        return None;
    }
    Some(suffix.starts_with(' ') && cursor == token + value.len() + 1)
}

fn preserve_native_edit_range(
    draft: &str,
    reply: AutocompleteReply,
    mut native: AutocompleteReply,
) -> AutocompleteReply {
    let (
        AutocompleteReply::Edit {
            start,
            end,
            text,
            cursor,
        },
        AutocompleteReply::Edit {
            start: native_start,
            end: native_end,
            text: native_text,
            cursor: native_cursor,
        },
    ) = (&reply, &mut native)
    else {
        return reply;
    };
    // Compare the text between the two unchanged boundaries. The wrapper's
    // caret may differ, even if it produced exactly the native completion.
    let left = *start.min(native_start);
    let right = *end.max(native_end);
    if draft[left..*start]
        .bytes()
        .chain(text.bytes())
        .chain(draft[*end..right].bytes())
        .eq(draft[left..*native_start]
            .bytes()
            .chain(native_text.bytes())
            .chain(draft[*native_end..right].bytes()))
    {
        *native_cursor = *cursor;
        native
    } else {
        reply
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

enum SlashCompletion {
    None,
    Commands,
    Candidates(BTreeSet<String>),
}

impl SlashCompletion {
    fn is_command(&self, value: &str) -> bool {
        match self {
            Self::None => false,
            Self::Commands => true,
            Self::Candidates(commands) => commands.contains(value),
        }
    }

    /// Pi's provider supplies bare command names because apply inserts the slash.
    fn for_provider(&self, items: &mut [UiAutocompleteItem]) {
        for item in items {
            if !self.is_command(&item.value) {
                continue;
            }
            if let Some(name) = item.value.strip_prefix('/') {
                item.value = name.to_owned();
            }
            let label = item.label.as_deref().unwrap_or(&item.value);
            item.label = Some(label.strip_prefix('/').unwrap_or(label).to_owned());
        }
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
    // A provider-supplied absolute value already includes its leading slash.
    let slash = !item.value.starts_with('/')
        && prefix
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
    pub(super) extension_commands: BTreeSet<String>,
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
    slash: SlashCompletion,
    has_files: bool,
}

enum DefaultApplication {
    Native(Option<Range<usize>>),
    Combined,
}

#[derive(PartialEq, Eq)]
enum SuggestionKind {
    Command,
    Attachment,
    Path,
    Other,
}

struct Pending {
    id: Uuid,
    call: AutocompleteCall,
    fallback: Option<AutocompleteReply>,
    slash: SlashCompletion,
    file_completion: FileCompletion,
    refreshing_file_menu: bool,
    refreshing_model_menu: bool,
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

    pub(super) fn file_confirmation_pending(&self) -> bool {
        self.pending
            .as_ref()
            .is_some_and(|pending| pending.refreshing_file_menu)
    }

    pub(super) fn discard_buffered_input(&mut self) {
        self.input.clear();
    }

    pub(super) fn has_file_selection(&self) -> bool {
        self.file_confirmation_pending()
            || self.menu.as_ref().is_some_and(|menu| menu.has_files)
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
        slash: SlashCompletion,
        file_completion: FileCompletion,
        delegated_commands: Option<AutocompleteReply>,
    ) -> bool {
        self.invalidate();
        let id = Uuid::new_v4();
        let mut provider_fallback = fallback.clone().or(delegated_commands);
        if let Some(AutocompleteReply::Suggestions { items, .. }) = &mut provider_fallback {
            slash.for_provider(items);
        }

        if worker
            .send(json!({
                "type":"autocomplete", "id":id, "providers":self.providers,
                "call":call, "fallback":provider_fallback,
                "fallback_files":file_completion.suggestion_files(),
            }))
            .is_err()
        {
            return false;
        }
        self.pending = Some(Pending {
            id,
            call,
            fallback,
            slash,
            file_completion,
            refreshing_file_menu: false,
            refreshing_model_menu: false,
            submit: None,
        });
        true
    }
}

impl View {
    pub(super) fn refresh_model_argument_completion(
        &mut self,
        args: &Cli,
        worker: Option<&mut Worker>,
    ) -> bool {
        if !std::mem::take(&mut self.model_argument_catalog_changed)
            || self.dynamic_autocomplete.is_applying()
        {
            return false;
        }
        let Some(range) = model_argument_range(&self.editor, true) else {
            return false;
        };
        let draft = self.autocomplete_draft();
        let pending_force = self
            .dynamic_autocomplete
            .pending
            .as_ref()
            .and_then(|pending| match &pending.call {
                AutocompleteCall::GetSuggestions {
                    draft: requested,
                    force,
                } if requested == &draft
                    && pending.file_completion.suggestion_files().is_none() =>
                {
                    Some(*force)
                }
                _ => None,
            });
        let explicit = self.picker.is_none() && pending_force == Some(true);
        let refresh = if self.picker.is_some() {
            let Some(selected) = self.selected_model_argument(&range) else {
                return false;
            };
            self.model_argument_confirmation = Some(ModelArgumentConfirmation {
                draft: draft.clone(),
                selected,
            });
            CompletionRefresh::ModelArgument
        } else {
            if pending_force.is_none()
                && !self
                    .model_argument_confirmation
                    .as_ref()
                    .is_some_and(|previous| previous.draft == draft)
            {
                return false;
            }
            CompletionRefresh::Menu
        };

        self.picker = None;
        if self.request_dynamic_suggestions(args, worker, explicit, Some(refresh), false) {
            return true;
        }
        self.dynamic_autocomplete.invalidate();
        if model_argument_range(&self.editor, false).is_none() {
            return true;
        }
        let prefix = &draft.text[range.clone()];
        let items = self.model_argument_items(args, prefix);
        if explicit && items.len() == 1 {
            self.insert_native_completion(range, &items[0].value, false);
        } else if !items.is_empty() {
            let mut picker = Picker::native_completion(
                items,
                range,
                args.settings.autocomplete_max_visible(),
                false,
            );
            if !prefix.starts_with('/') {
                picker.focus_completion(prefix);
            }
            self.restore_model_argument_focus(&mut picker);
            self.picker = Some(picker);
        }
        true
    }

    fn selected_model_argument(&self, range: &Range<usize>) -> Option<String> {
        let picker = self.picker.as_ref()?;
        let Selection::Completion {
            text,
            range: selection_range,
            ..
        } = picker.selected()?
        else {
            return None;
        };
        let is_model_argument = if picker.is_extension_completion() {
            self.dynamic_autocomplete.menu.as_ref().is_some_and(|menu| {
                self.autocomplete_current(&menu.draft)
                    && literal_prefix_range(&menu.draft, &menu.prefix).is_some_and(|prefix| {
                        // Pi preserves extra separator whitespace in the provider's prefix.
                        prefix.end == range.end
                            && prefix.start <= range.start
                            && menu.draft.text[prefix.start..range.start]
                                .chars()
                                .all(pi_whitespace)
                            && menu.draft.text[..prefix.start].ends_with(pi_whitespace)
                    })
            })
        } else {
            &selection_range == range
        };
        is_model_argument.then_some(text)
    }

    pub(super) fn completion_refresh_for_edit(&self) -> Option<CompletionRefresh> {
        if self.model_argument_menu_owns_cancel()
            || (self.picker.as_ref().is_some_and(Picker::is_completion)
                && model_argument_range(&self.editor, true)
                    .and_then(|range| self.selected_model_argument(&range))
                    .is_some())
        {
            Some(CompletionRefresh::ModelArgument)
        } else if self.dynamic_autocomplete.is_suggesting()
            || self.picker.as_ref().is_some_and(Picker::is_completion)
        {
            Some(CompletionRefresh::Menu)
        } else {
            None
        }
    }

    fn restore_model_argument_focus(&mut self, picker: &mut Picker) {
        if let Some(previous) = self.model_argument_confirmation.take()
            && self.autocomplete_current(&previous.draft)
        {
            picker.focus_completion_value(&previous.selected);
        }
    }

    pub(super) fn model_argument_refresh_waiting(&self) -> bool {
        self.picker.is_none()
            && self.dynamic_autocomplete.is_suggesting()
            && self
                .model_argument_confirmation
                .as_ref()
                .is_some_and(|previous| self.autocomplete_current(&previous.draft))
    }

    pub(super) fn model_argument_menu_owns_cancel(&self) -> bool {
        self.picker.is_none()
            && self
                .dynamic_autocomplete
                .pending
                .as_ref()
                .is_some_and(|pending| {
                    pending.refreshing_model_menu && self.autocomplete_current(pending.call.draft())
                })
    }

    pub(super) fn cancel_model_argument_refresh(&mut self, keys: &Keys, key: KeyEvent) -> bool {
        if !keys.matches("tui.select.cancel", key) || !self.model_argument_menu_owns_cancel() {
            return false;
        }
        self.close_completion_menu();
        true
    }

    pub(super) fn confirm_stale_model_argument(&mut self) -> bool {
        if self.model_argument_refresh_waiting() {
            // Keep the request and selection until the replacement menu arrives.
            return true;
        }
        if self
            .model_argument_confirmation
            .take()
            .is_some_and(|previous| self.autocomplete_current(&previous.draft))
        {
            self.close_completion_menu();
            return true;
        }
        false
    }

    pub(super) fn model_argument_items(&self, args: &Cli, query: &str) -> Vec<UiAutocompleteItem> {
        let mut cache = self.model_argument_catalog.borrow_mut();
        if cache
            .as_ref()
            .is_some_and(|catalog| !catalog.is_current(args, &self.available_models))
        {
            *cache = None;
        }
        cache
            .get_or_insert_with(|| ModelArgumentCatalog::new(args, &self.available_models))
            .suggestions(query)
    }

    pub(super) fn autocomplete_draft(&self) -> AutocompleteDraft {
        let mut draft = AutocompleteDraft {
            text: self.editor.text.clone(),
            cursor: self.editor.cursor,
        };
        if let Some(start) = self.editor.removed_file_trigger() {
            draft.text.insert(start, '@');
            draft.cursor += 1;
        }
        draft
    }

    fn autocomplete_current(&self, draft: &AutocompleteDraft) -> bool {
        if self.editor.removed_file_trigger().is_some() {
            return &self.autocomplete_draft() == draft;
        }
        self.editor.text == draft.text && self.editor.cursor == draft.cursor
    }

    pub(super) fn can_submit_dynamic_completion(&self) -> bool {
        self.dynamic_autocomplete
            .menu
            .as_ref()
            .is_some_and(|menu| self.autocomplete_current(&menu.draft))
    }

    pub(super) fn insert_native_completion(
        &mut self,
        range: Range<usize>,
        value: &str,
        at_file: bool,
    ) {
        let file = if at_file {
            FileCompletion::Selected {
                start: range.start,
                value: value.to_owned(),
            }
        } else {
            FileCompletion::None
        };
        let draft = self.autocomplete_draft();
        if range.end == draft.cursor && draft.text.get(range.clone()).is_some() {
            let edit = native_edit(&self.editor, &draft, range, value, at_file);
            self.apply_completion_edit(&draft, edit, &file);
        }
    }

    fn apply_completion_edit(
        &mut self,
        draft: &AutocompleteDraft,
        reply: AutocompleteReply,
        file: &FileCompletion,
    ) {
        let AutocompleteReply::Edit {
            mut start,
            mut end,
            mut text,
            mut cursor,
        } = reply
        else {
            return;
        };
        let accepted = if let FileCompletion::Selected {
            start: token,
            value,
        } = file
            && let Some(trailing_space) = accepted_file_edit(
                &self.editor,
                draft,
                *token,
                value,
                &(start..end),
                &text,
                cursor,
            ) {
            // A wrapper can leave the trigger in the unchanged part of the
            // token, for example when it inserts just the missing file suffix.
            text.insert_str(0, &draft.text[*token..start]);
            start = *token;
            if text.is_empty() {
                // The selected marker is the first unchanged byte after the
                // replacement. Include it in the edit so it can be removed.
                end += 1;
                text.push('@');
            }
            Some((value.len(), trailing_space))
        } else {
            None
        };
        let mut range = start..end;
        if let Some(marker) = self.editor.removed_file_trigger() {
            // Map both the original replacement range and the resulting cursor
            // from the provider's projected draft back to the real one.
            let surviving_marker = if marker < start {
                Some(marker)
            } else if marker >= end {
                Some(start + text.len() + marker - end)
            } else {
                None
            };
            range.start -= usize::from(start > marker);
            range.end -= usize::from(end > marker);
            cursor -= usize::from(surviving_marker.is_some_and(|marker| cursor > marker));
        }
        self.editor.forget_file_completion_trigger();
        let accepted = accepted.map(|(value_len, trailing_space)| {
            text.remove(0);
            cursor -= 1;
            let inserted_end = cursor.min(range.start + value_len - 1);
            (range.start, inserted_end, trailing_space)
        });
        self.model_argument_confirmation = None;
        self.editor.replace_completion_range(range, &text, cursor);
        if let Some((start, inserted_end, trailing_space)) = accepted {
            self.editor
                .remember_file_completion_trigger(start, inserted_end, trailing_space);
        }
    }

    pub(super) fn check_dynamic_autocomplete(&mut self, worker: Option<&mut Worker>) {
        self.editor.retain_file_completion_trigger();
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
        let Some((boundary, prefix)) = completion_prefix(&self.editor) else {
            return false;
        };
        if boundary == 0
            && (slash_name(&prefix) || model_argument_range(&self.editor, false).is_some())
        {
            return true;
        }
        if self.editor.removed_file_trigger().is_some() || at_file_start(&prefix).is_some() {
            return true;
        }
        let Some(trigger) = prefix[symbol_token_start(&prefix)..].chars().next() else {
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
        refresh: Option<CompletionRefresh>,
        refreshing_file_menu: bool,
    ) -> bool {
        let Some(worker) = worker else { return false };
        if self.dynamic_autocomplete.providers.is_empty() || self.editor.text.len() > 128 * 1024 {
            return false;
        }
        let slash = native_slash_name(&self.editor);
        if !explicit && refresh.is_none() && !self.has_autocomplete_trigger() {
            return false;
        }
        let force = explicit && !slash;
        let draft = self.autocomplete_draft();
        if !draft.valid() {
            return false;
        }
        let (fallback, slash, file_completion) = self
            .suggestion_fallback(args, &self.editor, &draft.text, force, false)
            .map_or(
                (None, SlashCompletion::None, FileCompletion::None),
                |fallback| {
                    (
                        Some(fallback.reply),
                        fallback.slash,
                        fallback.file_completion,
                    )
                },
            );
        // Carry an open model menu across replacement requests, including a
        // catalog update that restarts an in-flight edit.
        let refreshing_model_menu = (matches!(&refresh, Some(CompletionRefresh::ModelArgument))
            || self.model_argument_menu_owns_cancel())
            && model_argument_range(&self.editor, true).is_some();
        let call = AutocompleteCall::GetSuggestions { draft, force };
        // A wrapper can delegate to current-line commands even when the editor
        // has no native slash menu for this line.
        let delegated_commands = if fallback.is_none()
            && !force
            && completion_prefix(&self.editor).is_some_and(|(boundary, line)| {
                boundary > 0 && self.editor.completion_starts_at_line(boundary) && slash_name(&line)
            })
        {
            self.delegated_fallback(args, &call).map(|(reply, _)| reply)
        } else {
            None
        };
        let sent = self.dynamic_autocomplete.send(
            worker,
            call,
            fallback,
            slash,
            file_completion,
            delegated_commands,
        );
        if let Some(pending) = &mut self.dynamic_autocomplete.pending {
            pending.refreshing_file_menu = (refresh.is_some() || explicit) && refreshing_file_menu;
            pending.refreshing_model_menu = refreshing_model_menu;
        }
        sent
    }

    fn known_slash_command(&self, args: &Cli, value: &str) -> bool {
        let Some((command, invocation)) = slash_submission(value) else {
            return false;
        };
        let name = &command[1..];
        if self.dynamic_autocomplete.extension_commands.contains(name)
            || self.resources.prompts.contains_key(name)
            || name
                .strip_prefix("skill:")
                .is_some_and(|skill| self.resources.skills.contains_key(skill))
        {
            return true;
        }
        if invocation != command {
            // Catalog rows can contain spaces in either arguments or file names.
            return matches!(
                name,
                "bug"
                    | "checkout"
                    | "compact"
                    | "context-delete"
                    | "context-edit"
                    | "export"
                    | "extension"
                    | "fork"
                    | "import"
                    | "label"
                    | "login"
                    | "logout"
                    | "model"
                    | "name"
                    | "notes"
                    | "plan"
                    | "resume"
                    | "review"
                    | "theme"
                    | "thinking"
                    | "todo"
            );
        }
        BUILTIN_SLASH_COMPLETIONS
            .iter()
            .any(|(builtin, _)| *builtin == command)
            // These terminal commands are accepted without a built-in completion row.
            || matches!(
                name,
                "exit"
                    | "context-edit"
                    | "context-delete"
                    | "label"
                    | "mcp"
                    | "settings-json"
                    | "prompts"
                    | "skills"
            )
            || name == "radius" && args.tui_mode != Some(TuiMode::Regular)
    }

    fn suggestion_fallback(
        &self,
        args: &Cli,
        editor: &Editor,
        draft_text: &str,
        force: bool,
        delegated: bool,
    ) -> Option<SuggestionFallback> {
        let (boundary, line) = completion_prefix(editor)?;
        // The editor's slash menu is for line one. An extension calling the
        // combined provider can explicitly request commands on its current line.
        let slash = !force
            && (boundary == 0 || delegated && editor.completion_starts_at_line(boundary))
            && slash_name(&line);
        if let Some((range, items)) =
            catalog_candidates(editor, &self.autocomplete_providers, force || slash)
        {
            let prefix = draft_text[range].to_owned();
            return Some(SuggestionFallback {
                slash: if slash && prefix.starts_with('/') {
                    // A slash catalog can mix command names with literal paths.
                    SlashCompletion::Candidates(
                        items
                            .iter()
                            .filter(|item| self.known_slash_command(args, &item.value))
                            .map(|item| item.value.clone())
                            .collect(),
                    )
                } else {
                    SlashCompletion::None
                },
                reply: AutocompleteReply::Suggestions { prefix, items },
                file_completion: FileCompletion::None,
            });
        }
        if let Some(range) = model_argument_range(editor, delegated) {
            let prefix = draft_text[range].to_owned();
            let items = self.model_argument_items(args, &prefix);
            return (!items.is_empty()).then_some(SuggestionFallback {
                reply: AutocompleteReply::Suggestions { prefix, items },
                slash: SlashCompletion::None,
                file_completion: FileCompletion::None,
            });
        }
        let at_file = editor.removed_file_trigger().is_some() || at_file_start(&line).is_some();
        let path = &line[path_token_start(&line)..];
        let implicit_path = delegated
            && (path.starts_with(['"', '.'])
                || path.contains('/')
                || (path.is_empty() && line.ends_with(token_separator)));
        if !force && !slash && !at_file && !implicit_path {
            return None;
        }
        let (range, items) = builtin_candidates(args, editor, &self.resources, slash)?;
        let prefix = draft_text[range].to_owned();
        let file_completion = if prefix.starts_with('@') {
            FileCompletion::Suggestions(AutocompleteSuggestionFiles::Attachment)
        } else if slash {
            FileCompletion::None
        } else {
            FileCompletion::Suggestions(AutocompleteSuggestionFiles::Path)
        };
        Some(SuggestionFallback {
            reply: AutocompleteReply::Suggestions { prefix, items },
            slash: if slash {
                SlashCompletion::Commands
            } else {
                SlashCompletion::None
            },
            file_completion,
        })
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
        at_file: bool,
    ) -> bool {
        let Some(Menu {
            draft,
            prefix,
            application,
            slash,
            ..
        }) = self.dynamic_autocomplete.menu.take()
        else {
            return false;
        };
        if !self.autocomplete_current(&draft) {
            return true;
        }
        let mut provider_item = item.clone();
        if matches!(application, DefaultApplication::Native(_)) {
            slash.for_provider(std::slice::from_mut(&mut provider_item));
        }
        let (fallback, file_completion) = match literal_prefix_range(&draft, &prefix) {
            Some(range) if at_file => {
                let file = FileCompletion::Selected {
                    start: range.start,
                    value: item.value.clone(),
                };
                // Native file layout depends on the path. A wrapper may
                // decorate the label without changing the directory caret.
                (
                    Some(native_edit(&self.editor, &draft, range, &item.value, true)),
                    file,
                )
            }
            _ => {
                let fallback = match application {
                    DefaultApplication::Native(range) => range
                        .map(|range| native_edit(&self.editor, &draft, range, &item.value, false)),
                    DefaultApplication::Combined => {
                        self.combined_editor_edit(&draft, &prefix, item)
                    }
                };
                (fallback, FileCompletion::None)
            }
        };
        if let Some(worker) = worker
            && self.dynamic_autocomplete.send(
                worker,
                AutocompleteCall::ApplyCompletion {
                    draft: draft.clone(),
                    prefix,
                    item: provider_item,
                },
                fallback.clone(),
                SlashCompletion::None,
                file_completion.clone(),
                None,
            )
        {
            return true;
        }
        if let Some(reply) = fallback {
            self.apply_completion_edit(&draft, reply, &file_completion);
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
        let fallback = self
            .dynamic_autocomplete
            .pending
            .as_ref()
            .filter(|pending| pending.id == id && self.autocomplete_current(pending.call.draft()))
            .and_then(|_| self.delegated_fallback(args, &call));
        let files = fallback.as_ref().and_then(|(_, files)| *files);
        worker.send(json!({
            "type":"autocomplete_fallback","id":id,"query":query,
            "reply":fallback.map(|(reply, _)| reply),"files":files,
        }))
    }

    fn delegated_fallback(
        &self,
        args: &Cli,
        call: &AutocompleteCall,
    ) -> Option<(AutocompleteReply, Option<AutocompleteSuggestionFiles>)> {
        if !call.valid_input() {
            return None;
        }
        match call {
            AutocompleteCall::GetSuggestions { draft, force } => {
                // The current draft keeps its paste boundaries and any restored @.
                // For a rewritten draft the lower provider sees the supplied line.
                let mut delegated_editor = Editor::default();
                let (editor, text) = if self.autocomplete_current(draft) {
                    (&self.editor, draft.text.as_str())
                } else if draft.text == self.autocomplete_draft().text {
                    delegated_editor = self.editor.completion_editor(&draft.text, draft.cursor)?;
                    (&delegated_editor, draft.text.as_str())
                } else {
                    let before = &draft.text[..draft.cursor];
                    let line = before.rsplit_once('\n').map_or(before, |(_, line)| line);
                    delegated_editor.replace(line.to_owned());
                    (&delegated_editor, line)
                };
                let mut fallback = self.suggestion_fallback(args, editor, text, *force, true)?;
                if let AutocompleteReply::Suggestions { items, .. } = &mut fallback.reply {
                    fallback.slash.for_provider(items);
                }
                Some((
                    fallback.reply,
                    fallback.file_completion.suggestion_files(),
                ))
            }
            AutocompleteCall::ApplyCompletion {
                draft,
                prefix,
                item,
            } => {
                // A wrapper can forward presentation changes with the same native selection.
                // Keep the edit that knows the directory shape regardless of the item's label.
                if let Some(Pending {
                    call:
                        AutocompleteCall::ApplyCompletion {
                            draft: original_draft,
                            prefix: original_prefix,
                            ..
                        },
                    file_completion: FileCompletion::Selected { value, .. },
                    fallback: Some(edit),
                    ..
                }) = &self.dynamic_autocomplete.pending
                    && draft == original_draft
                    && prefix == original_prefix
                    && &item.value == value
                {
                    return Some((edit.clone(), None));
                }
                self.combined_editor_edit(draft, prefix, item)
                    .map(|reply| (reply, None))
            }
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
        // A same-input delegation can use the combined provider even when
        // there is no native editor fallback to restore.
        let native = override_reply.is_none()
            || (event["native_fallback"] == true && pending.fallback.is_some());
        let fallback_files = pending.file_completion.suggestion_files();
        let file_source = if native {
            (fallback_files == Some(AutocompleteSuggestionFiles::Attachment))
                .then(|| pending.fallback.clone())
                .flatten()
        } else {
            serde_json::from_value(event["native_file_suggestions"].clone()).ok()
        };
        let native_files = match file_source {
            Some(AutocompleteReply::Suggestions { prefix, items }) => Some((prefix, items)),
            _ => None,
        };
        // Projection can move a separating space outside the file token.
        // Only a tracked native file can recover its equivalent token edit.
        let reply = if native {
            pending.fallback
        } else if let FileCompletion::Selected { .. } = pending.file_completion
            && let Some(fallback) = pending.fallback
        {
            override_reply.map(|reply| preserve_native_edit_range(&draft.text, reply, fallback))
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
                let slash = if native {
                    pending.slash
                } else {
                    SlashCompletion::None
                };
                let slash_context =
                    !force && prefix.starts_with('/') && slash_name(&draft.text[..draft.cursor]);
                let path_rows: BTreeSet<usize> =
                    serde_json::from_value(event["path_rows"].clone()).unwrap_or_default();
                let range = native_range.clone().unwrap_or(draft.cursor..draft.cursor);
                let attachment_rows = native_files
                    .filter(|(native_prefix, _)| *native_prefix == prefix)
                    .map_or_else(
                        || vec![false; items.len()],
                        |(_, native)| native_file_rows(&items, native),
                    );
                let rows: Vec<_> = items
                    .iter()
                    .zip(attachment_rows)
                    .enumerate()
                    .map(|(index, (item, attachment))| {
                        if attachment {
                            return SuggestionKind::Attachment;
                        }
                        let path = path_rows.contains(&index)
                            || native && fallback_files == Some(AutocompleteSuggestionFiles::Path);
                        let starts_with_slash = item.value.starts_with('/');
                        // A bare name in the slash menu explicitly selects a command.
                        let command = if native {
                            slash.is_command(&item.value)
                        } else {
                            slash_context
                                && (!starts_with_slash
                                    || !path && self.known_slash_command(args, &item.value))
                        };
                        let literal_slash = starts_with_slash
                            && (slash_context || native && prefix.starts_with('/'));
                        if command {
                            SuggestionKind::Command
                        } else if path || literal_slash {
                            SuggestionKind::Path
                        } else {
                            SuggestionKind::Other
                        }
                    })
                    .collect();
                let focus_completion = !native || matches!(slash, SlashCompletion::None);
                self.dynamic_autocomplete.menu = Some(Menu {
                    draft,
                    prefix: prefix.clone(),
                    application: if native {
                        DefaultApplication::Native(native_range)
                    } else {
                        DefaultApplication::Combined
                    },
                    slash,
                    has_files: rows
                        .iter()
                        .any(|row| matches!(row, SuggestionKind::Attachment | SuggestionKind::Path)),
                });
                if force && items.len() == 1 {
                    self.apply_dynamic_completion(
                        worker,
                        &items[0],
                        rows[0] == SuggestionKind::Attachment,
                    );
                } else {
                    let attachment_rows: Vec<_> = rows
                        .iter()
                        .map(|row| *row == SuggestionKind::Attachment)
                        .collect();
                    let command_rows: Vec<_> = rows
                        .iter()
                        .map(|row| *row == SuggestionKind::Command)
                        .collect();
                    let mut picker = Picker::extension_completion_with_rows(
                        items,
                        range,
                        args.settings.autocomplete_max_visible(),
                        &attachment_rows,
                        &command_rows,
                    );
                    if focus_completion {
                        picker.focus_completion(&prefix);
                    }
                    self.restore_model_argument_focus(&mut picker);
                    self.picker = Some(picker);
                }
            }
            (
                AutocompleteCall::ApplyCompletion { .. },
                Some(reply @ AutocompleteReply::Edit { .. }),
            ) => {
                self.apply_completion_edit(&draft, reply, &pending.file_completion);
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
    use crate::ui::picker::Input;
    use crossterm::event::{KeyCode, KeyModifiers};

    #[test]
    fn model_argument_completion_includes_startup_discovery_before_opening_a_picker() {
        use clap::Parser;

        let mut args = Cli::parse_from(["pi", "--offline"]);
        args.provider = crate::Provider::Ollama;
        args.endpoint = args.model_profiles.endpoint(&args.provider).to_owned();
        args.discovered_models = vec![("ollama".into(), "startup-only-fixture".into())];
        let mut view = View::default();
        view.editor.replace("/model ollama/startup-only".into());
        let call = AutocompleteCall::GetSuggestions {
            draft: view.autocomplete_draft(),
            force: true,
        };
        let (reply, files) = view.delegated_fallback(&args, &call).unwrap();
        assert!(files.is_none());
        let AutocompleteReply::Suggestions { items, .. } = reply else {
            panic!("expected a discovered model suggestion");
        };
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].value, "ollama/startup-only-fixture");
        super::super::complete_input(&args, &mut view);
        assert_eq!(view.editor.text, "/model ollama/startup-only-fixture");
        assert!(view.model_list.is_none());
    }

    #[test]
    fn model_argument_completion_rebuilds_after_discovery_and_keeps_ranked_literal_ids() {
        use clap::Parser;

        let mut args = Cli::parse_from(["pi", "--offline"]);
        let mut view = View {
            available_models: vec![
                "ollama/vendor/alpha:high".into(),
                "ollama/alpha:high".into(),
            ],
            ..Default::default()
        };
        view.editor.replace("/model alpha:high".into());
        super::super::complete_natural_input(&args, &mut view);
        assert!(view.picker.as_ref().is_some_and(Picker::is_completion));
        let items = view.model_argument_items(&args, "alpha:high");
        assert_eq!(items[0].value, "ollama/alpha:high");
        assert_eq!(items[1].value, "ollama/vendor/alpha:high");

        view.update_available_models(
            &mut args,
            vec![
                "ollama/vendor/bravo:high".into(),
                "ollama/bravo:high".into(),
            ],
        );
        assert!(view.refresh_model_argument_completion(&args, None));
        assert!(view.picker.is_none());
        assert!(view.model_argument_items(&args, "alpha:high").is_empty());
        view.editor.replace("/model vendor/bravo:high".into());
        super::super::complete_input(&args, &mut view);
        assert_eq!(view.editor.text, "/model ollama/vendor/bravo:high");
        assert!(view.model_list.is_none());
    }

    #[test]
    fn model_argument_refresh_keeps_an_extension_popup_for_another_token() {
        use clap::Parser;

        let mut args = Cli::parse_from(["pi", "--offline"]);
        let mut view = View::default();
        view.editor.replace("/model first #x".into());
        let draft = view.autocomplete_draft();
        let range = draft.cursor - 2..draft.cursor;
        view.picker = Some(Picker::extension_completion(
            vec![UiAutocompleteItem {
                value: "#extension".into(),
                label: None,
                description: None,
            }],
            range,
            5,
        ));
        view.dynamic_autocomplete.menu = Some(Menu {
            draft,
            prefix: "#x".into(),
            application: DefaultApplication::Combined,
            slash: SlashCompletion::None,
            has_files: false,
        });

        view.update_available_models(&mut args, vec!["ollama/second".into()]);
        assert!(!view.refresh_model_argument_completion(&args, None));
        assert!(view.dynamic_autocomplete.menu.is_some());
        assert!(matches!(
            view.completion_refresh_for_edit(),
            Some(CompletionRefresh::Menu)
        ));
        assert!(matches!(
            view.picker.as_ref().and_then(Picker::selected),
            Some(Selection::Completion { text, .. }) if text == "#extension"
        ));
    }

    #[test]
    fn model_argument_tab_and_extension_fallback_use_the_refreshed_scope() {
        use clap::Parser;

        let mut args = Cli::parse_from(["pi", "--offline"]);
        let old = "openai/gpt-5.6-sol";
        let new = "openai/gpt-6.2-sol";
        let outside = "openai/gpt-5.5";
        let profiles = args.model_profiles.clone();
        args.model_profiles = profiles
            .with_openrouter_catalog(Some(&json!({(old): {}})))
            .unwrap();
        let provider = profiles.provider("openrouter").unwrap();
        let catalog =
            crate::model_selection::Catalog::static_models(&args, provider, vec![old.into()]);
        args.resolve_model_scope(vec!["openrouter/openai/*-sol".into()], &[catalog]);
        let mut view = View {
            available_models: vec![format!("openrouter/{old}")],
            ..Default::default()
        };
        view.editor.replace("/model sol".into());
        super::super::complete_input(&args, &mut view);
        assert_eq!(view.editor.text, format!("/model openrouter/{old}"));
        view.editor.replace("/model sol".into());
        super::super::complete_natural_input(&args, &mut view);
        assert!(view.picker.as_ref().is_some_and(Picker::is_completion));

        args.model_profiles = profiles
            .with_openrouter_catalog(Some(&json!({(new): {}, (outside): {}})))
            .unwrap();
        view.adopt_openrouter_catalog(&mut args);
        assert!(view.refresh_model_argument_completion(&args, None));
        assert!(matches!(
            view.picker.take().and_then(|picker| picker.selected()),
            Some(Selection::Completion { text, .. }) if text == format!("openrouter/{new}")
        ));
        view.editor.replace("/model openai/".into());
        let call = AutocompleteCall::GetSuggestions {
            draft: view.autocomplete_draft(),
            force: true,
        };
        let (reply, files) = view.delegated_fallback(&args, &call).unwrap();
        assert!(files.is_none());
        let AutocompleteReply::Suggestions { prefix, items } = reply else {
            panic!("expected native model suggestions");
        };
        assert_eq!(prefix, "openai/");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].value, format!("openrouter/{new}"));
        assert_eq!(items[0].label.as_deref(), Some(new));
        super::super::complete_input(&args, &mut view);
        assert_eq!(view.editor.text, format!("/model openrouter/{new}"));

        args.model_profiles = profiles
            .with_openrouter_catalog(Some(&json!({(outside): {}})))
            .unwrap();
        view.adopt_openrouter_catalog(&mut args);
        view.editor.replace("/model ".into());
        let call = AutocompleteCall::GetSuggestions {
            draft: view.autocomplete_draft(),
            force: true,
        };
        assert!(view.delegated_fallback(&args, &call).is_none());
        super::super::complete_input(&args, &mut view);
        assert_eq!(view.editor.text, "/model ");
        assert!(view.picker.is_none());
    }

    fn set_pending(view: &mut View, call: AutocompleteCall) -> Uuid {
        let id = Uuid::new_v4();
        view.dynamic_autocomplete.pending = Some(Pending {
            id,
            call,
            fallback: None,
            slash: SlashCompletion::None,
            file_completion: FileCompletion::None,
            refreshing_file_menu: false,
            refreshing_model_menu: false,
            submit: None,
        });
        id
    }

    #[test]
    fn model_argument_enter_while_extension_refreshes_preserves_focus() {
        use clap::Parser;

        let args = Cli::parse_from(["pi", "--offline"]);
        let mut view = View::default();
        view.editor.replace("/model refresh98".into());
        let draft = view.autocomplete_draft();
        view.model_argument_confirmation = Some(ModelArgumentConfirmation {
            draft: draft.clone(),
            selected: "fixture/vendor/pinned:high".into(),
        });
        let id = set_pending(
            &mut view,
            AutocompleteCall::GetSuggestions {
                draft: draft.clone(),
                force: false,
            },
        );

        // Both Enter presses reach the guard before the extension replies.
        assert!(view.confirm_stale_model_argument());
        assert!(view.confirm_stale_model_argument());
        assert!(view.autocomplete_current(&draft));
        assert!(view.take_autocomplete_cancellation().is_none());

        assert!(view.receive_dynamic_autocomplete(
            &args,
            None,
            &json!({"id":id,"reply":{
                "type":"suggestions","prefix":"refresh98","items":[
                    {"value":"openrouter/vendor/refresh98","label":"New result"},
                    {"value":"fixture/vendor/first","label":"Shared label"},
                    {"value":"fixture/vendor/pinned:high","label":"Shared label"}
                ]
            }}),
        ));
        assert!(view.autocomplete_current(&draft));
        let selection = view.picker.as_mut().unwrap().input(
            KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
            &Keys::default(),
        );
        assert!(matches!(
            selection,
            Input::Select(Selection::Completion { text, .. })
                if text == "fixture/vendor/pinned:high"
        ));
    }

    #[test]
    fn model_argument_cancel_while_extension_refreshes_discards_late_suggestions() {
        use clap::Parser;

        let mut args = Cli::parse_from(["pi", "--offline"]);
        let keys = Keys::default();
        let escape = KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE);
        let ctrl_c = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
        assert_eq!(keys.action(ctrl_c, false), Some("app.clear"));
        for key in [escape, ctrl_c] {
            let mut view = View::default();
            view.editor.replace("/model refresh98".into());
            let draft = view.autocomplete_draft();
            let id = set_pending(
                &mut view,
                AutocompleteCall::GetSuggestions {
                    draft: draft.clone(),
                    force: false,
                },
            );

            // A first lookup has not displayed a menu and leaves both keys to the draft.
            assert!(view.draft_receives_interrupt(&args, &keys, escape));
            assert!(!view.cancel_model_argument_refresh(&keys, key));
            view.dynamic_autocomplete
                .pending
                .as_mut()
                .unwrap()
                .refreshing_model_menu = true;

            // The edited menu still owns cancellation after its selection was discarded.
            assert!(!view.model_argument_refresh_waiting());
            assert!(!view.draft_receives_interrupt(&args, &keys, escape));
            assert!(view.cancel_model_argument_refresh(&keys, key));
            assert!(view.autocomplete_current(&draft));
            assert!(view.draft_receives_interrupt(&args, &keys, escape));
            assert!(!view.cancel_model_argument_refresh(&keys, key));
            assert_eq!(
                view.take_autocomplete_cancellation(),
                Some(json!({"type":"cancel_autocomplete", "id":id})),
            );
            assert!(!view.receive_dynamic_autocomplete(
                &args,
                None,
                &json!({"id":id,"reply":{
                    "type":"suggestions","prefix":"refresh98",
                    "items":[{"value":"ollama/refresh98"}]
                }}),
            ));

            view.update_available_models(&mut args, vec!["ollama/refresh98".into()]);
            assert!(!view.refresh_model_argument_completion(&args, None));
            assert!(view.picker.is_none());
            assert!(view.autocomplete_current(&draft));
            assert!(!view.confirm_stale_model_argument());
        }
    }

    fn take_file_selection(view: &mut View) -> bool {
        let Input::Select(Selection::Completion { at_file, .. }) =
            view.picker.take().unwrap().input(
                KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
                &Keys::default(),
            )
        else {
            panic!("expected a completion row");
        };
        at_file
    }

    fn collapsed_paste_completion_fixture() -> (tempfile::TempDir, Cli) {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        std::fs::create_dir(directory.path().join("src")).unwrap();
        std::fs::write(directory.path().join("report.txt"), "").unwrap();
        std::fs::write(directory.path().join("src/report.txt"), "").unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        (directory, args)
    }

    fn type_after_collapsed_paste(args: &Cli, paste: &str) -> View {
        let mut view = View::default();
        view.editor.replace("@sr".into());
        super::super::complete_input(args, &mut view);
        assert_eq!(view.editor.text, "src/");
        assert_eq!(view.autocomplete_draft().text, "@src/");
        view.paste_editor_text(paste);
        view.editor.type_character('r');
        view
    }

    #[test]
    fn collapsed_paste_ends_at_file_completion_in_native_picker() {
        use super::super::{complete_input, complete_natural_input};

        let (_directory, args) = collapsed_paste_completion_fixture();
        let paste = "é".repeat(1001);
        let mut view = type_after_collapsed_paste(&args, &paste);
        complete_natural_input(&args, &mut view);
        assert!(view.picker.is_none());
        assert_eq!(view.autocomplete_draft().text, format!("src/{paste}r"));

        complete_input(&args, &mut view);
        assert_eq!(view.editor.text, format!("src/{paste}report.txt"));
        assert_eq!(
            view.editor.visible_rows(80, 6).0,
            ["src/[paste #1 1001 chars]report.txt"]
        );
    }

    #[test]
    fn collapsed_paste_ends_at_file_completion_in_dynamic_fallback() {
        let (_directory, args) = collapsed_paste_completion_fixture();
        let paste = "é".repeat(1001);
        let mut view = type_after_collapsed_paste(&args, &paste);
        let draft = view.autocomplete_draft();
        // A refresh also prepares the native fallback without forcing Tab.
        let natural = view.suggestion_fallback(&args, &view.editor, &draft.text, false, false);
        assert!(natural.is_none());
        assert!(!view.has_autocomplete_trigger());

        let fallback = view
            .suggestion_fallback(&args, &view.editor, &draft.text, true, false)
            .unwrap();
        let AutocompleteReply::Suggestions { prefix, items } = &fallback.reply else {
            panic!("expected a file suggestion after the paste");
        };
        assert_eq!(prefix, "r");
        assert_eq!(items[0].value, "report.txt");
        let call = AutocompleteCall::GetSuggestions { draft, force: true };
        assert_eq!(
            view.delegated_fallback(&args, &call),
            Some((
                fallback.reply.clone(),
                Some(AutocompleteSuggestionFiles::Path),
            ))
        );
        let id = set_pending(&mut view, call);
        let pending = view.dynamic_autocomplete.pending.as_mut().unwrap();
        pending.fallback = Some(fallback.reply);
        pending.slash = fallback.slash;
        pending.file_completion = fallback.file_completion;
        assert!(view.receive_dynamic_autocomplete(
            &args,
            None,
            &json!({"id":id, "native_fallback":true}),
        ));
        assert_eq!(view.editor.text, format!("src/{paste}report.txt"));
        assert_eq!(
            view.editor.visible_rows(80, 6).0,
            ["src/[paste #1 1001 chars]report.txt"]
        );
    }

    #[test]
    fn collapsed_paste_hides_quotes_from_native_and_dynamic_file_edits() {
        use super::super::complete_input;

        let (_directory, args) = collapsed_paste_completion_fixture();
        let paste = format!("\"{}", "é".repeat(1000));
        for dynamic in [false, true] {
            let mut view = View::default();
            view.editor.replace(r#"@"sr"#.into());
            view.paste_editor_text(&paste);
            view.editor.left();

            if dynamic {
                let draft = view.autocomplete_draft();
                let fallback = view
                    .suggestion_fallback(&args, &view.editor, &draft.text, true, false)
                    .unwrap();
                let id = set_pending(
                    &mut view,
                    AutocompleteCall::GetSuggestions { draft, force: true },
                );
                let pending = view.dynamic_autocomplete.pending.as_mut().unwrap();
                pending.fallback = Some(fallback.reply);
                pending.slash = fallback.slash;
                pending.file_completion = fallback.file_completion;
                assert!(view.receive_dynamic_autocomplete(
                    &args,
                    None,
                    &json!({"id":id, "native_fallback":true}),
                ));
            } else {
                complete_input(&args, &mut view);
            }
            assert_eq!(view.editor.text, format!("\"src/\"{paste}"));
            assert_eq!(view.editor.cursor, "\"src/".len());
            assert_eq!(view.autocomplete_draft().text, format!("@\"src/\"{paste}"));

            view.editor.type_character('r');
            complete_input(&args, &mut view);
            assert_eq!(view.editor.text, format!("\"src/report.txt\" {paste}"));
            assert_eq!(
                view.editor.visible_rows(80, 6).0,
                ["\"src/report.txt\" [paste #1 1001 chars]"]
            );
        }
    }

    #[test]
    fn collapsed_paste_projection_keeps_the_source_range_beside_a_restored_at() {
        let (_directory, args) = collapsed_paste_completion_fixture();
        let mut view = View::default();
        let paste = "@".repeat(1001);
        view.paste_editor_text(&paste);
        view.editor.insert("@sr");
        super::super::complete_input(&args, &mut view);
        view.editor.type_character('r');

        let draft = view.autocomplete_draft();
        let item = UiAutocompleteItem {
            value: "@src/report.txt".into(),
            label: None,
            description: None,
        };
        assert_eq!(
            view.combined_editor_edit(&draft, "@src/r", &item),
            Some(AutocompleteReply::Edit {
                start: paste.len(),
                end: draft.cursor,
                text: "@src/report.txt ".into(),
                cursor: paste.len() + "@src/report.txt ".len(),
            })
        );
    }

    #[test]
    fn delegated_completion_projects_restored_trigger_with_a_moved_caret() {
        let (_directory, args) = collapsed_paste_completion_fixture();
        let mut view = View::default();
        let paste = "@".repeat(1001);
        view.paste_editor_text(&paste);
        view.editor.insert("@sr");
        super::super::complete_input(&args, &mut view);
        view.editor.insert("r😀");

        let draft = view.autocomplete_draft();
        assert_eq!(draft.text, format!("{paste}@src/r😀"));
        let moved = AutocompleteDraft {
            cursor: draft.cursor - '😀'.len_utf8(),
            ..draft.clone()
        };
        let apply = |draft, prefix: &str| {
            view.delegated_fallback(
                &args,
                &AutocompleteCall::ApplyCompletion {
                    draft,
                    prefix: prefix.into(),
                    item: UiAutocompleteItem {
                        value: "@src/report.txt".into(),
                        label: None,
                        description: None,
                    },
                },
            )
        };
        let value = "@src/report.txt ";
        assert_eq!(
            apply(moved.clone(), "@src/r"),
            Some((
                AutocompleteReply::Edit {
                    start: paste.len(),
                    end: moved.cursor,
                    text: value.into(),
                    cursor: paste.len() + value.len(),
                },
                None,
            ))
        );

        // The moved caret cannot split a code point or enter the collapsed payload.
        for cursor in [moved.cursor + 1, 1] {
            assert_eq!(
                apply(AutocompleteDraft { cursor, ..draft.clone() }, "@src/r"),
                None
            );
        }
        // A virtual prefix that splits the emoji in UTF-16 still has no edit.
        assert_eq!(apply(draft, "x"), None);

        // A rewrite no longer identifies the paste uniquely among the repeated @s.
        let mut rewritten = moved;
        rewritten.text.push('!');
        assert_eq!(apply(rewritten, "@src/r"), None);
    }

    #[test]
    fn delegated_file_suggestions_keep_paste_boundaries_with_a_moved_caret() {
        let (_directory, args) = collapsed_paste_completion_fixture();
        let paste = "@".repeat(1001);
        for restore_trigger in [false, true] {
            let mut view = View::default();
            view.paste_editor_text(&paste);
            if restore_trigger {
                view.editor.insert("@sr");
                super::super::complete_input(&args, &mut view);
                assert_eq!(view.editor.text, format!("{paste}src/"));
                view.editor.insert("r😀");
            } else {
                view.editor.insert("@src/r😀");
            }

            let draft = view.autocomplete_draft();
            assert_eq!(draft.text, format!("{paste}@src/r😀"));
            let moved = draft.cursor - '😀'.len_utf8();
            let suggestions = |cursor| {
                view.delegated_fallback(
                    &args,
                    &AutocompleteCall::GetSuggestions {
                        draft: AutocompleteDraft {
                            cursor,
                            ..draft.clone()
                        },
                        force: false,
                    },
                )
            };
            assert_eq!(
                suggestions(moved),
                Some((
                    AutocompleteReply::Suggestions {
                        prefix: "@src/r".into(),
                        items: vec![UiAutocompleteItem {
                            value: "@src/report.txt".into(),
                            label: Some("report.txt".into()),
                            description: Some("src/report.txt".into()),
                        }],
                    },
                    Some(AutocompleteSuggestionFiles::Attachment),
                ))
            );
            for cursor in [1, paste.len(), moved + 1, draft.text.len() + 1] {
                assert_eq!(suggestions(cursor), None, "cursor {cursor}");
            }
        }
    }

    #[test]
    fn native_file_rows_prefer_exact_items_and_consume_each_match_once() {
        let native = UiAutocompleteItem {
            value: "@report.txt".into(),
            label: Some("report.txt".into()),
            description: Some("report.txt".into()),
        };
        let mention = UiAutocompleteItem {
            label: Some("Mention report".into()),
            ..native.clone()
        };
        let decorated = UiAutocompleteItem {
            label: Some("Decorated report".into()),
            ..native.clone()
        };
        for (items, expected) in [
            (vec![mention.clone(), native.clone()], vec![false, true]),
            (vec![native.clone(), native.clone()], vec![true, false]),
            (vec![mention, decorated.clone()], vec![false, false]),
            (vec![decorated], vec![true]),
        ] {
            assert_eq!(native_file_rows(&items, vec![native.clone()]), expected);
        }
    }

    #[test]
    fn at_file_completion_maps_wrapped_suggestions_and_edits_back_to_the_draft() {
        use clap::Parser;

        let args = Cli::parse_from(["pi"]);
        let mut view = View::default();
        let left = "猫 @sr";
        view.editor.replace(format!("{left} RIGHT"));
        view.editor.cursor = left.len();
        view.insert_native_completion("猫 ".len()..left.len(), "@src/", true);
        view.editor.insert("le");
        let draft = view.autocomplete_draft();
        assert_eq!(draft.text, "猫 @src/le RIGHT");

        let item = UiAutocompleteItem {
            value: "@src/leaf".into(),
            label: None,
            description: None,
        };
        let reply = AutocompleteReply::Suggestions {
            prefix: "@src/le".into(),
            items: vec![item.clone()],
        };
        let id = set_pending(
            &mut view,
            AutocompleteCall::GetSuggestions {
                draft,
                force: false,
            },
        );
        assert!(view.receive_dynamic_autocomplete(
            &args,
            None,
            &json!({"id":id, "native_file_suggestions":reply, "reply":reply}),
        ));
        let at_file = take_file_selection(&mut view);
        assert!(at_file);
        assert!(view.apply_dynamic_completion(None, &item, at_file));
        assert_eq!(view.editor.text, "猫 src/leaf  RIGHT");

        assert!(view.editor.action("tui.editor.deleteCharBackward"));
        let draft = view.autocomplete_draft();
        assert_eq!(draft.text, "猫 @src/leaf RIGHT");
        let start = "猫 @src/".len();
        // An extension can replace only the leaf. Its literal @ is preserved
        // while the synthetic prefix outside the replacement is removed.
        view.apply_completion_edit(
            &draft,
            AutocompleteReply::Edit {
                start,
                end: draft.cursor,
                text: "@legacy".into(),
                cursor: start + "@legacy".len(),
            },
            &FileCompletion::None,
        );
        assert_eq!(view.editor.text, "猫 src/@legacy RIGHT");
        assert_eq!(view.editor.cursor, "猫 src/@legacy".len());
        assert_eq!(view.autocomplete_draft().text, view.editor.text);
    }

    #[test]
    fn at_file_completion_tracks_native_values_through_labels_and_partial_edits() {
        use clap::Parser;

        let args = Cli::parse_from(["pi"]);
        for (prefix, value, edit, expected) in [
            ("@re", "@report.txt", None, "report.txt  RIGHT"),
            (
                "@re",
                "@report.txt",
                Some((3, 3, "port.txt ", 12)),
                "report.txt  RIGHT",
            ),
            (
                "@re",
                "@report.txt",
                Some((3, 3, "port.txt.bak ", 16)),
                "@report.txt.bak  RIGHT",
            ),
            ("@re", "@report.txt.bak", None, "@report.txt.bak  RIGHT"),
            ("@xx", "@report.txt", None, "@report.txt  RIGHT"),
        ] {
            let mut view = View::default();
            view.editor.replace("@re RIGHT".into());
            view.editor.cursor = 3;
            let draft = view.autocomplete_draft();
            let id = set_pending(
                &mut view,
                AutocompleteCall::GetSuggestions {
                    draft: draft.clone(),
                    force: false,
                },
            );
            let underlying = AutocompleteReply::Suggestions {
                prefix: "@re".into(),
                items: vec![UiAutocompleteItem {
                    value: "@report.txt".into(),
                    label: Some("report.txt".into()),
                    description: None,
                }],
            };
            let item = UiAutocompleteItem {
                value: value.into(),
                label: Some("★ Report".into()),
                description: Some("Decorated by a wrapper".into()),
            };
            assert!(view.receive_dynamic_autocomplete(
                &args,
                None,
                &json!({"id":id,"native_file_suggestions":underlying,"reply":{
                    "type":"suggestions","prefix":prefix,"items":[item],
                }}),
            ));
            let at_file = take_file_selection(&mut view);
            if let Some((start, end, text, cursor)) = edit {
                assert!(at_file);
                view.dynamic_autocomplete.menu.take().unwrap();
                let id = set_pending(
                    &mut view,
                    AutocompleteCall::ApplyCompletion {
                        draft,
                        prefix: "@re".into(),
                        item: item.clone(),
                    },
                );
                view.dynamic_autocomplete
                    .pending
                    .as_mut()
                    .unwrap()
                    .file_completion = FileCompletion::Selected {
                    start: 0,
                    value: item.value,
                };
                assert!(view.receive_dynamic_autocomplete(
                    &args,
                    None,
                    &json!({"id":id,"reply":{
                        "type":"edit","start":start,"end":end,"text":text,"cursor":cursor,
                    }}),
                ));
            } else {
                assert!(view.apply_dynamic_completion(None, &item, at_file));
            }
            assert_eq!(view.editor.text, expected);
            assert_eq!(view.editor.cursor, expected.len() - " RIGHT".len());
        }
    }

    #[test]
    fn at_file_completion_uses_the_native_directory_shape_after_relabeling() {
        use clap::Parser;

        let args = Cli::parse_from(["pi"]);
        let mut view = View::default();
        view.editor.replace("@re".into());
        let draft = view.autocomplete_draft();
        let id = set_pending(
            &mut view,
            AutocompleteCall::GetSuggestions { draft, force: true },
        );
        let underlying = AutocompleteReply::Suggestions {
            prefix: "@re".into(),
            items: vec![UiAutocompleteItem {
                value: r#"@"report folder/""#.into(),
                label: Some("report folder/".into()),
                description: None,
            }],
        };
        assert!(view.receive_dynamic_autocomplete(
            &args,
            None,
            &json!({"id":id,"native_file_suggestions":underlying,"reply":{
                "type":"suggestions","prefix":"@re","items":[
                    {"value":r#"@"report folder/""#,"label":"Decorated directory"}
                ],
            }}),
        ));
        assert_eq!(view.editor.text, r#""report folder/""#);
        assert_eq!(view.editor.cursor, view.editor.text.len() - 1);
        assert_eq!(view.autocomplete_draft().text, r#"@"report folder/""#);
    }

    #[test]
    fn delegated_native_file_apply_keeps_the_edit_for_presentation_changes() {
        use clap::Parser;

        let args = Cli::parse_from(["pi"]);
        let mut view = View::default();
        view.editor.replace(r#"see @"rep" END"#.into());
        view.editor.cursor = r#"see @"rep"#.len();
        let draft = view.autocomplete_draft();
        let prefix = r#"@"rep"#;
        let value = r#"@"reports/""#;
        let item = UiAutocompleteItem {
            value: value.into(),
            label: Some("Decorated directory".into()),
            description: None,
        };
        set_pending(
            &mut view,
            AutocompleteCall::ApplyCompletion {
                draft: draft.clone(),
                prefix: prefix.into(),
                item: item.clone(),
            },
        );
        let pending = view.dynamic_autocomplete.pending.as_mut().unwrap();
        pending.file_completion = FileCompletion::Selected {
            start: "see ".len(),
            value: value.into(),
        };
        let edit = native_edit(
            &view.editor,
            &draft,
            "see ".len()..draft.cursor,
            value,
            true,
        );
        pending.fallback = Some(edit.clone());

        let forwarded = AutocompleteCall::ApplyCompletion {
            draft: draft.clone(),
            prefix: prefix.into(),
            item: UiAutocompleteItem {
                description: Some("Forwarded description".into()),
                ..item
            },
        };
        assert_eq!(
            view.delegated_fallback(&args, &forwarded),
            Some((edit, None))
        );

        let item = UiAutocompleteItem {
            value: r#"@"different folder/""#.into(),
            label: Some("Replacement folder/".into()),
            description: None,
        };
        let replacement = AutocompleteCall::ApplyCompletion {
            draft: draft.clone(),
            prefix: prefix.into(),
            item: item.clone(),
        };
        assert_eq!(
            view.delegated_fallback(&args, &replacement),
            combined_edit(&draft, prefix, &item).map(|reply| (reply, None))
        );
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
    fn fullscreen_external_editor_discards_autocomplete_typeahead() {
        use clap::Parser;

        let args = Cli::parse_from(["pi", "--offline"]);
        let mut view = View::default();
        view.editor.replace("#".into());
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
        let shortcut = Event::Key(KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL));
        let enter = Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        for event in [
            shortcut.clone(),
            enter.clone(),
            Event::Paste("queued".into()),
        ] {
            assert!(view.dynamic_autocomplete.defer_input(event).is_none());
        }
        let result = json!({"id":id,"reply":{
            "type":"edit","start":0,"end":1,"text":"#right","cursor":6,
        }});
        assert!(view.receive_dynamic_autocomplete(&args, None, &result));
        assert_eq!(view.editor.text, "#right");

        assert_eq!(view.dynamic_autocomplete.next_input(), Some(shortcut));
        view.dynamic_autocomplete.discard_buffered_input();
        assert_eq!(view.dynamic_autocomplete.next_input(), None);
        assert_eq!(
            view.dynamic_autocomplete.defer_input(enter.clone()),
            Some(enter)
        );
    }

    #[test]
    fn at_file_completion_filters_literal_at_by_contiguous_query() {
        use super::super::complete_input;
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("@report.txt"), "").unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        let mut view = View::default();
        for (query, expected) in [
            ("@rep", "@report.txt "),
            ("@port", "@report.txt "),
            ("@@rep", "@report.txt "),
            ("@rpt", "@rpt"),
            ("@@rpt", "@@rpt"),
        ] {
            view.editor.replace(query.into());
            complete_input(&args, &mut view);
            assert_eq!(view.editor.text, expected, "{query}");
            assert!(view.picker.is_none(), "{query}");
        }
    }

    #[test]
    fn wrapped_quoted_file_completion_preserves_adjusted_caret() {
        use clap::Parser;

        let args = Cli::parse_from(["pi"]);
        let before = "猫 ";
        let prefix = r#"@"@rep"#;
        let value = r#"@"@report.txt""#;
        for tracked in [true, false] {
            let mut view = View::default();
            view.editor.replace(format!("{before}{prefix}\" END"));
            view.editor.cursor = before.len() + prefix.len();
            let draft = view.autocomplete_draft();
            let range = before.len()..draft.cursor;
            let fallback = native_edit(&view.editor, &draft, range, value, tracked);
            let id = set_pending(
                &mut view,
                AutocompleteCall::ApplyCompletion {
                    draft: draft.clone(),
                    prefix: prefix.into(),
                    item: UiAutocompleteItem {
                        value: value.into(),
                        label: Some("Renamed report".into()),
                        description: None,
                    },
                },
            );
            let pending = view.dynamic_autocomplete.pending.as_mut().unwrap();
            pending.fallback = Some(fallback);
            if tracked {
                pending.file_completion = FileCompletion::Selected {
                    start: before.len(),
                    value: value.into(),
                };
            }

            // A wrapper returns the complete draft and moves the caret one byte
            // left, just before the separating space.
            let cursor = before.len() + value.len();
            assert!(view.receive_dynamic_autocomplete(
                &args,
                None,
                &json!({"id":id,"reply":{
                    "type":"edit","start":0,"end":draft.text.len(),
                    "text":format!("{before}{value}  END"),"cursor":cursor,
                }}),
            ));
            let expected = if tracked { &value[1..] } else { value };
            assert_eq!(view.editor.text, format!("{before}{expected}  END"));
            assert_eq!(view.editor.cursor, before.len() + expected.len());
        }
    }

    #[test]
    fn delegated_multiline_completion_returns_current_line_commands() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        let mut view = View::default();
        view.paste_editor_text("猫 \"unfinished\n/mo");
        assert!(!native_slash_name(&view.editor));
        assert!(!natural_builtin(&view));
        let draft = view.autocomplete_draft();
        assert!(
            view.suggestion_fallback(&args, &view.editor, &draft.text, false, false)
                .is_none()
        );
        let plain = view.delegated_fallback(
            &args,
            &AutocompleteCall::GetSuggestions { draft, force: false },
        );
        let Some((AutocompleteReply::Suggestions { prefix, items }, None)) = plain else {
            panic!("expected delegated commands on the current line");
        };
        assert_eq!(prefix, "/mo");
        assert_eq!(items[0].value, "model");

        // A marker on the same visible line doesn't make this a slash command.
        view.editor.replace(String::new());
        view.paste_editor_text(&format!("{}\n", "猫".repeat(1001)));
        view.editor.insert("/mo");
        let fallback = view.suggestion_fallback(
            &args,
            &view.editor,
            &view.autocomplete_draft().text,
            false,
            true,
        );
        assert!(fallback.is_none_or(|result| matches!(result.slash, SlashCompletion::None)));
    }

    #[test]
    fn at_file_completion_uses_current_line_with_utf8_offsets() {
        use super::super::{complete_input, complete_natural_input};
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("annual notes.md"), "").unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        let mut view = View::default();
        let before = "猫 \"unfinished\n田 mode=";
        let token = r#"@"annual n"#;
        let after = "\" 右\nEND";
        view.editor.replace(format!("{before}{token}{after}"));
        view.editor.cursor = before.len() + token.len();
        let draft = view.autocomplete_draft();
        let fallback = view
            .suggestion_fallback(&args, &view.editor, &draft.text, false, false)
            .expect("natural file fallback on the current line");
        assert_eq!(
            view.delegated_fallback(
                &args,
                &AutocompleteCall::GetSuggestions { draft, force: true },
            ),
            Some((
                fallback.reply,
                Some(AutocompleteSuggestionFiles::Attachment),
            ))
        );
        complete_natural_input(&args, &mut view);
        assert!(take_file_selection(&mut view));
        complete_input(&args, &mut view);
        let inserted = "\"annual notes.md\" ";
        assert_eq!(view.editor.text, format!("{before}{inserted} 右\nEND"));
        assert_eq!(view.editor.cursor, before.len() + inserted.len());
    }

    #[test]
    fn at_file_completion_equals_stays_within_quote_and_token_boundaries() {
        for (line, expected) in [
            ("猫 mode=@cfg=val", Some("@cfg=val")),
            ("mode=@cfg=@rep", Some("@rep")),
            ("mode=@cfg=a=b/rep", Some("@cfg=a=b/rep")),
            (
                r#"mode=(@"cfg=value/annual n"#,
                Some(r#"@"cfg=value/annual n"#),
            ),
            (r#"@"report.txt""#, None),
            (r#"mode=@"report.txt"=literal"#, None),
            (r#"mode=@"report.txt"=@rep"#, Some("@rep")),
            ("@cfg='literal", None),
            ("@cfg=one，two", None),
        ] {
            assert_eq!(
                at_file_start(line).map(|start| &line[start..]),
                expected,
                "{line}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn at_file_completion_does_not_reopen_after_the_closing_quote() {
        use super::super::complete_natural_input;
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("report.txt\".bak"), "").unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        let mut view = View::default();
        view.editor.replace(r#"@"report.txt"#.into());
        complete_natural_input(&args, &mut view);
        assert!(view.picker.take().is_some());
        view.editor.type_character('"');
        complete_natural_input(&args, &mut view);
        assert!(view.picker.is_none());
        let draft = view.autocomplete_draft();
        assert_eq!(draft.text, r#"@"report.txt""#);
        assert_eq!(
            view.delegated_fallback(
                &args,
                &AutocompleteCall::GetSuggestions {
                    draft,
                    force: false
                },
            ),
            None
        );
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

        for (before, token, label, path) in [
            ("/model\t", "@rep", "report.md", "report.md"),
            ("/model\u{a0}", "@rep", "report.md", "report.md"),
            ("/model\u{202f}", "@rep", "report.md", "report.md"),
            ("/model\u{feff}", "@rep", "report.md", "report.md"),
            ("/model，", "@rep", "report.md", "report.md"),
            ("/model=", "@rep", "report.md", "report.md"),
            (
                "/model\t(",
                "@\"annual n",
                "annual notes.md",
                "\"annual notes.md\"",
            ),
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
                                span.text == label && span.color == theme.color("accent")
                            })
                    }),
                    "{before:?}"
                );
            }

            complete_input(&args, &mut view);
            assert_eq!(view.editor.text, format!("{before}{path}  RIGHT"));
            assert_eq!(view.editor.cursor, before.len() + path.len() + 1);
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
            let Some((
                AutocompleteReply::Suggestions { prefix, items },
                Some(AutocompleteSuggestionFiles::Attachment),
            )) = reply
            else {
                panic!("expected file suggestions after {separator:?}");
            };
            assert_eq!(prefix, "@rep");
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].value, "@report.md");
        }
    }

    #[test]
    fn at_file_completion_continues_an_equals_directory_and_keeps_a_literal_at() {
        use super::super::{complete_input, complete_natural_input};
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        std::fs::create_dir(directory.path().join("cfg=value")).unwrap();
        std::fs::write(directory.path().join("cfg=value/child@home.txt"), "").unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        let mut view = View::default();

        for query in ["mode=@cfg", "mode=@cfg=val"] {
            view.editor.replace(query.into());
            complete_input(&args, &mut view);
            assert_eq!(view.editor.text, "mode=cfg=value/");
            assert_eq!(view.autocomplete_draft().text, "mode=@cfg=value/");
        }

        view.editor.insert("chi");
        assert!(view.has_autocomplete_trigger());
        complete_natural_input(&args, &mut view);
        assert!(view.picker.take().is_some());
        for force in [false, true] {
            let reply = view.delegated_fallback(
                &args,
                &AutocompleteCall::GetSuggestions {
                    draft: view.autocomplete_draft(),
                    force,
                },
            );
            let Some((
                AutocompleteReply::Suggestions { prefix, items },
                Some(AutocompleteSuggestionFiles::Attachment),
            )) = reply
            else {
                panic!("expected candidates inside the accepted directory");
            };
            assert_eq!(prefix, "@cfg=value/chi");
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].value, "@cfg=value/child@home.txt");
        }
        complete_input(&args, &mut view);
        assert_eq!(view.editor.take(), "mode=cfg=value/child@home.txt ");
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
        pending.slash = SlashCompletion::Commands;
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
    fn superseded_file_suggestions_leave_forced_confirmation_protected() {
        use clap::Parser;

        let args = Cli::parse_from(["pi"]);
        let mut view = View::default();
        view.editor.replace("@rep".into());
        let draft = view.autocomplete_draft();
        let stale = set_pending(
            &mut view,
            AutocompleteCall::GetSuggestions {
                draft: draft.clone(),
                force: false,
            },
        );
        let forced = set_pending(
            &mut view,
            AutocompleteCall::GetSuggestions { draft, force: true },
        );
        view.dynamic_autocomplete
            .pending
            .as_mut()
            .unwrap()
            .refreshing_file_menu = true;
        let reply = |id| {
            json!({"id":id,"reply":{
                "type":"suggestions","prefix":"@rep","items":[{"value":"@other.txt"}],
            }})
        };
        assert!(!view.receive_dynamic_autocomplete(&args, None, &reply(stale)));
        assert!(view.dynamic_autocomplete.file_confirmation_pending());
        assert!(view.picker.is_none());
        assert_eq!(view.editor.text, "@rep");
        assert_eq!(
            view.dynamic_autocomplete.pending.as_ref().unwrap().id,
            forced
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
