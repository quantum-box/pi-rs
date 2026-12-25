//! Native extension dialogs use the same editor and keybindings as the prompt.
use super::{
    cell_width::text_width,
    editor::Editor,
    keys::{self, Keys},
    render::{Entry, Line, Span, TranscriptOptions, wrap},
    theme::Theme,
};
use crate::clipboard::{BrowserUrlCopy, osc52_sequence};
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use pi_rs::{Error, Result, UiRequest, UiResponse};
use std::borrow::Cow;
use std::cell::Cell;
use std::sync::Arc;
use tokio::sync::oneshot::{Receiver, error::TryRecvError};
use uuid::Uuid;

/// How long the keyboard must rest before an unprompted question takes a key.
const CALM: std::time::Duration = std::time::Duration::from_millis(700);

pub struct Dialog {
    pub id: Uuid,
    request: UiRequest,
    transcript: Option<Vec<TranscriptLine>>,
    editor: Editor,
    selected: usize,
    /// Set for a question that nobody at the keyboard asked for.
    calm_since: Option<std::time::Instant>,
    body_scroll: usize,
    option_keys: Vec<String>,
    scroll_max: Cell<usize>,
    error: Option<String>,
    error_page: usize,
    error_pages: Cell<usize>,
    external_error: Option<String>,
    masked: bool,
    details: Option<String>,
    browser_sign_in: Option<BrowserSignIn>,
}

pub(crate) enum TranscriptLine {
    Text {
        text: String,
        color: &'static str,
    },
    Image {
        attachment: Arc<super::images::InlineAttachment>,
        placeholder: String,
    },
}

impl TranscriptLine {
    fn render(&self, theme: &Theme, width: usize, options: TranscriptOptions<'_>) -> Vec<Line> {
        match self {
            Self::Text { text, color } => wrap(&[Span::themed(text, theme, color)], width),
            Self::Image {
                attachment,
                placeholder,
            } => {
                let rows =
                    Entry::Image(attachment.clone()).render(theme, width, false, false, options);
                if rows.is_empty() {
                    let text = if options.inline_images.is_some() {
                        "[image unavailable]"
                    } else {
                        placeholder.as_str()
                    };
                    wrap(&[Span::themed(text, theme, "toolOutput")], width)
                } else {
                    rows
                }
            }
        }
    }
}

struct BrowserSignIn {
    authorization_url: reqwest::Url,
    pending: bool,
    copy_job: Option<Receiver<bool>>,
    copy_osc52: Option<String>,
    copy_result: Option<BrowserUrlCopy>,
}

impl Dialog {
    pub fn validate_keys(request: &UiRequest) -> Result<()> {
        if let UiRequest::Custom { actions, .. } = request {
            let mut seen = Vec::with_capacity(actions.len());
            for action in actions {
                let key = keys::parse(&action.key)?;
                if key.code == KeyCode::Esc
                    || key.code == KeyCode::Char('c')
                        && key.modifiers.contains(KeyModifiers::CONTROL)
                    || seen.contains(&key)
                {
                    return Err(Error::Config(
                        "extension component key is reserved or repeated".into(),
                    ));
                }
                seen.push(key);
            }
        }
        Ok(())
    }

    pub fn new(id: Uuid, request: UiRequest) -> Self {
        let mut editor = Editor::default();
        match &request {
            UiRequest::Input {
                initial_value: Some(value),
                ..
            } => editor.set_value(value.clone()),
            UiRequest::Editor { initial_value, .. } => {
                editor.replace(initial_value.clone().unwrap_or_default())
            }
            _ => {}
        }
        Self {
            id,
            request,
            transcript: None,
            editor,
            selected: 0,
            calm_since: None,
            body_scroll: 0,
            option_keys: Vec::new(),
            scroll_max: Cell::new(0),
            error: None,
            error_page: 0,
            error_pages: Cell::new(1),
            external_error: None,
            masked: false,
            details: None,
            browser_sign_in: None,
        }
    }
    /// A question that appears by itself, perhaps while the person types.
    /// It takes no key until they pause, prefers "No" and has no shortcut.
    pub fn unprompted(mut self) -> Self {
        self.selected = 1;
        self.calm_since = Some(std::time::Instant::now());
        // Not shown yet, so nothing counts as read.
        self.scroll_max.set(usize::MAX);
        self
    }

    pub fn update_manager(&mut self, request: UiRequest, option_keys: Vec<String>) {
        if let UiRequest::Select { options, .. } = &request {
            self.selected = self
                .option_keys
                .get(self.selected)
                .and_then(|key| option_keys.iter().position(|candidate| candidate == key))
                .unwrap_or_else(|| self.selected.min(options.len().saturating_sub(1)));
        }
        self.request = request;
        self.option_keys = option_keys;
    }

    pub(crate) fn refresh_transcript(&mut self, replacement: Vec<TranscriptLine>) {
        if matches!(self.request, UiRequest::Custom { .. }) {
            if self.selected >= self.scroll_max.get() {
                self.selected = usize::MAX;
            }
            self.transcript = Some(replacement);
        }
    }

    pub fn secret(title: String) -> Self {
        Self::masked_input(title, "Paste or enter your API key", None)
    }

    pub fn masked_input(title: String, placeholder: &str, details: Option<String>) -> Self {
        let mut dialog = Self::new(
            Uuid::new_v4(),
            UiRequest::Input {
                title,
                placeholder: Some(placeholder.into()),
                initial_value: None,
                timeout: None,
            },
        );
        dialog.masked = true;
        dialog.details = details;
        dialog
    }

    pub fn browser_sign_in(
        title: String,
        placeholder: &str,
        authorization_url: reqwest::Url,
    ) -> Self {
        let mut dialog = Self::masked_input(title, placeholder, None);
        dialog.browser_sign_in = Some(BrowserSignIn {
            authorization_url,
            pending: false,
            copy_job: None,
            copy_osc52: None,
            copy_result: None,
        });
        dialog
    }

    fn authorization_url(&self) -> Option<&str> {
        self.browser_sign_in
            .as_ref()
            .map(|sign_in| sign_in.authorization_url.as_str())
    }

    pub fn start_authorization_url_copy(&mut self, start: impl FnOnce(String) -> Receiver<bool>) {
        if let Some(sign_in) = &mut self.browser_sign_in
            && !sign_in.pending
            && sign_in.copy_job.is_none()
            && sign_in.copy_osc52.is_none()
        {
            sign_in.copy_job = Some(start(sign_in.authorization_url.as_str().to_owned()));
        }
    }

    pub fn poll_authorization_url_copy(&mut self, terminal: bool, remote: bool) -> bool {
        let Some(sign_in) = &mut self.browser_sign_in else {
            return false;
        };
        let Some(job) = &mut sign_in.copy_job else {
            return false;
        };
        let copied = match job.try_recv() {
            Ok(copied) => copied,
            Err(TryRecvError::Empty) => return false,
            Err(TryRecvError::Closed) => false,
        };
        sign_in.copy_job = None;
        if terminal && (remote || !copied) {
            sign_in.copy_osc52 = osc52_sequence(sign_in.authorization_url.as_str());
        }
        sign_in.copy_result = Some(if copied {
            BrowserUrlCopy::Copied
        } else if sign_in.copy_osc52.is_some() {
            BrowserUrlCopy::TerminalRequested
        } else {
            BrowserUrlCopy::Failed
        });
        true
    }

    pub fn take_authorization_url_osc52(&mut self) -> Option<String> {
        self.browser_sign_in.as_mut()?.copy_osc52.take()
    }

    pub fn wait_for_browser_sign_in(&mut self) {
        if let Some(sign_in) = &mut self.browser_sign_in {
            sign_in.pending = true;
            sign_in.copy_job = None;
            sign_in.copy_osc52 = None;
            self.editor = Editor::default();
        }
    }

    fn browser_sign_in_pending(&self) -> bool {
        self.browser_sign_in
            .as_ref()
            .is_some_and(|sign_in| sign_in.pending)
    }

    fn visible<'a>(&self, text: &'a str) -> Cow<'a, str> {
        if self.masked {
            Cow::Owned("•".repeat(text.chars().count()))
        } else {
            Cow::Borrowed(text)
        }
    }
    pub fn set_error(&mut self, error: String) {
        self.error = Some(error);
        self.error_page = 0;
        self.error_pages.set(1);
    }
    pub fn external_editor_text(&self) -> &str {
        &self.editor.text
    }
    pub fn supports_external_editor(&self) -> bool {
        matches!(self.request, UiRequest::Editor { .. })
    }
    pub fn external_editor_requested(&self, key: KeyEvent, keys: &Keys) -> bool {
        self.supports_external_editor()
            && !keys.matches("tui.select.cancel", key)
            && keys.matches("app.editor.external", key)
    }
    pub fn external_edit(&mut self, run: impl FnOnce(&mut Editor) -> Result<()>) {
        if !matches!(self.request, UiRequest::Editor { .. }) {
            return;
        }
        let mut draft = Editor::default();
        draft.replace(self.editor.text.clone());
        match run(&mut draft) {
            Ok(())
                if self
                    .request
                    .accepts_response(&UiResponse::Text(draft.text.clone())) =>
            {
                self.editor.replace(draft.text);
                self.external_error = None;
            }
            Ok(()) => {
                self.external_error =
                    Some("External editor result exceeds 1 MiB; draft unchanged".into())
            }
            Err(Error::Config(message)) => self.external_error = Some(message),
            Err(error) => self.external_error = Some(error.to_string()),
        }
    }
    pub fn paste(&mut self, text: &str) {
        if self.browser_sign_in_pending() {
            return;
        }
        let text = match self.request {
            UiRequest::Input { .. } => Cow::Owned(text.replace(['\r', '\n'], "")),
            UiRequest::Editor { .. } if text.contains('\r') => {
                Cow::Owned(text.replace("\r\n", "\n").replace('\r', "\n"))
            }
            UiRequest::Editor { .. } => Cow::Borrowed(text),
            _ => return,
        };
        // Enforce the response limit after the same sanitization and tab
        // expansion that insertion uses, so pasted tabs cannot exceed it.
        let text = super::render::clean(&text);
        if self.editor.text.len().saturating_add(text.len()) <= 1024 * 1024 {
            self.editor.insert(&text);
        }
    }
    pub fn input(&mut self, key: KeyEvent, keys: &Keys) -> Option<UiResponse> {
        let cancel = if matches!(self.request, UiRequest::Custom { .. }) {
            key.code == KeyCode::Esc
                || (key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL))
        } else {
            keys.matches("tui.select.cancel", key)
        };
        if cancel {
            return Some(UiResponse::Cancelled);
        }
        if self.browser_sign_in_pending() {
            return None;
        }
        let up = keys.matches("tui.select.up", key);
        let down = keys.matches("tui.select.down", key);
        let confirm = keys.matches("tui.select.confirm", key);
        match &self.request {
            UiRequest::Select { options, .. } => {
                if confirm {
                    let values = if self.option_keys.is_empty() {
                        options
                    } else {
                        &self.option_keys
                    };
                    return values.get(self.selected).cloned().map(UiResponse::Text);
                }
                let count = options.len().max(1);
                if up {
                    self.selected = self.selected.checked_sub(1).unwrap_or(count - 1);
                } else if down {
                    self.selected = (self.selected + 1) % count;
                } else if keys.matches("tui.select.pageUp", key) {
                    self.selected = self.selected.saturating_sub(8);
                } else if keys.matches("tui.select.pageDown", key) {
                    self.selected = (self.selected + 8).min(count - 1);
                }
            }
            UiRequest::Confirm { .. } if self.calm_since.is_some() => {
                let calm = self.calm_since.replace(std::time::Instant::now());
                if calm.is_some_and(|since| since.elapsed() < CALM) {
                    return None;
                }
                if keys.matches("tui.select.pageUp", key) || up {
                    self.body_scroll = self.body_scroll.saturating_sub(5);
                } else if keys.matches("tui.select.pageDown", key) || down {
                    self.body_scroll = (self.body_scroll + 5).min(self.scroll_max.get());
                } else if matches!(key.code, KeyCode::Left | KeyCode::Right)
                    || keys.matches("tui.input.tab", key)
                {
                    self.selected = 1 - self.selected;
                } else if confirm {
                    // "Yes" needs the whole text to have been on the screen.
                    if self.selected == 1 {
                        return Some(UiResponse::Confirmed(false));
                    }
                    if self.body_scroll >= self.scroll_max.get() {
                        return Some(UiResponse::Confirmed(true));
                    }
                    self.body_scroll = (self.body_scroll + 5).min(self.scroll_max.get());
                }
                // The next key may follow at once: only a pause arms it.
                self.calm_since = calm;
            }
            UiRequest::Confirm { .. } => {
                if confirm {
                    return Some(UiResponse::Confirmed(self.selected == 0));
                }
                if up
                    || down
                    || matches!(key.code, KeyCode::Left | KeyCode::Right)
                    || keys.matches("tui.input.tab", key)
                {
                    self.selected = 1 - self.selected;
                } else if key.modifiers.is_empty() {
                    match key.code {
                        KeyCode::Char('y') => return Some(UiResponse::Confirmed(true)),
                        KeyCode::Char('n') => return Some(UiResponse::Confirmed(false)),
                        _ => {}
                    }
                }
            }
            UiRequest::Custom { actions, .. } => {
                let normalized = keys::normalize(key);
                if let Some(action) = actions.iter().find(|action| {
                    keys::parse(&action.key).is_ok_and(|binding| {
                        binding.code == normalized.code && binding.modifiers == normalized.modifiers
                    })
                }) {
                    return Some(UiResponse::Text(action.value.clone()));
                }
                let max = self.scroll_max.get();
                let position = self.selected.min(max);
                self.selected = match key.code {
                    _ if keys.matches("tui.select.pageUp", key) => position.saturating_sub(8),
                    _ if keys.matches("tui.select.pageDown", key) => (position + 8).min(max),
                    KeyCode::Up => position.saturating_sub(1),
                    KeyCode::Down => (position + 1).min(max),
                    KeyCode::Home => 0,
                    KeyCode::End => max,
                    _ => position,
                };
            }
            UiRequest::Input { .. } | UiRequest::Editor { .. } => {
                let multiline = matches!(self.request, UiRequest::Editor { .. });
                if (!multiline && confirm)
                    || (multiline
                        && key.code == KeyCode::Enter
                        && key.modifiers.contains(KeyModifiers::CONTROL))
                    || (key.code == KeyCode::Char('s')
                        && key.modifiers.contains(KeyModifiers::CONTROL))
                {
                    return Some(UiResponse::Text(self.editor.text.clone()));
                }
                if multiline && self.error_pages.get() > 1 && key.modifiers.is_empty() {
                    let page = self.error_page.min(self.error_pages.get() - 1);
                    match key.code {
                        KeyCode::PageUp => {
                            self.error_page = page.saturating_sub(1);
                            return None;
                        }
                        KeyCode::PageDown => {
                            self.error_page = (page + 1).min(self.error_pages.get() - 1);
                            return None;
                        }
                        _ => {}
                    }
                }
                let action = keys.action(key, self.editor.text.is_empty()).unwrap_or("");
                if action == "tui.editor.cursorUp" {
                    self.editor.vertical(false);
                    return None;
                }
                if action == "tui.editor.cursorDown" {
                    self.editor.vertical(true);
                    return None;
                }
                if multiline && key.code == KeyCode::Enter {
                    self.editor.insert("\n");
                } else if !self.editor.action(action)
                    && let KeyCode::Char(character) = key.code
                    && !key
                        .modifiers
                        .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER)
                    && self.editor.text.len() < 1024 * 1024
                {
                    self.editor.type_character(character);
                }
            }
            _ => {}
        }
        None
    }
    fn title(&self) -> &str {
        match &self.request {
            UiRequest::Select { title, .. }
            | UiRequest::Confirm { title, .. }
            | UiRequest::Input { title, .. }
            | UiRequest::Editor { title, .. }
            | UiRequest::Custom { title, .. } => title,
            _ => "Extension",
        }
    }
    fn heading(&self) -> &str {
        self.error.as_deref().unwrap_or_else(|| self.title())
    }
    fn heading_height(&self, width: usize, height: usize) -> usize {
        wrap(
            &[Span::new(self.heading(), crossterm::style::Color::Reset)],
            width,
        )
        .len()
        .min(
            height
                .saturating_sub(2 + usize::from(self.external_error.is_some()))
                .clamp(1, 4),
        )
    }
    fn details(&self, width: usize, height: usize, color: crossterm::style::Color) -> Vec<Line> {
        self.authorization_url()
            .or(self.details.as_deref())
            .map_or_else(Vec::new, |details| {
                let maximum = height.saturating_sub(
                    self.heading_height(width, height)
                        + 2
                        + usize::from(self.external_error.is_some()),
                );
                if maximum == 0 {
                    return Vec::new();
                }
                wrap(&[Span::new(details, color)], width)
                    .into_iter()
                    .take(maximum)
                    .collect()
            })
    }
    pub fn cursor(&self, width: usize, height: usize) -> Option<(usize, usize)> {
        if self.browser_sign_in_pending()
            || !matches!(
                self.request,
                UiRequest::Input { .. } | UiRequest::Editor { .. }
            )
        {
            return None;
        }
        let prefix = wrap(
            &[Span::new(
                self.visible(&self.editor.text[..self.editor.cursor])
                    .as_ref(),
                crossterm::style::Color::Reset,
            )],
            width,
        );
        let before_input = self.heading_height(width, height)
            + self
                .details(width, height, crossterm::style::Color::Reset)
                .len();
        let offset = prefix.len().saturating_sub(
            height
                .saturating_sub(before_input + 1 + usize::from(self.external_error.is_some()))
                .max(1),
        );
        let column = prefix
            .last()
            .map_or(0, |line| {
                line.spans
                    .iter()
                    .map(|span| text_width(&span.text))
                    .sum::<usize>()
            })
            .min(width.saturating_sub(1));
        Some((
            before_input + prefix.len().saturating_sub(1).saturating_sub(offset),
            column,
        ))
    }
    #[cfg(test)]
    pub fn render(&self, theme: &Theme, width: usize, height: usize, keys: &Keys) -> Vec<Line> {
        self.render_with_transcript_options(
            theme,
            width,
            height,
            keys,
            TranscriptOptions::default(),
        )
    }

    pub(crate) fn render_with_transcript_options(
        &self,
        theme: &Theme,
        width: usize,
        height: usize,
        keys: &Keys,
        options: TranscriptOptions<'_>,
    ) -> Vec<Line> {
        let heading = wrap(&[Span::themed(self.heading(), theme, "accent")], width);
        let heading_height = self.heading_height(width, height);
        let pages = if self.error.is_some() && matches!(self.request, UiRequest::Editor { .. }) {
            heading.len().div_ceil(heading_height)
        } else {
            1
        };
        self.error_pages.set(pages);
        let start = (self.error_page.min(pages - 1) * heading_height)
            .min(heading.len().saturating_sub(heading_height));
        let mut lines: Vec<_> = heading
            .into_iter()
            .skip(start)
            .take(heading_height)
            .collect();
        let details_role = if self.browser_sign_in.is_some() {
            "accent"
        } else {
            "text"
        };
        lines.extend(self.details(width, height, theme.color(details_role)));
        let available = height
            .saturating_sub(lines.len() + 1 + usize::from(self.external_error.is_some()))
            .max(1);
        match &self.request {
            UiRequest::Select { options, .. } => {
                let start = self.selected.saturating_sub(available.saturating_sub(1));
                for (index, option) in options.iter().enumerate().skip(start).take(available) {
                    let mut line = Line::themed(
                        &format!(
                            "{} {}",
                            if index == self.selected { "›" } else { " " },
                            option
                        ),
                        theme,
                        "text",
                    );
                    if index == self.selected {
                        line.background = Some(theme.color("selectedBg"));
                    }
                    lines.push(line);
                }
            }
            UiRequest::Confirm { message, .. } if self.calm_since.is_some() => {
                let rows = available.saturating_sub(1).max(1);
                let body = wrap(&[Span::themed(message, theme, "text")], width);
                let max = body.len().saturating_sub(rows);
                self.scroll_max.set(max);
                lines.extend(body.into_iter().skip(self.body_scroll.min(max)).take(rows));
                let choice = if self.selected == 0 { "› Yes    No" } else { "  Yes  › No" };
                let more = if self.body_scroll < max { "    ↓ more" } else { "" };
                lines.push(Line::themed(&format!("{choice}{more}"), theme, "text"));
            }
            UiRequest::Confirm { message, .. } => {
                // Use the hint row for the message when only three rows fit.
                let message_rows = if height == 3 && !message.trim().is_empty() {
                    1
                } else {
                    available.saturating_sub(1)
                };
                let body = wrap(&[Span::themed(message, theme, "text")], width);
                // Preserve intentional spacing when the whole body fits.
                let clipped = body.len() > message_rows;
                lines.extend(
                    body.into_iter()
                        .skip_while(|line| {
                            clipped && line.spans.iter().all(|span| span.text.trim().is_empty())
                        })
                        .take(message_rows),
                );
                lines.push(Line::themed(
                    if self.selected == 0 {
                        "› Yes    No"
                    } else {
                        "  Yes  › No"
                    },
                    theme,
                    "text",
                ));
            }
            UiRequest::Custom { lines: body, .. } => {
                let rows: Vec<_> = if let Some(transcript) = &self.transcript {
                    transcript
                        .iter()
                        .flat_map(|line| line.render(theme, width, options))
                        .collect()
                } else {
                    super::render::component_lines(body, theme, width)
                };
                let max = rows.len().saturating_sub(available);
                self.scroll_max.set(max);
                lines.extend(
                    rows.into_iter()
                        .skip(self.selected.min(max))
                        .take(available),
                );
            }
            UiRequest::Input { .. } if self.browser_sign_in_pending() => {
                lines.push(Line::themed("Signing in…", theme, "dim"));
            }
            UiRequest::Input { placeholder, .. } if self.editor.text.is_empty() => {
                lines.push(Line::themed(
                    placeholder.as_deref().unwrap_or(""),
                    theme,
                    "dim",
                ));
            }
            UiRequest::Input { .. } | UiRequest::Editor { .. } => {
                let content = wrap(
                    &[Span::themed(
                        self.visible(&self.editor.text).as_ref(),
                        theme,
                        "text",
                    )],
                    width,
                );
                let prefix = wrap(
                    &[Span::themed(
                        self.visible(&self.editor.text[..self.editor.cursor])
                            .as_ref(),
                        theme,
                        "text",
                    )],
                    width,
                );
                let start = prefix.len().saturating_sub(available);
                lines.extend(content.into_iter().skip(start).take(available));
            }
            _ => {}
        }
        let hint = match &self.request {
            UiRequest::Editor { .. } if pages > 1 => Cow::Owned(format!(
                "PgUp/PgDn ({}/{pages}) · Ctrl+S save · {} cancel · {} external editor",
                self.error_page.min(pages - 1) + 1,
                keys.hint("tui.select.cancel"),
                keys.hint("app.editor.external")
            )),
            UiRequest::Editor { .. } => Cow::Owned(format!(
                "Ctrl+S save · {} external editor · {} cancel",
                keys.hint("app.editor.external"),
                keys.hint("tui.select.cancel")
            )),
            UiRequest::Custom { actions, .. } => {
                let keys = actions
                    .iter()
                    .take(4)
                    .map(|action| {
                        format!(
                            "{} {}",
                            action.key,
                            action.label.as_deref().unwrap_or(&action.value)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(" · ");
                Cow::Owned(format!("{keys} · ↑/↓ scroll · Esc cancel"))
            }
            _ => Cow::Borrowed("Enter confirm · Esc cancel"),
        };
        if let Some(error) = &self.external_error {
            lines.extend(
                wrap(&[Span::themed(error, theme, "warning")], width)
                    .into_iter()
                    .take(1),
            );
        }
        let hint = if let Some(sign_in) = &self.browser_sign_in {
            if !sign_in.pending
                && let Some(copy) = keys.first_binding("app.message.copy")
                && let Some(heading) = lines.first_mut()
            {
                let binding = keys::binding_hint(Some(copy));
                let copy = format!("{binding} copy URL");
                let copying = sign_in.copy_job.is_some();
                let (feedback, role) = match (copying, sign_in.copy_result) {
                    (true, _) => (" · Copying…", "dim"),
                    (_, Some(BrowserUrlCopy::Copied)) => (" · Copied", "success"),
                    (_, Some(BrowserUrlCopy::TerminalRequested)) => (" · OSC 52 sent", "dim"),
                    (_, Some(BrowserUrlCopy::Failed)) => (" · Copy failed", "error"),
                    _ => ("", "dim"),
                };
                if text_width(self.heading()) + 3 + text_width(&copy) + text_width(feedback)
                    <= width
                {
                    heading.spans.push(Span::themed(" · ", theme, "dim"));
                } else {
                    heading.spans.clear();
                }
                if text_width(&copy) + text_width(feedback) <= width {
                    heading.spans.push(Span::themed(&copy, theme, "dim"));
                } else if text_width(&binding) + text_width(feedback) <= width {
                    heading.spans.push(Span::themed(&binding, theme, "dim"));
                }
                if !feedback.is_empty() {
                    if heading.spans.is_empty() {
                        let mut feedback = Cow::Borrowed(feedback.trim_start_matches(" · "));
                        if !copying && sign_in.copy_result == Some(BrowserUrlCopy::Failed) {
                            let mut retry = format!("✗ {binding}");
                            let needed = text_width(&retry);
                            if needed <= width {
                                if needed + text_width(" retry") <= width {
                                    retry.push_str(" retry");
                                }
                                feedback = Cow::Owned(retry);
                            }
                        }
                        heading.spans.push(Span::themed(feedback.as_ref(), theme, role));
                    } else {
                        heading.spans.push(Span::themed(feedback, theme, role));
                    }
                }
            }
            let cancel = keys.hint("tui.select.cancel");
            if sign_in.pending {
                Cow::Owned(format!("{cancel} cancel"))
            } else {
                let confirm = keys.hint("tui.select.confirm");
                let full = format!("{confirm} send · {cancel} cancel");
                if text_width(&full) > width && confirm == "Enter" {
                    let compact = format!("↵ send · {cancel} cancel");
                    if text_width(&compact) <= width {
                        Cow::Owned(compact)
                    } else {
                        let short = format!("↵ send  {cancel} cancel");
                        if text_width(&short) <= width {
                            Cow::Owned(short)
                        } else {
                            Cow::Owned(format!("↵ · {cancel} cancel"))
                        }
                    }
                } else {
                    Cow::Owned(full)
                }
            }
        } else {
            hint
        };
        lines.push(Line::themed(&hint, theme, "dim"));
        lines.truncate(height);
        lines
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn external_editor_shortcut_is_scoped_remappable_and_cancel_first() {
        let mut keys = Keys::default();
        let editor = Dialog::new(
            Uuid::new_v4(),
            UiRequest::Editor {
                title: "Edit".into(),
                initial_value: None,
                timeout: None,
            },
        );
        let input = Dialog::new(
            Uuid::new_v4(),
            UiRequest::Input {
                title: "Secret".into(),
                placeholder: None,
                initial_value: None,
                timeout: None,
            },
        );
        let ctrl_g = KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL);
        assert!(editor.external_editor_requested(ctrl_g, &keys));
        assert!(!input.external_editor_requested(ctrl_g, &keys));
        keys.set_test_binding("app.editor.external", "ctrl+e");
        assert!(!editor.external_editor_requested(ctrl_g, &keys));
        assert!(editor.external_editor_requested(
            KeyEvent::new(KeyCode::Char('e'), KeyModifiers::CONTROL),
            &keys
        ));
        let theme = Theme::load("dark", &[], std::path::Path::new("."), false, false).unwrap();
        let lines = editor.render(&theme, 100, 8, &keys);
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.text.contains("Ctrl+E external editor"))
        );
        keys.set_test_binding("app.editor.external", "escape");
        assert!(
            !editor
                .external_editor_requested(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE), &keys)
        );
    }

    #[test]
    fn external_editor_failure_and_oversize_keep_dialog_open_and_draft() {
        let keys = Keys::default();
        let mut dialog = Dialog::new(
            Uuid::new_v4(),
            UiRequest::Editor {
                title: "Edit".into(),
                initial_value: Some("original".into()),
                timeout: None,
            },
        );
        dialog.external_edit(|draft| {
            draft.replace("discarded".into());
            Err(Error::Config("editor failed".into()))
        });
        assert_eq!(dialog.editor.text, "original");
        assert!(
            dialog
                .external_error
                .as_deref()
                .unwrap()
                .contains("editor failed")
        );
        let theme = Theme::load("dark", &[], std::path::Path::new("."), false, false).unwrap();
        let lines = dialog.render(&theme, 100, 8, &keys);
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.text.contains("editor failed"))
        );
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.text.contains("external editor"))
        );
        dialog.external_edit(|draft| {
            draft.replace("x".repeat(1024 * 1024 + 1));
            Ok(())
        });
        assert_eq!(dialog.editor.text, "original");
        assert!(dialog.external_error.as_deref().unwrap().contains("1 MiB"));
        dialog.external_edit(|draft| {
            draft.replace("edited".into());
            Ok(())
        });
        assert!(dialog.external_error.is_none());
        assert_eq!(
            dialog.input(
                KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL),
                &keys
            ),
            Some(UiResponse::Text("edited".into()))
        );
        assert_eq!(
            dialog.input(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE), &keys),
            Some(UiResponse::Cancelled)
        );
    }
    #[test]
    fn single_line_paste_removes_line_breaks_and_bounds_expanded_tabs() {
        let mut dialog = Dialog::new(
            Uuid::new_v4(),
            UiRequest::Input {
                title: "Input".into(),
                initial_value: Some("start".into()),
                placeholder: None,
                timeout: None,
            },
        );
        dialog.paste("\r\n一\ntwo\rthree\tend");
        assert_eq!(dialog.editor.text, "start一twothree    end");
        let keys = Keys::default();
        assert!(matches!(
            dialog.input(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), &keys),
            Some(UiResponse::Text(text)) if text == "start一twothree    end"
        ));

        dialog.editor.replace("x".repeat(1024 * 1024 - 3));
        dialog.paste("\t");
        assert_eq!(dialog.editor.text.len(), 1024 * 1024 - 3);

        let mut multiline = Dialog::new(
            Uuid::new_v4(),
            UiRequest::Editor {
                title: "Edit".into(),
                initial_value: None,
                timeout: None,
            },
        );
        multiline.paste("a\r\nb\rc\nd\te");
        assert_eq!(multiline.editor.text, "a\nb\nc\nd    e");
    }

    #[test]
    fn editor_dialog_coalesces_typed_words_but_not_paste() {
        let keys = Keys::default();
        let mut dialog = Dialog::new(
            Uuid::new_v4(),
            UiRequest::Editor {
                title: "Edit".into(),
                initial_value: None,
                timeout: None,
            },
        );
        for character in "hello world".chars() {
            dialog.input(
                KeyEvent::new(KeyCode::Char(character), KeyModifiers::NONE),
                &keys,
            );
        }
        let undo = [
            KeyEvent::new(KeyCode::Char('-'), KeyModifiers::CONTROL),
            KeyEvent::new(KeyCode::Char('z'), KeyModifiers::CONTROL),
            KeyEvent::new(KeyCode::Char('z'), KeyModifiers::ALT),
        ]
        .into_iter()
        .find(|key| keys.matches("tui.editor.undo", *key))
        .unwrap();
        dialog.input(undo, &keys);
        assert_eq!(dialog.editor.text, "hello");
        dialog.paste(" pasted");
        dialog.input(undo, &keys);
        assert_eq!(dialog.editor.text, "hello");
        dialog.input(undo, &keys);
        assert_eq!(dialog.editor.text, "");
    }
    #[test]
    fn component_keys_reject_cancel_bindings_and_alias_collisions() {
        let request = |keys: &[&str]| UiRequest::Custom {
            title: "Component".into(),
            lines: vec![],
            actions: keys
                .iter()
                .map(|key| pi_rs::UiComponentAction {
                    key: (*key).into(),
                    value: "action".into(),
                    label: None,
                })
                .collect(),
            timeout: None,
        };
        assert!(Dialog::validate_keys(&request(&["ctrl+s", "enter"])).is_ok());
        assert!(Dialog::validate_keys(&request(&["escape"])).is_err());
        assert!(Dialog::validate_keys(&request(&["ctrl+shift+c"])).is_err());
        assert!(Dialog::validate_keys(&request(&["enter", "return"])).is_err());
    }

    #[test]
    fn an_unprompted_question_ignores_typing_and_needs_the_whole_text() {
        let keys = Keys::default();
        let theme = Theme::system();
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        let message = (0..40).map(|row| format!("line {row}\n")).collect::<String>();
        let mut dialog = Dialog::new(
            Uuid::new_v4(),
            UiRequest::Confirm { title: "Run".into(), message, timeout: None },
        )
        .unprompted();
        let rest = |dialog: &mut Dialog| {
            dialog.calm_since = std::time::Instant::now().checked_sub(CALM * 2);
        };
        for code in [KeyCode::Char('m'), KeyCode::Char('y'), KeyCode::Enter] {
            assert!(dialog.input(key(code), &keys).is_none());
        }
        rest(&mut dialog);
        assert!(dialog.input(key(KeyCode::Char('y')), &keys).is_none());
        dialog.render(&theme, 40, 12, &keys);
        assert!(dialog.input(key(KeyCode::Tab), &keys).is_none());
        let mut presses = 1;
        while dialog.input(key(KeyCode::Enter), &keys).is_none() {
            dialog.render(&theme, 40, 12, &keys);
            presses += 1;
            assert!(presses < 40);
        }
        assert!(presses > 3, "{presses}");
        // "No" is chosen when it appears.
        let mut dialog = Dialog::new(
            Uuid::new_v4(),
            UiRequest::Confirm { title: "Run".into(), message: "ls".into(), timeout: None },
        )
        .unprompted();
        rest(&mut dialog);
        assert!(matches!(
            dialog.input(key(KeyCode::Enter), &keys),
            Some(UiResponse::Confirmed(false))
        ));
    }

    #[test]
    fn custom_dialog_scroll_uses_configured_page_keys() {
        let mut keys = Keys::default();
        keys.set_test_binding("tui.select.pageUp", "alt+v");
        keys.set_test_binding("tui.select.pageDown", "ctrl+v");
        let request = |actions| UiRequest::Custom {
            title: "Component".into(),
            lines: (0..24)
                .map(|row| {
                    vec![pi_rs::UiComponentSpan {
                        text: format!("component row {row}"),
                        ..Default::default()
                    }]
                })
                .collect(),
            actions,
            timeout: None,
        };
        let mut dialog = Dialog::new(Uuid::new_v4(), request(vec![]));
        let theme = Theme::system();
        dialog.render(&theme, 80, 8, &keys);

        let down = keys::parse("ctrl+v").unwrap();
        let up = keys::parse("alt+v").unwrap();
        assert!(dialog.input(down, &keys).is_none());
        let lines = dialog.render(&theme, 80, 8, &keys);
        assert_eq!(lines[1].spans[0].text, "component row 8");
        for _ in 0..3 {
            assert!(dialog.input(down, &keys).is_none());
        }
        assert_eq!(dialog.selected, dialog.scroll_max.get());
        assert!(dialog.input(up, &keys).is_none());
        assert_eq!(dialog.selected, dialog.scroll_max.get() - 8);
        assert!(
            dialog
                .input(keys::parse("pagedown").unwrap(), &keys)
                .is_none()
        );
        assert_eq!(dialog.selected, dialog.scroll_max.get() - 8);

        let mut action_dialog = Dialog::new(
            Uuid::new_v4(),
            request(vec![pi_rs::UiComponentAction {
                key: "ctrl+v".into(),
                value: "extension action".into(),
                label: None,
            }]),
        );
        action_dialog.render(&theme, 80, 8, &keys);
        assert_eq!(
            action_dialog.input(down, &keys),
            Some(UiResponse::Text("extension action".into()))
        );
        assert_eq!(action_dialog.selected, 0);
    }

    #[test]
    fn error_headers_wrap_without_hiding_the_editor_cursor() {
        let mut dialog = Dialog::new(
            Uuid::new_v4(),
            UiRequest::Editor {
                title: "Edit setting".into(),
                initial_value: Some("first\nsecond".into()),
                timeout: None,
            },
        );
        dialog.set_error("Invalid value for this setting".into());
        let theme = Theme::load("dark", &[], std::path::Path::new("."), false, false).unwrap();
        let lines = dialog.render(&theme, 12, 8, &Keys::default());
        let (row, column) = dialog.cursor(12, 8).unwrap();
        assert!(row >= 2 && row < lines.len());
        assert_eq!(column, 6);
        assert!(lines.len() <= 8);
    }

    #[test]
    fn editor_pages_through_errors_without_changing_the_edit() {
        let mut dialog = Dialog::new(
            Uuid::new_v4(),
            UiRequest::Editor {
                title: "Edit setting".into(),
                initial_value: Some("pending edit".into()),
                timeout: None,
            },
        );
        let theme = Theme::load("dark", &[], std::path::Path::new("."), false, false).unwrap();
        let keys = Keys::default();
        let render = |dialog: &Dialog| {
            dialog
                .render(&theme, 60, 7, &keys)
                .into_iter()
                .map(|line| {
                    line.spans
                        .into_iter()
                        .map(|span| span.text)
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
        };
        dialog.set_error("first\nsecond\nthird\nfourth\nfifth".into());
        assert_eq!(render(&dialog)[0], "first");
        let last = dialog.input(KeyEvent::new(KeyCode::PageDown, KeyModifiers::NONE), &keys);
        assert!(last.is_none());
        let lines = render(&dialog);
        assert!(lines.iter().any(|line| line == "fifth"));
        assert!(lines.last().unwrap().contains("2/2"));
        let (row, _) = dialog.cursor(60, 7).unwrap();
        assert_eq!(lines[row], "pending edit");
        dialog.input(KeyEvent::new(KeyCode::PageUp, KeyModifiers::NONE), &keys);
        assert_eq!(render(&dialog)[0], "first");
        dialog.input(KeyEvent::new(KeyCode::PageDown, KeyModifiers::NONE), &keys);
        dialog.set_error("new error".into());
        assert_eq!(render(&dialog)[0], "new error");
        assert!(matches!(
            dialog.input(KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL), &keys),
            Some(UiResponse::Text(text)) if text == "pending edit"
        ));
    }

    #[test]
    fn mcp_manager_refresh_preserves_selected_server_key() {
        let list = |options: &[&str]| UiRequest::Select {
            title: "MCP servers".into(),
            options: options.iter().map(|option| (*option).into()).collect(),
            timeout: None,
        };
        let id = Uuid::new_v4();
        let request = list(&["a · connected", "b · connecting"]);
        let mut dialog = Dialog::new(id, request.clone());
        dialog.update_manager(request, vec!["a".into(), "b".into()]);
        let keys = Keys::default();
        dialog.input(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE), &keys);

        dialog.update_manager(
            list(&["b · failed", "a · connected"]),
            vec!["b".into(), "a".into()],
        );
        assert_eq!(dialog.id, id);
        assert_eq!(
            dialog.input(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), &keys),
            Some(UiResponse::Text("b".into()))
        );
    }

    #[test]
    fn dialogs_accept_selection_text_multiline_and_cancellation() {
        let keys = Keys::default();
        let mut select = Dialog::new(
            Uuid::new_v4(),
            UiRequest::Select {
                title: "Select".into(),
                options: vec!["one".into(), "two".into()],
                timeout: None,
            },
        );
        select.input(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE), &keys);
        assert_eq!(
            select.input(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), &keys),
            Some(UiResponse::Text("two".into()))
        );
        let mut editor = Dialog::new(
            Uuid::new_v4(),
            UiRequest::Editor {
                title: "Edit".into(),
                initial_value: Some("first".into()),
                timeout: None,
            },
        );
        editor.input(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), &keys);
        editor.paste("second");
        assert_eq!(
            editor.input(
                KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL),
                &keys
            ),
            Some(UiResponse::Text("first\nsecond".into()))
        );
        assert_eq!(
            editor.input(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE), &keys),
            Some(UiResponse::Cancelled)
        );
    }
}
