//! Styled, terminal-safe transcript rendering shared by all themes.
use std::borrow::Cow;
use std::io::Write;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, LazyLock};

use crossterm::{
    queue,
    style::{
        Attribute, Color, Print, ResetColor, SetAttribute, SetBackgroundColor, SetForegroundColor,
    },
};
use pulldown_cmark::{Alignment, CodeBlockKind, Event, Options, Parser, Tag, TagEnd};
use syntect::{
    easy::HighlightLines,
    highlighting::{Color as SyntaxColor, StyleModifier, Theme as SyntaxTheme, ThemeItem},
    parsing::SyntaxSet,
};
use unicode_segmentation::{GraphemeCursor, GraphemeIncomplete, UnicodeSegmentation};
#[cfg(test)]
use unicode_width::UnicodeWidthStr;

use crate::backend::TranscriptMarkdownKind;

use super::{
    cell_width::{grapheme_width, text_width},
    color::ColorMode,
    markdown_spaces::{include_line_indent, paragraph_gap_blank_rows, strip_html_comments},
    theme::Theme,
};

mod streaming_markdown;
pub(crate) use streaming_markdown::StreamingMarkdownCache;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    pub text: String,
    // Search-only text may retain U+0085; `text` is always terminal-safe.
    search_text: Option<String>,
    base_text: bool,
    thinking_link: bool,
    pub color: Color,
    pub background: Option<Color>,
    pub bold: bool,
    pub dim: bool,
    pub italic: bool,
    pub underline: bool,
    pub inverse: bool,
    pub strikethrough: bool,
    blink: bool,
    hidden: bool,
    pub(super) ansi_fg: bool,
    pub(super) ansi_bg: bool,
    pub hyperlink: Option<Arc<str>>,
    osc8: Option<Arc<Osc8>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Osc8 {
    params: String,
    terminator: &'static str,
}
impl Span {
    pub(super) fn new(text: impl Into<String>, color: Color) -> Self {
        let text = text.into();
        let search_text = text.contains('\u{85}').then(|| clean_for_search(&text));
        Self {
            text: clean(&text),
            search_text,
            base_text: false,
            thinking_link: false,
            color,
            background: None,
            bold: false,
            dim: false,
            italic: false,
            underline: false,
            inverse: false,
            strikethrough: false,
            blink: false,
            hidden: false,
            ansi_fg: false,
            ansi_bg: false,
            hyperlink: None,
            osc8: None,
        }
    }
    pub(super) fn searchable(&self) -> &str {
        self.search_text.as_deref().unwrap_or(&self.text)
    }
    fn set_source(&mut self, text: &str) {
        self.text = clean(text);
        self.search_text = text.contains('\u{85}').then(|| clean_for_search(text));
    }
    fn search_slice(&self, range: Range<usize>) -> Option<String> {
        let raw = self.search_text.as_ref()?;
        let boundary = |target: usize| {
            if target == self.text.len() {
                return raw.len();
            }
            if target == 0 {
                return 0;
            }
            let mut visible = 0;
            for (offset, character) in raw.char_indices() {
                if visible == target && character != '\u{85}' {
                    return offset;
                }
                if character != '\u{85}' {
                    visible += character.len_utf8();
                }
            }
            raw.len()
        };
        let result = &raw[boundary(range.start)..boundary(range.end)];
        result.contains('\u{85}').then(|| result.to_owned())
    }
    fn fragment(&self, text: String, search_text: Option<String>) -> Self {
        Self {
            text,
            search_text,
            base_text: self.base_text,
            thinking_link: self.thinking_link,
            color: self.color,
            background: self.background,
            bold: self.bold,
            dim: self.dim,
            italic: self.italic,
            underline: self.underline,
            inverse: self.inverse,
            strikethrough: self.strikethrough,
            blink: self.blink,
            hidden: self.hidden,
            ansi_fg: self.ansi_fg,
            ansi_bg: self.ansi_bg,
            hyperlink: self.hyperlink.clone(),
            osc8: self.osc8.clone(),
        }
    }

    pub(super) fn themed(text: impl Into<String>, theme: &Theme, role: &str) -> Self {
        let mut span = Self::new(text, theme.color(role));
        span.base_text = role == "text";
        span.dim = theme.is_dim(role);
        span
    }
}
#[derive(Clone, Debug, Default)]
pub struct Line {
    pub spans: Vec<Span>,
    pub background: Option<Color>,
    pub image: Option<super::images::Placement>,
    // Carried only by live preview rows until the frontend flushes their frame.
    pub(crate) edit_preview_frame: Option<uuid::Uuid>,
}
impl Line {
    pub fn plain(text: &str, color: Color) -> Self {
        Self {
            spans: vec![Span::new(text, color)],
            background: None,
            image: None,
            edit_preview_frame: None,
        }
    }
    pub fn themed(text: &str, theme: &Theme, role: &str) -> Self {
        Self {
            spans: vec![Span::themed(text, theme, role)],
            background: None,
            image: None,
            edit_preview_frame: None,
        }
    }
    pub fn style_bytes(&mut self, bytes: Range<usize>, style: impl Fn(&mut Span)) {
        let mut offset = 0;
        self.spans = std::mem::take(&mut self.spans)
            .into_iter()
            .flat_map(|span| {
                let start = bytes.start.saturating_sub(offset);
                let end = bytes.end.saturating_sub(offset).min(span.text.len());
                offset += span.text.len();
                if start >= end {
                    return vec![span];
                }
                let mut pieces = Vec::with_capacity(3);
                for (range, matched) in [
                    (0..start, false),
                    (start..end, true),
                    (end..span.text.len(), false),
                ] {
                    if !range.is_empty() {
                        let mut piece = Span {
                            text: span.text[range.clone()].into(),
                            search_text: span.search_slice(range),
                            ..span.clone()
                        };
                        if matched {
                            style(&mut piece);
                        }
                        pieces.push(piece);
                    }
                }
                pieces
            })
            .collect();
    }

    pub fn mark_cursor(&mut self, column: usize) {
        let mut used = 0;
        let cursor = DisplayGraphemes::new(&self.spans).find_map(|(bytes, cells)| {
            used += cells;
            (column < used).then_some(bytes)
        });
        if let Some(bytes) = cursor {
            self.style_bytes(bytes, |span| span.inverse = !span.inverse);
        } else {
            if column > used {
                self.spans
                    .push(Span::new(" ".repeat(column - used), Color::Reset));
            }
            self.spans.push(Span {
                inverse: true,
                ..Span::new(" ", Color::Reset)
            });
        }
    }

    pub(crate) fn link_ranges(&self, width: usize) -> Vec<(Range<usize>, Arc<str>)> {
        if !self.spans.iter().any(|span| span.hyperlink.is_some()) {
            return Vec::new();
        }
        let mut glyphs = StyledGraphemes::new(&self.spans);
        let mut links: Vec<(Range<usize>, Arc<str>)> = Vec::new();
        let mut columns = 0..0;
        for span in &self.spans {
            for (_, cells) in glyphs.pieces(&span.text) {
                if let Some(cells) = cells {
                    columns = columns.end..columns.end + cells;
                    if columns.end > width {
                        return links;
                    }
                }
                let Some(url) = span.hyperlink.as_ref().filter(|url| !url.starts_with('-')) else {
                    continue;
                };
                if columns.is_empty() {
                    continue;
                }
                if let Some((range, previous)) = links.last_mut() {
                    // A split glyph can occupy only one target range.
                    if range.end > columns.start {
                        continue;
                    }
                    if range.end == columns.start && previous == url {
                        range.end = columns.end;
                        continue;
                    }
                }
                links.push((columns.clone(), url.clone()));
            }
        }
        links
    }

    pub fn draw(&self, out: &mut impl Write, width: usize, mode: ColorMode) -> std::io::Result<()> {
        let background = mode.encode(self.background.unwrap_or(Color::Reset));
        queue!(
            out,
            SetAttribute(Attribute::Reset),
            SetBackgroundColor(background)
        )?;
        let (mut remaining, used) = simple_draw_extent(&self.spans, width).unwrap_or_else(|| {
            let mut used = 0;
            let mut end = 0;
            for (bytes, cells) in DisplayGraphemes::new(&self.spans) {
                if used + cells > width {
                    break;
                }
                used += cells;
                end = bytes.end;
            }
            (end, used)
        });
        let mut active_link: Option<(&Arc<str>, Option<&Arc<Osc8>>)> = None;
        for span in &self.spans {
            if remaining == 0 && !span.text.is_empty() {
                break;
            }
            let len = remaining.min(span.text.len());
            remaining -= len;
            let link = span.hyperlink.as_ref().map(|url| (url, span.osc8.as_ref()));
            if link != active_link {
                if let Some((_, metadata)) = active_link {
                    let terminator = metadata.map_or("\x1b\\", |meta| meta.terminator);
                    queue!(out, Print("\x1b]8;;"), Print(terminator))?;
                }
                if let Some((url, metadata)) = link {
                    let params = metadata.map_or("", |meta| meta.params.as_str());
                    let terminator = metadata.map_or("\x1b\\", |meta| meta.terminator);
                    queue!(
                        out,
                        Print("\x1b]8;"),
                        Print(params),
                        Print(";"),
                        Print(url),
                        Print(terminator)
                    )?;
                }
                active_link = link;
            }
            queue!(
                out,
                SetForegroundColor(if span.ansi_fg {
                    span.color
                } else {
                    mode.encode(span.color)
                }),
                SetBackgroundColor(span.background.map_or(background, |color| {
                    if span.ansi_bg {
                        color
                    } else {
                        mode.encode(color)
                    }
                })),
                SetAttribute(Attribute::NormalIntensity),
                SetAttribute(if span.bold {
                    Attribute::Bold
                } else {
                    Attribute::NormalIntensity
                }),
                SetAttribute(if span.dim {
                    Attribute::Dim
                } else if span.bold {
                    Attribute::Bold
                } else {
                    Attribute::NormalIntensity
                }),
                SetAttribute(if span.italic {
                    Attribute::Italic
                } else {
                    Attribute::NoItalic
                }),
                SetAttribute(if span.inverse {
                    Attribute::Reverse
                } else {
                    Attribute::NoReverse
                }),
                SetAttribute(if span.underline {
                    Attribute::Underlined
                } else {
                    Attribute::NoUnderline
                }),
                SetAttribute(if span.strikethrough {
                    Attribute::CrossedOut
                } else {
                    Attribute::NotCrossedOut
                })
            )?;
            if span.blink {
                queue!(out, SetAttribute(Attribute::SlowBlink))?;
            }
            if span.hidden {
                queue!(out, SetAttribute(Attribute::Hidden))?;
            }
            queue!(out, Print(&span.text[..len]))?;
            if span.blink {
                queue!(out, SetAttribute(Attribute::NoBlink))?;
            }
            if span.hidden {
                queue!(out, SetAttribute(Attribute::NoHidden))?;
            }
        }
        if let Some((_, metadata)) = active_link {
            let terminator = metadata.map_or("\x1b\\", |meta| meta.terminator);
            queue!(out, Print("\x1b]8;;"), Print(terminator))?;
        }
        queue!(
            out,
            SetAttribute(Attribute::Reset),
            SetBackgroundColor(background),
            Print(" ".repeat(width.saturating_sub(used))),
            ResetColor
        )
    }
}

#[derive(Clone)]
pub enum ToolPart {
    Text(String),
    Warning(String),
    TruncationNotice(String),
    AuthorizedEdit {
        path: String,
        shell: pi_rs::ToolRenderShell,
    },
    EditPreview {
        text: String,
        is_error: bool,
        omitted: bool,
        awaiting_frame: Option<uuid::Uuid>,
        diff_sha256: Option<String>,
    },
    EditExecution {
        diff_sha256: String,
        display_diff_sha256: String,
        equivalent_patch_sha256: Option<String>,
    },
    EditPatch(String),
    /// A `!` or `!!` command typed by the user, which previews more than a tool call.
    UserShell,
    Image(std::sync::Arc<super::images::InlineAttachment>),
}

#[derive(Clone)]
pub enum SummaryKind {
    Compaction { tokens_before: u64 },
    Branch,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CustomEntryPresentation {
    Pending,
    Included,
    Omitted,
}

#[derive(Clone)]
pub struct TranscriptMarkdown {
    pub original: String,
    pub record: Option<(u64, Option<String>)>,
    pub rendering: Option<(usize, Option<String>)>,
}

impl From<String> for TranscriptMarkdown {
    fn from(original: String) -> Self {
        Self {
            original,
            record: None,
            rendering: None,
        }
    }
}

impl From<&str> for TranscriptMarkdown {
    fn from(original: &str) -> Self {
        original.to_owned().into()
    }
}

impl TranscriptMarkdown {
    pub fn from_record(original: String, record: &pi_rs::Record) -> Self {
        Self {
            record: Some((record.id, record.timestamp.clone())),
            ..original.into()
        }
    }

    fn at_width(&self, width: usize) -> &str {
        match &self.rendering {
            Some((rendered_width, Some(text))) if *rendered_width == width => text,
            _ => &self.original,
        }
    }

    pub fn attempted(&self, width: usize) -> bool {
        self.rendering
            .as_ref()
            .is_some_and(|(rendered_width, _)| *rendered_width == width)
    }
}

#[derive(Clone)]
pub enum Entry {
    Notice(String),
    TranscriptNotice {
        kind: crate::config::NoticeKind,
        text: String,
    },
    CacheWarm {
        cost: Option<f64>,
        note: Option<String>,
    },
    Changelog(crate::changelog::Notice),
    PackageUpdates(Vec<String>),
    Status(String),
    Warning(String),
    User(TranscriptMarkdown),
    Skill {
        text: String,
        user: Option<TranscriptMarkdown>,
        expanded: Option<bool>,
    },
    Assistant(TranscriptMarkdown),
    Thinking {
        text: TranscriptMarkdown,
        expanded: Option<bool>,
    },
    CustomMessage {
        id: u64,
        custom_type: String,
        text: TranscriptMarkdown,
        images: Vec<std::sync::Arc<super::images::InlineAttachment>>,
        rendered: Option<pi_rs::RenderedCustomMessage>,
    },
    CustomRecord {
        id: u64,
        custom_type: String,
        presentation: CustomEntryPresentation,
        rendered: Option<pi_rs::RenderedExtensionContent>,
    },
    Summary {
        id: u64,
        kind: SummaryKind,
        text: String,
        expanded: Option<bool>,
    },
    Image(std::sync::Arc<super::images::InlineAttachment>),
    Tool {
        id: String,
        call_id: Option<String>,
        name: String,
        arguments: String,
        output: String,
        failed: bool,
        finished: bool,
        parts: Vec<ToolPart>,
        numbered_diff: Option<String>,
        render_records: Option<crate::backend::ToolRenderRecords>,
        render_call_id: Option<String>,
        rendered: Option<std::sync::Arc<pi_rs::RenderedTool>>,
    },
}
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct TranscriptOptions<'a> {
    pub notices: crate::config::NoticeSettings,
    pub inline_images: Option<(super::images::Protocol, usize)>,
    pub padding: usize,
    pub mermaid: super::mermaid::Mermaid,
    pub code_block_indent: Option<&'a str>,
    pub hyperlinks: bool,
    pub link_cwd: Option<&'a Path>,
    pub show_link_urls: bool,
    pub hidden_thinking_label: Option<&'a str>,
    pub expand_key: Option<crossterm::event::KeyEvent>,
    pub edit_preview_height: Option<usize>,
    /// Source lines of fallback tool output shown while collapsed.
    /// `None` selects the default of 5.
    pub collapsed_lines: Option<usize>,
}

impl Entry {
    pub fn has_inline_images(&self, expand_tools: bool) -> bool {
        match self {
            Self::Image(image) => image.is_renderable(),
            Self::CustomMessage { images, .. } => images.iter().any(|image| image.is_renderable()),
            Self::Tool {
                parts, rendered, ..
            } if expand_tools || rendered.as_ref().is_some_and(|tool| tool.result.is_some()) =>
            {
                parts
                    .iter()
                    .any(|part| matches!(part, ToolPart::Image(image) if image.is_renderable()))
            }
            _ => false,
        }
    }

    #[cfg(test)]
    pub fn user(text: String) -> Self {
        Self::user_markdown(text.into())
    }

    pub fn user_markdown(markdown: TranscriptMarkdown) -> Self {
        if let Some((_, _, message)) = crate::resources::skill_invocation(&markdown.original) {
            let user = message.map(|message| TranscriptMarkdown {
                record: markdown.record,
                ..message.into()
            });
            Self::Skill {
                text: markdown.original,
                user,
                expanded: None,
            }
        } else {
            Self::User(markdown)
        }
    }

    pub fn markdown(
        &self,
        show_thinking: bool,
    ) -> Option<(TranscriptMarkdownKind, &TranscriptMarkdown)> {
        use TranscriptMarkdownKind::{Assistant, AssistantThinking, Custom, User};
        match self {
            Self::User(text) => Some((User, text)),
            Self::Skill {
                user: Some(text), ..
            } => Some((User, text)),
            Self::Assistant(text) => Some((Assistant, text)),
            Self::Thinking { text, expanded } if expanded.unwrap_or(show_thinking) => {
                Some((AssistantThinking, text))
            }
            Self::CustomMessage {
                text,
                rendered: None,
                ..
            } => Some((Custom, text)),
            _ => None,
        }
    }

    pub fn markdown_mut(&mut self) -> Option<&mut TranscriptMarkdown> {
        match self {
            Self::User(text)
            | Self::Assistant(text)
            | Self::Thinking { text, .. }
            | Self::CustomMessage { text, .. } => Some(text),
            Self::Skill { user, .. } => user.as_mut(),
            _ => None,
        }
    }

    pub fn render(
        &self,
        theme: &Theme,
        width: usize,
        expand_tools: bool,
        show_thinking: bool,
        options: TranscriptOptions<'_>,
    ) -> Vec<Line> {
        self.render_with_markdown_cache(theme, width, expand_tools, show_thinking, options, None)
    }

    pub(crate) fn render_streaming(
        &self,
        theme: &Theme,
        width: usize,
        show_thinking: bool,
        options: TranscriptOptions<'_>,
        cache: &mut StreamingMarkdownCache,
    ) -> Vec<Line> {
        self.render_with_markdown_cache(theme, width, false, show_thinking, options, Some(cache))
    }

    fn render_with_markdown_cache(
        &self,
        theme: &Theme,
        width: usize,
        expand_tools: bool,
        show_thinking: bool,
        options: TranscriptOptions<'_>,
        cache: Option<&mut StreamingMarkdownCache>,
    ) -> Vec<Line> {
        let padding = options.padding.min(width.saturating_sub(1) / 2);
        let inner = width.saturating_sub(2 * padding).max(1);
        let mut lines = match self {
            Self::Notice(text) => return wrap(&[Span::themed(text, theme, "muted")], width),
            Self::TranscriptNotice { kind, text } => {
                if !options.notices.shows(*kind) {
                    return Vec::new();
                }
                let role = if *kind == crate::config::NoticeKind::CacheWarming {
                    "muted"
                } else {
                    "warning"
                };
                return wrap(&[Span::themed(text, theme, role)], width);
            }
            Self::PackageUpdates(packages) => {
                let pad = usize::from(width >= 3);
                let inner = width.saturating_sub(pad * 2).max(1);
                let border = Line::themed(&"─".repeat(width.max(1)), theme, "warning");
                let mut title = Span::themed("Package Updates Available", theme, "warning");
                title.bold = true;
                let mut lines = vec![Line::default(), border.clone()];
                let mut body = wrap_words(&[title], inner);
                body.extend(wrap_words(
                    &[
                        Span::themed("Package updates are available. Run ", theme, "muted"),
                        Span::themed("pi update --extensions", theme, "accent"),
                    ],
                    inner,
                ));
                body.extend(wrap_words(&[Span::themed("Packages:", theme, "muted")], inner));
                for name in packages {
                    body.extend(wrap_words(&[Span::themed(format!("- {name}"), theme, "text")], inner));
                }
                if pad != 0 {
                    for line in &mut body {
                        line.spans.insert(0, Span::new(" ", Color::Reset));
                    }
                }
                lines.extend(body);
                lines.push(border);
                return lines;
            }
            Self::CacheWarm { cost, note } => {
                if !options
                    .notices
                    .shows(crate::config::NoticeKind::CacheWarming)
                {
                    return Vec::new();
                }
                let text = crate::cache_stats::format_warm_notice(*cost, note.as_deref());
                let text = crate::interactive::plain_notice_text(&text);
                let inset = usize::from(width >= 3);
                let mut lines = vec![Line::default()];
                let mut notice = wrap_words(&[Span::themed(&text, theme, "dim")], width - 2 * inset);
                if inset != 0 {
                    for line in &mut notice {
                        line.spans.insert(0, Span::new(" ", Color::Reset));
                    }
                }
                lines.extend(notice);
                return lines;
            }
            Self::Changelog(notice) => {
                let border = Line::themed(&"─".repeat(inner), theme, "border");
                let mut lines = vec![Line::default(), border.clone()];
                match notice {
                    crate::changelog::Notice::Full(body)
                    | crate::changelog::Notice::ExtensionsFull(body) => {
                        let title = match notice {
                            crate::changelog::Notice::Full(_) => "What's New",
                            _ => "Extension Updates",
                        };
                        let mut title = Span::themed(title, theme, "accent");
                        title.bold = true;
                        lines.extend(wrap(&[title], inner));
                        lines.push(Line::default());
                        lines.extend(transcript_markdown(body, theme, inner, options, false));
                        lines.push(Line::default());
                    }
                    crate::changelog::Notice::ExtensionsCondensed(updates) => {
                        for update in updates {
                            lines.extend(wrap(&[Span::themed(update, theme, "text")], inner));
                        }
                    }
                    crate::changelog::Notice::Condensed(version) => {
                        let mut command = Span::themed("/changelog", theme, "text");
                        command.bold = true;
                        lines.extend(wrap(
                            &[
                                Span::themed(format!("Updated to v{version}. Use "), theme, "text"),
                                command,
                                Span::themed(" to view full changelog.", theme, "text"),
                            ],
                            inner,
                        ));
                    }
                }
                lines.push(border);
                lines
            }
            Self::Status(text) => {
                let mut lines = vec![Line::default()];
                let inset = usize::from(width >= 3);
                lines.extend(wrap(&[Span::themed(text, theme, "dim")], width - 2 * inset));
                if inset != 0 {
                    for line in &mut lines[1..] {
                        line.spans.insert(0, Span::themed(" ", theme, "dim"));
                    }
                }
                return lines;
            }
            Self::Warning(text) => {
                return wrap(&[Span::themed(text, theme, "warning")], width);
            }
            Self::User(text) => user_lines(text.at_width(inner), theme, inner, options),
            Self::Skill {
                text,
                user,
                expanded,
            } => {
                let (name, body, _) =
                    crate::resources::skill_invocation(text).expect("skill invocation");

                let mut label = Span::themed("[skill]", theme, "customMessageLabel");
                label.bold = true;
                let color = theme.color("customMessageText");
                let mut lines = vec![Line::default()];
                if expanded.unwrap_or(expand_tools) {
                    lines.extend(wrap(&[label], inner));
                    let markdown = format!("**{name}**\n\n{body}");
                    let mut body = transcript_markdown(&markdown, theme, inner, options, false);
                    for span in body.iter_mut().flat_map(|line| &mut line.spans) {
                        if span.color == theme.color("text") && !span.dim {
                            span.color = color;
                            span.dim = theme.is_dim("customMessageText");
                        }
                    }
                    lines.extend(body);
                } else {
                    let mut title = vec![
                        label,
                        Span::themed(format!(" {name}"), theme, "customMessageText"),
                    ];
                    if options.expand_key.is_some() {
                        let key = super::keys::binding_hint(options.expand_key);
                        title.push(Span::themed(format!(" ({key} to expand)"), theme, "dim"));
                    }
                    lines.extend(wrap(&title, inner));
                }
                lines.push(Line::default());
                for line in &mut lines {
                    line.background = Some(theme.color("customMessageBg"));
                }
                lines.push(Line::default());
                if let Some(message) = user {
                    lines.extend(user_lines(message.at_width(inner), theme, inner, options));
                }
                lines
            }
            Self::Assistant(text) => {
                let mut lines = message_markdown(text, theme, inner, options, cache);
                lines.push(Line::default());
                lines
            }
            Self::CustomRecord { rendered: None, .. } => return Vec::new(),
            Self::CustomRecord {
                rendered: Some(rendered),
                ..
            } => {
                let mut lines = vec![Line::default()];
                lines.extend(extension_rows(rendered, theme, width));
                return lines;
            }
            Self::CustomMessage {
                custom_type,
                text,
                images,
                rendered,
                ..
            } => {
                let mut lines = vec![Line::default()];
                if let Some(rendered) = rendered {
                    lines.extend(extension_rows(rendered, theme, width));
                } else {
                    let mut label =
                        Span::themed(format!("[{custom_type}]"), theme, "customMessageLabel");
                    label.bold = true;
                    lines.extend(wrap(&[label], inner));
                    lines.push(Line::default());
                    let mut body =
                        transcript_markdown(text.at_width(inner), theme, inner, options, false);
                    custom_message_base_style(&mut body, theme);
                    lines.extend(body);
                    lines.push(Line::default());
                    for line in &mut lines {
                        line.background = Some(theme.color("customMessageBg"));
                    }
                    lines.push(Line::default());
                }
                if let Some((protocol, limit)) = options.inline_images {
                    lines.extend(
                        images
                            .iter()
                            .filter_map(|image| image.lines(width, limit, padding, protocol))
                            .flatten(),
                    );
                }
                if rendered.is_some() {
                    return lines;
                }
                lines
            }
            Self::Summary {
                kind,
                text,
                expanded,
                ..
            } => {
                let (label, title) = match kind {
                    SummaryKind::Compaction { tokens_before } => {
                        let mut count = tokens_before.to_string();
                        let mut offset = count.len();
                        while offset > 3 {
                            offset -= 3;
                            count.insert(offset, ',');
                        }
                        ("[compaction]", format!("Compacted from {count} tokens"))
                    }
                    SummaryKind::Branch => ("[branch]", "Branch summary".into()),
                };
                let color = theme.color("customMessageText");
                let mut heading = Span::themed(label, theme, "customMessageLabel");
                heading.bold = true;
                let mut lines = vec![Line::default()];
                lines.extend(wrap(&[heading], inner));
                lines.push(Line::default());
                if expanded.unwrap_or(expand_tools) {
                    let markdown = format!("**{title}**\n\n{text}");
                    let mut body = transcript_markdown(&markdown, theme, inner, options, false);
                    for span in body.iter_mut().flat_map(|line| &mut line.spans) {
                        if span.color == theme.color("text") && !span.dim {
                            span.color = color;
                            span.dim = theme.is_dim("customMessageText");
                        }
                    }
                    lines.extend(body);
                } else {
                    let mut hint = vec![Span::themed(title, theme, "customMessageText")];
                    if options.expand_key.is_some() {
                        hint.extend([
                            Span::themed(" (", theme, "customMessageText"),
                            Span::themed(
                                super::keys::binding_hint(options.expand_key),
                                theme,
                                "dim",
                            ),
                            Span::themed(" to expand)", theme, "customMessageText"),
                        ]);
                    }
                    lines.extend(wrap(&hint, inner));
                }
                lines.push(Line::default());
                for line in &mut lines {
                    line.background = Some(theme.color("customMessageBg"));
                }
                lines.push(Line::default());
                lines
            }
            Self::Image(image) => {
                return options
                    .inline_images
                    .and_then(|(protocol, limit)| image.lines(width, limit, padding, protocol))
                    .unwrap_or_default();
            }
            Self::Thinking { text, expanded } => {
                if text
                    .original
                    .trim_matches(crate::resources::is_prompt_space)
                    .is_empty()
                {
                    if let Some(cache) = cache {
                        cache.clear();
                    }
                    return vec![];
                }
                let mut lines = if !expanded.unwrap_or(show_thinking) {
                    if let Some(cache) = cache {
                        cache.clear();
                    }
                    let label = options.hidden_thinking_label.unwrap_or("Thinking...");
                    if label
                        .trim_matches(|ch: char| ch.is_whitespace() || ch == '\u{feff}')
                        .is_empty()
                    {
                        return Vec::new();
                    }
                    let mut span = Span::themed(label, theme, "thinkingText");
                    span.italic = true;
                    wrap_bounded(&[span], inner, 16)
                } else {
                    // Pi renders thinking as Markdown, but deliberately excludes it
                    // from the Mermaid transformer. Only default text inherits the
                    // thinking style; explicit Markdown roles keep their colors.
                    let mut lines = message_markdown(
                        text,
                        theme,
                        inner,
                        TranscriptOptions {
                            mermaid: super::mermaid::Mermaid::Off,
                            ..options
                        },
                        cache,
                    );
                    for span in lines.iter_mut().flat_map(|line| &mut line.spans) {
                        if span.base_text {
                            span.color = theme.color("thinkingText");
                            span.dim = theme.is_dim("thinkingText");
                            span.italic = true;
                        } else if span.thinking_link {
                            span.italic = true;
                        }
                    }
                    lines
                };
                lines.push(Line::default());
                lines
            }
            Self::Tool {
                name,
                arguments,
                output,
                failed,
                finished,
                parts,
                numbered_diff,
                rendered,
                ..
            } => {
                // Shell output may contain terminal escape sequences, including
                // partial sequences while a command is still streaming. Treat
                // them as data, never as transcript styling.
                let shell_output = matches!(name.as_str(), "bash" | "bash (excluded)")
                    .then(|| strip_shell_ansi(output));
                let output = shell_output.as_deref().unwrap_or(output);
                let preview = parts.iter().find_map(|part| match part {
                    ToolPart::EditPreview {
                        text,
                        is_error,
                        omitted,
                        awaiting_frame,
                        ..
                    } => Some((text, *is_error, *omitted, *awaiting_frame)),
                    _ => None,
                });
                let preview_height = preview
                    .filter(|(_, _, _, frame)| !*finished && frame.is_some())
                    .and(options.edit_preview_height);
                let role = if let Some((_, is_error, omitted, _)) = preview.filter(|_| !*finished) {
                    if omitted {
                        "toolPendingBg"
                    } else if is_error {
                        "toolErrorBg"
                    } else {
                        "toolSuccessBg"
                    }
                } else if *failed {
                    "toolErrorBg"
                } else if *finished {
                    "toolSuccessBg"
                } else {
                    "toolPendingBg"
                };
                let authorized_edit = parts.iter().find_map(|part| match part {
                    ToolPart::AuthorizedEdit { path, shell } => Some((path.as_str(), *shell)),
                    _ => None,
                });
                let shell = rendered
                    .as_ref()
                    .map(|rendered| rendered.shell)
                    .or_else(|| authorized_edit.map(|(_, shell)| shell));
                let self_framed = shell == Some(pi_rs::ToolRenderShell::SelfFramed);
                let inner = if self_framed { width.max(1) } else { inner };
                let padding = if self_framed { 0 } else { padding };
                let arguments = serde_json::from_str::<serde_json::Value>(arguments).ok();
                let edit_path = authorized_edit.map(|(path, _)| path);
                let detail = edit_path
                    .or_else(|| {
                        arguments
                            .as_ref()
                            .and_then(|value| {
                                value
                                    .get("summary")
                                    .or_else(|| value.get("path"))
                                    .or_else(|| value.get("command"))
                                    .or_else(|| value.get("pattern"))
                            })
                            .and_then(serde_json::Value::as_str)
                    })
                    .unwrap_or("");
                let mut title = Span::themed(format!("{name} {detail}"), theme, "toolTitle");
                title.bold = true;
                let has_text = |row: &Line| {
                    row.spans
                        .iter()
                        .any(|span| text_width(span.text.trim()) > 0)
                };
                let custom_call = rendered
                    .as_ref()
                    .and_then(|rendered| rendered.call.as_ref())
                    .and_then(|call| {
                        let mut rows = extension_rows(call, theme, inner);
                        if let Some(height) = preview_height {
                            // Fall back to the standard heading when the custom rows are blank.
                            let start = rows.iter().position(has_text)?;
                            let limit = height.saturating_sub(2).max(1).min(height);
                            if rows.len() > limit {
                                rows.drain(..start);
                                rows.truncate(limit);
                            }
                        }
                        Some(rows)
                    });
                let has_custom_call = custom_call.is_some();
                let mut lines = match custom_call {
                    Some(rows) => rows,
                    None if numbered_diff.is_some() || preview.is_some() => {
                        let mut tool = Span::themed(name, theme, "toolTitle");
                        tool.bold = true;
                        let path = edit_path
                            .or_else(|| {
                                arguments
                                    .as_ref()
                                    .and_then(|args| args.get("file_path"))
                                    .and_then(serde_json::Value::as_str)
                            })
                            .unwrap_or(detail);
                        let path = Span::themed(format!(" {path}"), theme, "accent");
                        let mut heading = [tool, path];
                        let mut heading_rows = wrap(&heading, inner);
                        if let Some(height) = preview_height
                            && heading_rows.len() > height.saturating_sub(2).max(1)
                        {
                            compact_edit_heading(&mut heading, inner);
                            heading_rows = wrap(&heading, inner);
                        }
                        let mut lines = vec![Line::default()];
                        lines.extend(heading_rows);
                        lines.push(Line::default());
                        lines
                    }
                    None => wrap(&[title], inner),
                };
                let custom_result = rendered
                    .as_ref()
                    .and_then(|rendered| rendered.result.as_ref());
                if let Some((text, is_error, omitted, awaiting_frame)) = preview
                    && (!*finished
                        || omitted
                        || if is_error || !*failed {
                            custom_result.is_none()
                        } else {
                            rendered
                                .as_ref()
                                .is_none_or(|rendered| rendered.call.is_none())
                        })
                {
                    let diagnostic = (omitted || is_error).then(|| {
                        let color = if omitted { "warning" } else { "error" };
                        let limit = preview_height.unwrap_or(usize::MAX).max(1);
                        wrap_bounded(&[Span::themed(text, theme, color)], inner, limit)
                    });
                    let mut first = lines.len();
                    let body_height = if let Some(height) = preview_height
                        && has_custom_call
                    {
                        // The custom call has no standard panel spacers to skip.
                        first = 0;
                        Some(height.saturating_sub(lines.len()))
                    } else if let Some(height) = preview_height {
                        // Keep the heading and as much of the preview as possible together.
                        first = 1; // Skip the panel's opening spacer.
                        lines.pop();
                        let remaining = height.saturating_sub(lines.len() - first);
                        if remaining > diagnostic.as_ref().map_or(2, Vec::len) {
                            lines.push(Line::default());
                            Some(remaining - 1)
                        } else {
                            Some(remaining)
                        }
                    } else {
                        preview_height
                    };
                    if let Some(diagnostic) = diagnostic {
                        lines.extend(
                            diagnostic.into_iter().take(body_height.unwrap_or(usize::MAX)),
                        );
                    } else if let Some(height) = body_height {
                        lines.extend(super::diff::render_numbered_preview(
                            text, theme, inner, height,
                        ));
                    } else {
                        lines.extend(super::diff::render_numbered(text, theme, inner));
                    }
                    if !*finished && awaiting_frame.is_some() {
                        for line in lines[first..].iter_mut().filter(|line| has_text(line)) {
                            line.edit_preview_frame = awaiting_frame;
                        }
                    }
                    lines.push(Line::default());
                }
                if let Some(result) = custom_result {
                    // Custom renderers receive `expanded`, but the host
                    // still caps a misbehaving one when collapsed so a
                    // single tool cannot flood the transcript. The cap
                    // counts rendered rows and leaves a hint row.
                    let collapsed_cap = if expand_tools {
                        usize::MAX
                    } else {
                        options.collapsed_lines.unwrap_or(5)
                    };
                    let mut result_rows = extension_rows(result, theme, inner);
                    let total_rows = result_rows.len();
                    if total_rows > collapsed_cap {
                        result_rows.truncate(collapsed_cap);
                        // Drop trailing blank rows (rendering padding) so
                        // the hint sits directly under the visible content.
                        while result_rows
                            .last()
                            .is_some_and(|line| line.spans.iter().all(|span| span.text.trim().is_empty()))
                        {
                            result_rows.pop();
                        }
                        let hidden = total_rows - result_rows.len();
                        result_rows.push(Line::themed(
                            &format!("… {} more lines ({})", hidden, expand_hint(options.expand_key)),
                            theme,
                            "dim",
                        ));
                    }
                    lines.extend(result_rows);
                    if let Some((protocol, limit)) = options.inline_images {
                        for part in parts {
                            if let ToolPart::Image(image) = part
                                && let Some(rows) = image.lines(width, limit, padding, protocol)
                            {
                                lines.extend(rows);
                            }
                        }
                    }
                } else {
                    if let Some(diff) = numbered_diff {
                        lines.extend(super::diff::render_numbered(diff, theme, inner));
                        lines.push(Line::default());
                    }
                    let patch = parts.iter().find_map(|part| match part {
                        ToolPart::EditPatch(patch) => Some(patch.as_str()),
                        _ => None,
                    });
                    let combined;
                    let output: &str = match patch {
                        Some(patch) if output.is_empty() => patch,
                        Some(patch) => {
                            combined = format!("{output}\n{patch}");
                            &combined
                        }
                        None => output,
                    };
                    let output_lines: Vec<_> = output.lines().collect();
                    let has_warning = parts
                        .iter()
                        .any(|part| matches!(part, ToolPart::Warning(_)));
                    let full = expand_tools
                        || preview
                            .is_some_and(|(_, _, omitted, _)| !*finished || *failed || omitted);
                    // Upstream shows no body for a successful read until it is expanded.
                    let hidden_read = !full && name == "read" && !*failed;
                    let limit = if full {
                        output_lines.len()
                    } else if has_warning || hidden_read {
                        0
                    } else {
                        match name.as_str() {
                            "grep" => 15,
                            "find" | "ls" => 20,
                            // A failed read and edit/write keep upstream's 10-line preview.
                            "read" | "edit" | "write" => 10,
                            _ => options.collapsed_lines.unwrap_or(5),
                        }
                    };
                    // Shell previews keep the last screen rows, so a long wrapped line
                    // cannot fill the screen.
                    let user_shell = parts.iter().any(|part| matches!(part, ToolPart::UserShell));
                    let tail = match name.as_str() {
                        _ if full => None,
                        "bash" | "bash (excluded)" if user_shell => Some(20),
                        "bash" | "powershell" => Some(5),
                        _ => None,
                    };
                    let render_text = |text: &str, lines: &mut Vec<Line>| {
                        if name == "edit" && *failed && preview.is_some() {
                            for line in text.split('\n') {
                                lines.extend(wrap(&[Span::themed(line, theme, "error")], inner));
                            }
                        } else if name == "edit" {
                            lines.extend(super::diff::render(text, theme, inner));
                        } else {
                            for text in text.split('\n') {
                                lines.extend(wrap(
                                    &[Span::themed(text, theme, "toolOutput")],
                                    inner,
                                ));
                            }
                        }
                    };
                    if let Some(tail) = tail {
                        let mut rows = Vec::new();
                        if !output.trim_end().is_empty() {
                            render_text(output.trim_end(), &mut rows);
                        }
                        let hidden = rows.len().saturating_sub(tail);
                        rows.drain(..hidden);
                        let kind = if user_shell { "more" } else { "earlier" };
                        let hint = (hidden > 0).then(|| {
                            let text = format!(
                                "… {hidden} {kind} lines ({})",
                                expand_hint(options.expand_key)
                            );
                            Line::themed(&text, theme, "dim")
                        });
                        if user_shell {
                            lines.extend(rows);
                            lines.extend(hint);
                        } else {
                            lines.extend(hint);
                            lines.extend(rows);
                        }
                    } else if expand_tools
                        && parts
                            .iter()
                            .any(|part| matches!(part, ToolPart::Text(_) | ToolPart::Image(_)))
                        && let Some((protocol, limit)) = options.inline_images
                    {
                        for part in parts {
                            match part {
                                ToolPart::Text(text) | ToolPart::EditPatch(text) => {
                                    render_text(text, &mut lines);
                                }
                                ToolPart::Warning(_)
                                | ToolPart::TruncationNotice(_)
                                | ToolPart::AuthorizedEdit { .. }
                                | ToolPart::UserShell
                                | ToolPart::EditPreview { .. }
                                | ToolPart::EditExecution { .. } => {}
                                ToolPart::Image(image) => {
                                    if let Some(rows) = image.lines(width, limit, padding, protocol)
                                    {
                                        lines.extend(rows);
                                    } else {
                                        render_text("[image unavailable]", &mut lines);
                                    }
                                }
                            }
                        }
                    } else {
                        let visible = output_lines
                            .iter()
                            .take(limit)
                            .copied()
                            .collect::<Vec<_>>()
                            .join("\n");
                        if !visible.is_empty() {
                            render_text(&visible, &mut lines);
                        }
                    }
                    if tail.is_none()
                        && output_lines.len() > limit
                        && !has_warning
                        && !hidden_read
                    {
                        lines.push(Line::themed(
                            &format!(
                                "… {} more lines ({})",
                                output_lines.len() - limit,
                                expand_hint(options.expand_key)
                            ),
                            theme,
                            "dim",
                        ));
                    }
                }
                for part in parts {
                    let warning = match part {
                        ToolPart::Warning(warning) => warning,
                        ToolPart::TruncationNotice(warning)
                            if (*finished || custom_result.is_none())
                                && (expand_tools || name != "read" || *failed) =>
                        {
                            warning
                        }
                        _ => continue,
                    };
                    lines.extend(wrap(&[Span::themed(warning, theme, "warning")], inner));
                }
                if self_framed {
                    if lines.is_empty() {
                        return lines;
                    }
                    lines.insert(0, Line::default());
                    lines.push(Line::default());
                    return lines;
                } else {
                    for line in &mut lines {
                        line.background.get_or_insert_with(|| theme.color(role));
                    }
                }
                lines.push(Line::default());
                lines
            }
        };
        if padding != 0 {
            for line in &mut lines {
                if !line.spans.is_empty() {
                    line.spans.insert(0, Span::new(" ", Color::Reset));
                }
            }
        }
        lines
    }
}

/// Hint appended to collapsed tool output. Uses the configured
/// `app.tools.expand` binding when known, else the default.
fn expand_hint(expand_key: Option<crossterm::event::KeyEvent>) -> String {
    let key = expand_key
        .map(|key| super::keys::binding_hint(Some(key)))
        .unwrap_or_else(|| "ctrl+o".to_string());
    format!("{key} to expand")
}

fn compact_edit_heading([tool, path]: &mut [Span; 2], width: usize) {
    let source = path.text.strip_prefix(' ').unwrap_or(&path.text);
    let filename = source
        .rsplit(std::path::is_separator)
        .next()
        .unwrap_or(source);
    let title_width = text_width(&tool.text) + 2; // Space and ellipsis.
    let keep_tool = width > title_width && text_width(filename) <= width - title_width;
    if !keep_tool {
        tool.set_source("");
        if !source.contains('\n') && text_width(source) <= width {
            let compact = source.to_owned();
            path.set_source(&compact);
            return;
        }
    }

    let mut remaining = if keep_tool {
        width - title_width
    } else {
        width - 1
    };
    let mut start = source.len();
    for (index, glyph) in source.grapheme_indices(true).rev() {
        let cells = grapheme_width(glyph);
        if glyph == "\n" || cells > remaining {
            break;
        }
        remaining -= cells;
        start = index;
    }
    let prefix = if keep_tool { " …" } else { "…" };
    path.set_source(&format!("{prefix}{}", &source[start..]));
}

fn extension_rows(
    rendered: &pi_rs::RenderedExtensionRows,
    theme: &Theme,
    width: usize,
) -> Vec<Line> {
    extension_rows_bounded(rendered, theme, width, usize::MAX)
}

pub(crate) fn extension_rows_bounded(
    rendered: &pi_rs::RenderedExtensionRows,
    theme: &Theme,
    width: usize,
    limit: usize,
) -> Vec<Line> {
    let pad = rendered.padding.min(width.saturating_sub(1) / 2);
    let inner = width.saturating_sub(2 * pad).max(1);
    let padding = " ".repeat(pad);
    let background = rendered.background.as_deref().map(|role| theme.color(role));
    let mut rows = component_lines_bounded(&rendered.lines, theme, inner, limit);
    for row in &mut rows {
        if pad != 0 && !row.spans.is_empty() {
            row.spans.insert(0, Span::new(&padding, Color::Reset));
        }
        row.background = background;
    }
    rows
}

pub(super) fn component_lines(
    lines: &[Vec<pi_rs::UiComponentSpan>],
    theme: &Theme,
    width: usize,
) -> Vec<Line> {
    component_lines_bounded(lines, theme, width, usize::MAX)
}

pub(crate) fn component_lines_bounded(
    lines: &[Vec<pi_rs::UiComponentSpan>],
    theme: &Theme,
    width: usize,
    limit: usize,
) -> Vec<Line> {
    let mut output = Vec::new();
    for line in lines {
        let remaining = limit - output.len();
        if remaining == 0 {
            break;
        }
        let spans: Vec<_> = line
            .iter()
            .map(|span| {
                let mut rendered =
                    Span::themed(&span.text, theme, span.color.as_deref().unwrap_or("text"));
                rendered.bold = span.bold;
                rendered.italic = span.italic;
                rendered.underline = span.underline;
                rendered.inverse = span.inverse;
                rendered
            })
            .collect();
        output.extend(wrap_bounded(&spans, width, remaining));
    }
    output
}

fn custom_message_base_style(lines: &mut [Line], theme: &Theme) {
    for span in lines.iter_mut().flat_map(|line| &mut line.spans) {
        if span.base_text {
            span.color = theme.color("customMessageText");
            span.dim = theme.is_dim("customMessageText");
        }
    }
}

pub fn clean(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_control() || *c == '\n' || *c == '\t')
        .collect::<String>()
        .replace('\t', "    ")
}

fn clean_for_search(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_control() || matches!(*c, '\n' | '\t' | '\u{85}'))
        .collect::<String>()
        .replace('\t', "    ")
}

// Segment after sanitizing: removing a control can join a ZWJ emoji into one
// displayed grapheme. Return the corresponding byte range in the raw source.
pub(super) fn search_graphemes(text: &str, mut visit: impl FnMut(Range<usize>, &str)) {
    if !text.contains('\u{85}') {
        for (start, grapheme) in text.grapheme_indices(true) {
            visit(start..start + grapheme.len(), grapheme);
        }
        return;
    }
    let display = clean(text);
    let mut raw = text.char_indices();
    let mut raw_start = 0;
    for (start, grapheme) in display.grapheme_indices(true) {
        let mut visible = 0;
        let mut raw_end = raw_start;
        while visible < grapheme.len() {
            let (offset, character) = raw.next().expect("sanitized grapheme has source");
            raw_end = offset + character.len_utf8();
            if character != '\u{85}' {
                visible += character.len_utf8();
            }
        }
        if start + grapheme.len() == display.len() {
            raw_end = text.len();
        }
        visit(raw_start..raw_end, grapheme);
        raw_start = raw_end;
    }
    if display.is_empty() {
        visit(0..text.len(), "");
    }
}

pub(crate) fn strip_shell_ansi(text: &str) -> String {
    let mut chars = text.chars().peekable();
    let mut result = String::with_capacity(text.len());
    while let Some(ch) = chars.next() {
        match ch {
            '\u{1b}' | '\u{9b}' => {
                let introducer = if ch == '\u{9b}' {
                    Some('[')
                } else {
                    chars.next()
                };
                match introducer {
                    Some('[') => {
                        for next in chars.by_ref() {
                            if ('\u{40}'..='\u{7e}').contains(&next) {
                                break;
                            }
                        }
                    }
                    Some(']' | 'P' | 'X' | '^' | '_') => {
                        while let Some(next) = chars.next() {
                            if next == '\u{7}' || next == '\u{9c}' {
                                break;
                            }
                            if next == '\u{1b}' && chars.peek() == Some(&'\\') {
                                chars.next();
                                break;
                            }
                        }
                    }
                    Some(next) if ('\u{20}'..='\u{2f}').contains(&next) => {
                        for next in chars.by_ref() {
                            if ('\u{30}'..='\u{7e}').contains(&next) {
                                break;
                            }
                        }
                    }
                    _ => {}
                }
            }
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                result.push('\n');
            }
            _ => result.push(ch),
        }
    }
    result
}
pub fn wrap(spans: &[Span], width: usize) -> Vec<Line> {
    wrap_bounded(spans, width, usize::MAX)
}

fn display_text(spans: &[Span]) -> Cow<'_, str> {
    match spans {
        [] => Cow::Borrowed(""),
        [span] => Cow::Borrowed(&span.text),
        _ => Cow::Owned(spans.iter().map(|span| span.text.as_str()).collect()),
    }
}

// Printable ASCII and these common Japanese ranges are standalone graphemes
// of known width when the entire row uses them. Check the current contents of
// every span before bypassing the cross-span clipper.
fn simple_draw_extent(spans: &[Span], width: usize) -> Option<(usize, usize)> {
    let mut bytes = 0;
    let mut used = 0;
    for span in spans {
        for ch in span.text.chars() {
            let cells = match ch {
                ' '..='~' => 1,
                '\u{3000}'..='\u{3002}'
                | '\u{3041}'..='\u{3096}'
                | '\u{30a1}'..='\u{30ff}'
                | '\u{4e00}'..='\u{9fff}'
                | '\u{ff01}'..='\u{ff60}' => 2,
                _ => return None,
            };
            if cells > width - used {
                return None;
            }
            used += cells;
        }
        bytes += span.text.len();
    }
    Some((bytes, used))
}

/// Segment a contiguous prefix, extending it only when its last grapheme needs
/// more input. Keeping the prefix contiguous lets the cursor see all Unicode
/// context without treating a style boundary as a grapheme boundary.
struct DisplayGraphemes<'a> {
    cursor: GraphemeCursor,
    prefix: Cow<'a, str>,
    spans: std::slice::Iter<'a, Span>,
    tail: &'a str,
}

impl<'a> DisplayGraphemes<'a> {
    fn new(spans: &'a [Span]) -> Self {
        let length = spans.iter().map(|span| span.text.len()).sum();
        let mut spans = spans.iter();
        let first = spans
            .find(|span| !span.text.is_empty())
            .map_or("", |span| span.text.as_str());
        Self {
            cursor: GraphemeCursor::new(0, length, true),
            prefix: Cow::Borrowed(first),
            spans,
            tail: "",
        }
    }

    fn extend_prefix(&mut self) {
        if self.tail.is_empty() {
            self.tail = &self
                .spans
                .find(|span| !span.text.is_empty())
                .expect("incomplete cursor has more display text")
                .text;
        }
        // Bound lookahead into the next span. The cursor retains its progress
        // even if a single cluster needs many such extensions.
        let mut length = self.tail.len().min(128);
        while !self.tail.is_char_boundary(length) {
            length -= 1;
        }
        let (part, rest) = self.tail.split_at(length);
        match &mut self.prefix {
            Cow::Borrowed(prefix) => {
                let mut text = String::with_capacity(prefix.len() + length);
                text.push_str(prefix);
                text.push_str(part);
                self.prefix = Cow::Owned(text);
            }
            Cow::Owned(prefix) => prefix.push_str(part),
        }
        self.tail = rest;
    }
}

impl Iterator for DisplayGraphemes<'_> {
    type Item = (Range<usize>, usize);

    fn next(&mut self) -> Option<Self::Item> {
        let start = self.cursor.cur_cursor();
        loop {
            match self.cursor.next_boundary(&self.prefix, 0) {
                Ok(Some(end)) => {
                    return Some((start..end, grapheme_width(&self.prefix[start..end])));
                }
                Ok(None) => return None,
                Err(GraphemeIncomplete::NextChunk) => self.extend_prefix(),
                Err(_) => unreachable!("display prefix always starts at byte zero"),
            }
        }
    }
}

/// Project a displayed grapheme back into its original styled pieces. Only
/// the first piece advances the terminal column.
struct StyledGraphemes<'a> {
    glyphs: DisplayGraphemes<'a>,
    offset: usize,
    glyph_end: usize,
}

impl<'a> StyledGraphemes<'a> {
    fn new(spans: &'a [Span]) -> Self {
        Self {
            glyphs: DisplayGraphemes::new(spans),
            offset: 0,
            glyph_end: 0,
        }
    }

    fn pieces(&mut self, text: &'a str) -> impl Iterator<Item = (&'a str, Option<usize>)> + '_ {
        let span_start = self.offset;
        let span_end = span_start + text.len();
        std::iter::from_fn(move || {
            if self.offset == span_end {
                return None;
            }
            let cells = if self.offset == self.glyph_end {
                let (bytes, cells) = self.glyphs.next().expect("span is in the display text");
                self.glyph_end = bytes.end;
                Some(cells)
            } else {
                None
            };
            let end = span_end.min(self.glyph_end);
            let piece = &text[self.offset - span_start..end - span_start];
            self.offset = end;
            Some((piece, cells))
        })
    }
}

fn wrap_bounded(spans: &[Span], width: usize, limit: usize) -> Vec<Line> {
    let width = width.max(1);
    let mut lines = vec![Line::default()];
    let mut used = 0;
    let mut glyphs = StyledGraphemes::new(spans);
    let mut show_glyph = false;
    for span in spans {
        if span.text.is_empty() && span.search_text.is_some() {
            lines.last_mut().unwrap().spans.push(span.clone());
            continue;
        }
        let mut fragment = span.fragment(
            String::new(),
            span.search_text.as_ref().map(|_| String::new()),
        );
        let mut cursor = SearchCursor::new(span);
        let mut offset = 0;
        for (piece, cells) in glyphs.pieces(&span.text) {
            offset += piece.len();
            let raw = cursor
                .take_until(offset, offset == span.text.len())
                .unwrap_or(piece);
            if let Some(cells) = cells {
                let newline = piece == "\n";
                if newline || (used + cells > width && used > 0) {
                    let (before, after) = if newline {
                        raw.split_once('\n').unwrap_or_default()
                    } else {
                        ("", "")
                    };
                    if let Some(search) = &mut fragment.search_text {
                        search.push_str(before);
                    }
                    lines.last_mut().unwrap().spans.push(fragment.clone());
                    if lines.len() == limit {
                        return lines;
                    }
                    fragment.text.clear();
                    if let Some(search) = &mut fragment.search_text {
                        search.clear();
                        search.push_str(after);
                    }
                    lines.push(Line::default());
                    used = 0;
                }
                show_glyph = !newline && cells <= width;
                if show_glyph {
                    used += cells;
                }
            }
            if show_glyph {
                fragment.text.push_str(piece);
                if let Some(search) = &mut fragment.search_text {
                    search.push_str(raw);
                }
            }
        }
        lines.last_mut().unwrap().spans.push(fragment);
    }
    lines
}

// Advances monotonically through one span, mapping visible byte offsets to
// search text without rescanning the prefix for each wrapped row.
struct SearchCursor<'a> {
    source: Option<&'a str>,
    raw_offset: usize,
    visible_offset: usize,
}

impl<'a> SearchCursor<'a> {
    fn new(span: &'a Span) -> Self {
        Self {
            source: span.search_text.as_deref(),
            raw_offset: 0,
            visible_offset: 0,
        }
    }

    fn take(&mut self, end: usize) -> Option<&'a str> {
        self.take_until(end, true)
    }

    fn take_until(&mut self, end: usize, trailing_controls: bool) -> Option<&'a str> {
        let source = self.source?;
        let start = self.raw_offset;
        while self.raw_offset < source.len() {
            let ch = source[self.raw_offset..].chars().next().unwrap();
            if self.visible_offset >= end && (!trailing_controls || ch != '\u{85}') {
                break;
            }
            self.raw_offset += ch.len_utf8();
            if ch != '\u{85}' {
                self.visible_offset += ch.len_utf8();
            }
        }
        Some(&source[start..self.raw_offset])
    }
}

/// Wrap styled prose at word boundaries and at literal source breaks.
pub(super) fn wrap_words(spans: &[Span], width: usize) -> Vec<Line> {
    if !spans.iter().any(|span| span.text.contains('\n')) {
        return wrap_word_row(spans, width);
    }
    let mut output = Vec::new();
    let mut row = Vec::new();
    for span in spans {
        let mut cursor = SearchCursor::new(span);
        let mut offset = 0;
        for (index, text) in span.text.split('\n').enumerate() {
            let mut leading = "";
            if index > 0 {
                output.extend(wrap_word_row(&row, width));
                row.clear();
                leading = cursor
                    .take(offset)
                    .unwrap_or("")
                    .strip_prefix('\n')
                    .unwrap_or("");
            }
            let end = offset + text.len();
            let raw = cursor.take(end).unwrap_or("");
            if !text.is_empty() || !leading.is_empty() || raw.contains('\u{85}') {
                let search = (leading.contains('\u{85}') || raw.contains('\u{85}'))
                    .then(|| format!("{leading}{raw}"));
                row.push(span.fragment(text.to_owned(), search));
            }
            offset = end + 1;
        }
    }
    output.extend(wrap_word_row(&row, width));
    output
}

fn javascript_whitespace(ch: char) -> bool {
    (ch.is_whitespace() && ch != '\u{0085}') || ch == '\u{feff}'
}

fn wrap_word_row(spans: &[Span], width: usize) -> Vec<Line> {
    // Keep control-only spans and embedded breaks in the existing wrapper.
    if width < 2
        || spans.iter().any(|span| {
            (span.text.is_empty() && span.search_text.is_some())
                || span.text.contains(['\n', '\r', '\t'])
        })
    {
        return wrap(spans, width);
    }
    let text = display_text(spans);
    // More than `width` ASCII spaces already exceed the row, even with
    // contextual ligatures elsewhere. Only compute the full width if needed.
    if text
        .bytes()
        .filter(|&byte| byte == b' ')
        .nth(width)
        .is_none()
        && text_width(&text) <= width
    {
        return wrap(spans, width);
    }
    let Some(ranges) = wrapped_ranges(&text, width) else {
        return wrap(spans, width);
    };
    let mut index = 0;
    let mut span_start = 0;
    let mut cursor = spans.first().map(SearchCursor::new);
    let mut position = 0;
    let mut consume = |end: usize, visible: bool, output: &mut Vec<Span>| {
        let mut omitted = String::new();
        while position < end {
            let span = &spans[index];
            let span_end = span_start + span.text.len();
            if position == span_end {
                index += 1;
                span_start = span_end;
                cursor = spans.get(index).map(SearchCursor::new);
                continue;
            }
            let chunk_end = end.min(span_end);
            let local = position - span_start..chunk_end - span_start;
            let raw = cursor.as_mut().and_then(|cursor| cursor.take(local.end));
            if visible {
                let search = raw
                    .filter(|source| source.contains('\u{85}'))
                    .map(str::to_owned);
                output.push(span.fragment(span.text[local].to_owned(), search));
            } else {
                omitted.push_str(raw.unwrap_or(&span.text[local]));
            }
            position = chunk_end;
        }
        if omitted.contains('\u{85}') {
            let span = &spans[index];
            output.push(span.fragment(String::new(), Some(omitted)));
        }
    };
    let mut lines: Vec<Line> = Vec::new();
    for range in ranges {
        let mut omitted = Vec::new();
        consume(range.start, false, &mut omitted);
        if let Some(previous) = lines.last_mut() {
            previous.spans.extend(omitted);
        }
        let mut line = Line::default();
        consume(range.end, true, &mut line.spans);
        lines.push(line);
    }
    let mut omitted = Vec::new();
    consume(text.len(), false, &mut omitted);
    if let Some(last) = lines.last_mut() {
        last.spans.extend(omitted);
    }
    lines
}

// Pi's Text component wraps on spaces and CJK graphemes. Advance by
// complete words first, then split a word wider than the available row.
fn wrapped_ranges(text: &str, width: usize) -> Option<Vec<Range<usize>>> {
    static CJK: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(
            r"[\p{scx:Han}\p{scx:Hiragana}\p{scx:Katakana}\p{scx:Hangul}\p{scx:Bopomofo}]",
        )
        .expect("valid CJK script classes")
    });
    let is_cjk = |grapheme: &str| !grapheme.is_ascii() && CJK.is_match(grapheme);
    let trim = |start: usize, end: usize| {
        start
            ..start
                + text[start..end]
                    .trim_end_matches(javascript_whitespace)
                    .len()
    };
    let mut glyphs = text.grapheme_indices(true).peekable();
    let mut ranges = Vec::new();
    let mut row_start = 0;
    let mut used = 0;
    while let Some((start, first)) = glyphs.next() {
        let mut token_width = grapheme_width(first);
        if !is_cjk(first) {
            let space = first == " ";
            while let Some(&(_, next)) = glyphs.peek() {
                if (next == " ") != space || is_cjk(next) {
                    break;
                }
                token_width += grapheme_width(next);
                glyphs.next();
            }
        }
        let end = glyphs.peek().map_or(text.len(), |&(index, _)| index);
        let whitespace = text[start..end].chars().all(javascript_whitespace);
        if used + token_width > width && used > 0 {
            ranges.push(trim(row_start, start));
            row_start = start;
            used = 0;
            if whitespace {
                row_start = end;
                continue;
            }
        }
        if token_width > width && !whitespace {
            for (offset, glyph) in text[start..end].grapheme_indices(true) {
                let size = grapheme_width(glyph);
                if size > width {
                    return None;
                }
                if used > 0 && used + size > width {
                    ranges.push(row_start..start + offset);
                    row_start = start + offset;
                    used = 0;
                }
                used += size;
            }
        } else {
            used += token_width;
        }
    }
    if row_start < text.len() || ranges.is_empty() {
        ranges.push(trim(row_start, text.len()));
    }
    Some(ranges)
}

static SYNTAXES: LazyLock<SyntaxSet> = LazyLock::new(SyntaxSet::load_defaults_newlines);
// Syntect's synthetic colors identify semantic roles; the active Pi theme is
// applied afterwards so indexed terminal colors and dim styling survive.
const SYNTAX_ROLES: &[(&str, &str)] = &[
    ("comment, punctuation.definition.comment", "syntaxComment"),
    (
        "keyword, storage.modifier, storage.type.function, storage.type.js",
        "syntaxKeyword",
    ),
    ("entity.name.function, support.function", "syntaxFunction"),
    ("variable, entity.other.attribute-name", "syntaxVariable"),
    ("string, punctuation.definition.string", "syntaxString"),
    ("constant.numeric, constant.language", "syntaxNumber"),
    (
        "storage.type, entity.name.type, entity.name.class, support.type, support.class",
        "syntaxType",
    ),
    ("keyword.operator", "syntaxOperator"),
    ("punctuation", "syntaxPunctuation"),
    ("markup.inserted", "toolDiffAdded"),
    ("markup.deleted", "toolDiffRemoved"),
];
static SYNTAX_THEME: LazyLock<SyntaxTheme> = LazyLock::new(|| {
    let mut theme = SyntaxTheme::default();
    theme.settings.foreground = Some(SyntaxColor {
        r: 0,
        g: 0,
        b: 0,
        a: 255,
    });
    theme.scopes = SYNTAX_ROLES
        .iter()
        .enumerate()
        .map(|(index, (scope, _))| ThemeItem {
            scope: scope.parse().expect("valid syntax scope"),
            style: StyleModifier {
                foreground: Some(SyntaxColor {
                    r: (index + 1) as u8,
                    g: 0,
                    b: 0,
                    a: 255,
                }),
                ..StyleModifier::default()
            },
        })
        .collect();
    theme
});

fn detect_hyperlinks(get: impl Fn(&str) -> Option<String>, tmux: impl Fn() -> bool) -> bool {
    match get("PI_HYPERLINKS").as_deref() {
        Some("1") => return true,
        Some("0") => return false,
        _ => {}
    }
    let term = get("TERM").unwrap_or_default().to_lowercase();
    let present = |key| get(key).is_some_and(|value| !value.is_empty());
    if present("TMUX") || term.starts_with("tmux") {
        return tmux();
    }
    if term.starts_with("screen") {
        return false;
    }
    let program = get("TERM_PROGRAM").unwrap_or_default().to_lowercase();
    if matches!(
        program.as_str(),
        "herdr"
            | "rex"
            | "kitty"
            | "ghostty"
            | "wezterm"
            | "warpterminal"
            | "iterm.app"
            | "alacritty"
            | "vscode"
            | "zed"
    ) {
        return true;
    }
    if program == "orca" && get("ORCA_IMAGE_PROTOCOL").as_deref() == Some("kitty") {
        return true;
    }
    term.contains("ghostty")
        || term.starts_with("alacritty")
        || [
            "KITTY_WINDOW_ID",
            "GHOSTTY_RESOURCES_DIR",
            "WEZTERM_PANE",
            "WARP_SESSION_ID",
            "WARP_TERMINAL_SESSION_UUID",
            "ITERM_SESSION_ID",
            "WT_SESSION",
            "ALACRITTY_WINDOW_ID",
        ]
        .iter()
        .any(|name| present(name))
}

fn tmux_hyperlinks() -> bool {
    use std::io::Read;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};
    let Ok(mut child) = Command::new("tmux")
        .args(["display-message", "-p", "#{client_termfeatures}"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
    else {
        return false;
    };
    let timeout = Duration::from_millis(250);
    // This fixture checks capability reloads, so let its fake tmux finish under load.
    #[cfg(all(test, unix))]
    let timeout = match std::env::var("PI_RS_TEST_TERMINAL_DEADLINES").as_deref() {
        Ok("tmux-hyperlinks") => Duration::from_secs(5),
        _ => timeout,
    };
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let mut value = String::new();
                if status.success()
                    && let Some(mut output) = child.stdout.take()
                    && output.read_to_string(&mut value).is_ok()
                {
                    return value
                        .split(',')
                        .any(|feature| feature.trim() == "hyperlinks");
                }
                return false;
            }
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(5)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return false;
            }
        }
    }
}

pub(crate) fn detect_terminal_hyperlinks() -> bool {
    detect_hyperlinks(|name| std::env::var(name).ok(), tmux_hyperlinks)
}

#[derive(Default)]
struct Table {
    alignments: Vec<Alignment>,
    rows: Vec<Vec<Vec<Span>>>,
    row: Vec<Vec<Span>>,
}
impl Table {
    fn finish_row(&mut self, heading: bool) {
        if heading {
            for span in self.row.iter_mut().flatten() {
                span.bold = true;
            }
        }
        self.rows.push(std::mem::take(&mut self.row));
    }
    fn render(self, theme: &Theme, width: usize) -> Vec<Line> {
        let columns = self.alignments.len();
        if columns == 0 {
            return Vec::new();
        }
        let minimum: Vec<usize> = (0..columns)
            .map(|column| {
                self.rows
                    .iter()
                    .filter_map(|row| row.get(column))
                    .map(|cell| {
                        DisplayGraphemes::new(cell)
                            .map(|(_, cells)| cells)
                            .max()
                            .unwrap_or(0)
                    })
                    .max()
                    .unwrap_or(1)
                    .max(1)
            })
            .collect();
        if width < columns * 3 + 1 + minimum.iter().sum::<usize>() {
            let mut lines = Vec::new();
            for row in self.rows {
                for cell in row {
                    lines.extend(wrap(&cell, width));
                }
                lines.push(Line::default());
            }
            return lines;
        }
        let available = width - columns * 3 - 1;
        let natural: Vec<usize> = (0..columns)
            .map(|column| {
                self.rows
                    .iter()
                    .filter_map(|row| row.get(column))
                    .map(|cell| DisplayGraphemes::new(cell).map(|(_, cells)| cells).sum())
                    .max()
                    .unwrap_or(1)
                    .max(1)
            })
            .collect();
        // Keep whole words where the columns can all accommodate them, as Pi does.
        // Join styled spans before measuring so emphasis inside a word does not
        // create an artificial break. Very long tokens are still allowed to wrap.
        let word_minimum: Vec<usize> = (0..columns)
            .map(|column| {
                let longest = self
                    .rows
                    .iter()
                    .filter_map(|row| row.get(column))
                    .map(|cell| {
                        let text: String = cell.iter().map(|span| span.text.as_str()).collect();
                        text.split_whitespace()
                            .map(|word| word.graphemes(true).map(grapheme_width).sum())
                            .max()
                            .unwrap_or(1)
                            .min(30)
                    })
                    .max()
                    .unwrap_or(1);
                minimum[column].max(longest)
            })
            .collect();
        let mut widths = if word_minimum.iter().sum::<usize>() <= available {
            word_minimum
        } else {
            minimum
        };
        for _ in widths.iter().sum::<usize>()..available {
            let Some(column) = (0..columns)
                .filter(|&column| widths[column] < natural[column])
                .min_by_key(|&column| widths[column])
            else {
                break;
            };
            widths[column] += 1;
        }
        let border = |left: &str, middle: &str, right: &str| {
            Line::themed(
                &format!(
                    "{left}{}{right}",
                    widths
                        .iter()
                        .map(|width| "─".repeat(width + 2))
                        .collect::<Vec<_>>()
                        .join(middle)
                ),
                theme,
                "borderMuted",
            )
        };
        let mut lines = vec![border("┌", "┬", "┐")];
        let row_count = self.rows.len();
        for (index, row) in self.rows.into_iter().enumerate() {
            let cells: Vec<_> = widths
                .iter()
                .enumerate()
                .map(|(column, width)| {
                    wrap(row.get(column).map(Vec::as_slice).unwrap_or(&[]), *width)
                })
                .collect();
            for line_index in 0..cells.iter().map(Vec::len).max().unwrap_or(1) {
                let mut line = Line::themed("│", theme, "borderMuted");
                for (column, cell) in cells.iter().enumerate() {
                    let spans = cell
                        .get(line_index)
                        .map(|line| line.spans.as_slice())
                        .unwrap_or(&[]);
                    // Match the cells advanced by Line::draw, including
                    // grapheme boundaries within contextual ligatures.
                    let used = DisplayGraphemes::new(spans).map(|(_, cells)| cells).sum();
                    let padding = widths[column].saturating_sub(used);
                    let left = match self.alignments[column] {
                        Alignment::Right => padding,
                        Alignment::Center => padding / 2,
                        _ => 0,
                    };
                    line.spans
                        .push(Span::themed(" ".repeat(left + 1), theme, "text"));
                    line.spans.extend_from_slice(spans);
                    line.spans.push(Span::themed(
                        format!("{}│", " ".repeat(padding - left + 1)),
                        theme,
                        "borderMuted",
                    ));
                }
                lines.push(line);
            }
            if index == 0 || index + 1 < row_count {
                lines.push(border("├", "┼", "┤"));
            }
        }
        lines.push(border("└", "┴", "┘"));
        lines
    }
}

fn user_lines(
    text: &str,
    theme: &Theme,
    width: usize,
    options: TranscriptOptions<'_>,
) -> Vec<Line> {
    let mut lines = transcript_markdown(text, theme, width, options, true);
    for line in &mut lines {
        line.background = Some(theme.color("userMessageBg"));
        for span in &mut line.spans {
            if span.base_text {
                span.color = theme.color("userMessageText");
                span.dim = theme.is_dim("userMessageText");
            }
        }
    }
    lines.push(Line::default());
    lines
}

#[cfg(test)]
fn markdown(text: &str, theme: &Theme, width: usize) -> Vec<Line> {
    markdown_at_depth(
        text,
        theme,
        width,
        0,
        super::mermaid::Mermaid::Off,
        false,
        false,
    )
}

fn safe_hyperlink(url: &str) -> bool {
    !url.is_empty() && !url.chars().any(char::is_control)
}

fn openable_markdown_url(href: &str) -> bool {
    safe_hyperlink(href)
        && href.split_once(':').is_some_and(|(scheme, _)| {
            ["http", "https", "mailto", "file"]
                .iter()
                .any(|allowed| scheme.eq_ignore_ascii_case(allowed))
        })
}

fn markdown_file_path(cwd: &Path, file: &str) -> Option<std::path::PathBuf> {
    let path = pi_rs_coding_agent::normalize_path(file).ok()?;
    // The session has already resolved its working directory. A relative
    // directory here is a filesystem path, including any literal tilde.
    let root: Cow<'_, Path> = if cwd.is_absolute() {
        Cow::Borrowed(cwd)
    } else {
        Cow::Owned(std::path::absolute(cwd).ok()?)
    };
    #[cfg(windows)]
    let path = {
        use std::path::{Component, Prefix};

        let mut parts = path.components();
        // A drive-relative target on the session's drive uses that session's
        // directory, even if the host process has a different current directory.
        if !path.has_root()
            && let Some(Component::Prefix(prefix)) = parts.next()
            && let Prefix::Disk(drive) = prefix.kind()
        {
            if let Some(Component::Prefix(base)) = root.components().next()
                && matches!(
                    base.kind(),
                    Prefix::Disk(base_drive) | Prefix::VerbatimDisk(base_drive)
                        if drive.eq_ignore_ascii_case(&base_drive)
                )
            {
                parts.as_path().to_owned()
            } else {
                std::path::absolute(&path).ok()?
            }
        } else {
            path
        }
    };
    Some(pi_rs_coding_agent::resolve_local_path(&root, &path))
}

fn resolve_markdown_link<'a>(href: &'a str, cwd: Option<&Path>) -> Option<Cow<'a, str>> {
    if openable_markdown_url(href) {
        return Some(Cow::Borrowed(href));
    }
    let cwd = cwd?;
    if !safe_hyperlink(href) {
        return None;
    }
    static LINE_SUFFIX: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"(?::[0-9]+(?::[0-9]+)?|#L[0-9]+(?:-L?[0-9]+)?)\z")
            .expect("Markdown link line suffix")
    });
    let file = LINE_SUFFIX.replace(href, "");
    if file.is_empty() {
        return None;
    }
    let path = markdown_file_path(cwd, &file)?;
    if !path.exists() {
        return None;
    }
    let url = reqwest::Url::from_file_path(path).ok()?;
    Some(Cow::Owned(url.to_string()))
}

struct MarkdownLink {
    href: String,
    label: String,
    raw_label: Option<String>,
    openable: bool,
    email_autolink: bool,
    hyperlink: Option<Arc<str>>,
}

fn link_target(label: &str, href: &str, show: bool) -> Option<String> {
    if !show || label == href {
        return None;
    }
    if let Some(address) = href.strip_prefix("mailto:")
        && (address == label || bare_links(label).iter().any(|(range, destination)| {
            *range == (0..label.len()) && destination.as_deref() == Some(href)
        }))
    {
        return None;
    }
    Some(format!(" ({href})"))
}

fn osc8_destination(enabled: bool, url: &str) -> Option<Arc<str>> {
    // Wrapping opens the destination again on each line. Use Pi's UTF-16
    // length limit before attaching it to any span that could be wrapped.
    const MAX_HYPERLINK_URL_LENGTH: usize = 8192;
    (enabled
        && url
            .encode_utf16()
            .take(MAX_HYPERLINK_URL_LENGTH + 1)
            .count()
            <= MAX_HYPERLINK_URL_LENGTH
        && safe_hyperlink(url))
    .then(|| Arc::from(url))
}

// Parser formatting can split a local part across text events. Do not link a
// trailing fragment if the original source immediately continues the address.
pub(super) fn has_email_prefix(text: &str, start: usize, lower_bound: usize) -> bool {
    let mut has_content = false;
    for c in text[lower_bound..start].chars().rev() {
        if c.is_alphanumeric()
            || unicode_normalization::char::is_combining_mark(c)
            || "!#$%&'*+-/=?^_`{|}~.\"\\’".contains(c)
        {
            has_content |= !matches!(c, '*' | '_' | '~');
        } else {
            break;
        }
    }
    has_content
}

// Pi's GFM tokenizer links bare URLs and emails, but stops URLs at CJK
// punctuation. Explicit Markdown links are handled separately by the parser.
#[cfg(test)]
thread_local! {
    static BARE_LINK_SEARCHES: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
    static BARE_WEB_MATCH_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) fn bare_links(text: &str) -> Vec<(Range<usize>, Option<String>)> {
    static EMAIL: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r#"(?:"(?:[\x20-\x21\x23-\x5b\x5d-\x7e]|\\[\x20-\x7e])*"|[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+(?:\.[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+)*)@[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]*[a-zA-Z0-9])+"#).unwrap()
    });
    static URL: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"(?:(?i:https?://|ftp://)|www\.)(?:[a-zA-Z0-9-]+\.?)+[\S--[<]--[\p{P}&&[\p{scx=Han}\p{scx=Hiragana}\p{scx=Katakana}\p{scx=Hangul}\p{scx=Bopomofo}]]--[，．：；！？（）［］｛｝“”‘’…—]]*").unwrap()
    });
    let mut links = Vec::new();
    let mut offset = 0;
    let mut next_web = None;
    let mut next_mail = None;
    loop {
        if next_web.is_none_or(|cached: Option<regex::Match<'_>>| {
            cached.is_some_and(|m| m.start() < offset)
        }) {
            #[cfg(test)]
            BARE_LINK_SEARCHES.with(|counts| {
                let (web, mail) = counts.get();
                counts.set((web + 1, mail));
            });
            next_web = Some(URL.find_at(text, offset));
            #[cfg(test)]
            if let Some(found) = next_web.flatten() {
                BARE_WEB_MATCH_BYTES.with(|bytes| bytes.set(bytes.get() + found.len()));
            }
        }
        if next_mail.is_none_or(|cached: Option<regex::Match<'_>>| {
            cached.is_some_and(|m| m.start() < offset)
        }) {
            #[cfg(test)]
            BARE_LINK_SEARCHES.with(|counts| {
                let (web, mail) = counts.get();
                counts.set((web, mail + 1));
            });
            next_mail = Some(EMAIL.find_at(text, offset));
        }
        let web = next_web.flatten();
        let mail = next_mail.flatten();
        let (found, email, ambiguous) = match (web, mail) {
            (None, None) => break,
            (Some(web), None) => (web, false, false),
            (None, Some(mail)) => (mail, true, false),
            (Some(web), Some(mail)) if web.start() < mail.start() => (web, false, false),
            (Some(web), Some(mail)) if mail.start() < web.start() => (mail, true, false),
            (Some(web), Some(mail)) => {
                // A complete mailbox can also be a valid www URL. Pi picks
                // HTTP, but silently choosing either destination is unsafe.
                let web_end = web.end();
                let trailing = text.get(mail.end()..web_end);
                let ambiguous = web.as_str().starts_with("www.")
                    && trailing.is_some_and(|tail| {
                        tail.chars().all(|c| {
                            matches!(
                                c,
                                '?' | '!'
                                    | '.'
                                    | ','
                                    | ':'
                                    | ';'
                                    | '*'
                                    | '_'
                                    | '\''
                                    | '"'
                                    | '~'
                                    | ')'
                            )
                        })
                    });
                if ambiguous {
                    (mail, true, true)
                } else {
                    (web, false, false)
                }
            }
        };
        let start = found.start();
        let mut end = found.end();
        // Marked can match only the suffix after an omitted local-part
        // character (e.g. o'connor@example.com). Never link a different
        // recipient; leave the whole address as text instead.
        if email
            && text[..start].chars().next_back().is_some_and(|c| {
                c.is_alphanumeric()
                    || unicode_normalization::char::is_combining_mark(c)
                    || matches!(
                        c,
                        '.' | '"'
                            | '\\'
                            | '!'
                            | '#'
                            | '$'
                            | '%'
                            | '&'
                            | '\''
                            | '*'
                            | '/'
                            | '='
                            | '?'
                            | '^'
                            | '`'
                            | '{'
                            | '|'
                            | '}'
                            | '~'
                            | '’'
                    )
            })
        {
            offset = found.end();
            continue;
        }
        if !email {
            // An unmatched opening parenthesis is outside marked's URL token.
            // Stop there before trimming any punctuation immediately before it.
            let mut scan = start;
            while let Some(relative) = text[scan..end].find('(') {
                let open = scan + relative;
                if let Some(close) = text[open + 1..end].find(')') {
                    scan = open + 1 + close + 1;
                } else {
                    end = open;
                    break;
                }
            }
            // Marked's backpedal excludes trailing punctuation, while keeping
            // a closing parenthesis that belongs to a balanced URL path.
            let value = &text[start..end];
            let opens = value.bytes().filter(|b| *b == b'(').count();
            let mut closes = value.bytes().filter(|b| *b == b')').count();
            loop {
                let value = &text[start..end];
                if value.ends_with(';')
                    && let Some(amp) = value.rfind('&')
                    && value[amp + 1..value.len() - 1]
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric())
                    && amp + 2 < value.len()
                {
                    end = start + amp;
                    continue;
                }
                let Some(last) = value.chars().last() else {
                    break;
                };
                let remove = matches!(
                    last,
                    '?' | '!' | '.' | ',' | ':' | ';' | '*' | '_' | '\'' | '"' | '~'
                ) || (last == ')' && closes > opens);
                if !remove {
                    break;
                }
                if last == ')' {
                    closes -= 1;
                }
                end -= last.len_utf8();
            }
        } else {
            let suffix = &text[end..];
            let domain_continues = |c: char| {
                c.is_alphanumeric()
                    || unicode_normalization::char::is_combining_mark(c)
                    || matches!(c, '-' | '_')
            };
            if suffix.chars().next().is_some_and(domain_continues)
                || suffix
                    .strip_prefix(['.', '。', '．', '｡'])
                    .and_then(|s| s.chars().next())
                    .is_some_and(domain_continues)
            {
                offset = found.end();
                continue;
            }
        }
        if end > start {
            let label = &text[start..end];
            let href = if email {
                email_href(label)
            } else if label.starts_with("www.") {
                format!("http://{label}")
            } else {
                label.to_owned()
            };
            links.push((start..end, (!ambiguous).then_some(href)));
        }
        offset = end.max(start + 1);
    }
    links
}

fn email_href(address: &str) -> String {
    use std::fmt::Write as _;

    let (local, domain) = address.rsplit_once('@').expect("email candidate");
    let mut href = String::from("mailto:");
    for b in local.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~!$'()*+;".contains(&b) {
            href.push(char::from(b));
        } else {
            write!(href, "%{b:02X}").expect("write to String");
        }
    }
    href.push('@');
    href.push_str(domain);
    href
}

// Marked identifies bare links before parsing inline formatting. Protect the
// ASCII delimiters within candidates so pulldown-cmark makes the same choice.
// Byte lengths remain unchanged, allowing all parser offsets to index `text`.
fn protect_bare_links(text: &str, options: Options, reference_source: &str) -> String {
    let mut plain_ranges = Vec::new();
    let mut segments = Vec::new();
    let mut after_table = 0;
    let mut protected = 0usize;
    let mut formatting = Vec::new();
    for (event, range) in super::strike::events(text, text, options, reference_source) {
        match event {
            Event::Start(Tag::Table(_)) => {
                segments.push((after_table..range.start, false));
                after_table = range.end;
            }
            Event::Start(Tag::TableCell) => segments.push((range, true)),
            Event::Start(tag @ (Tag::Emphasis | Tag::Strong | Tag::Strikethrough)) => {
                let marker = if matches!(tag, Tag::Emphasis)
                    || matches!(tag, Tag::Strikethrough)
                        && text.as_bytes().get(range.start + 1) != Some(&b'~')
                {
                    1
                } else {
                    2
                };
                formatting.push(range.end.saturating_sub(marker));
            }
            Event::End(TagEnd::Emphasis | TagEnd::Strong | TagEnd::Strikethrough) => {
                formatting.pop();
            }
            Event::Start(Tag::Link { .. } | Tag::Image { .. } | Tag::CodeBlock(_)) => {
                protected += 1
            }
            Event::End(TagEnd::Link | TagEnd::Image | TagEnd::CodeBlock) => {
                protected = protected.saturating_sub(1)
            }
            Event::Text(ref value)
                if protected == 0 && text.get(range.clone()) == Some(value.as_ref()) =>
            {
                plain_ranges.push((range, formatting.iter().copied().min()))
            }
            _ => {}
        }
    }
    segments.push((after_table..text.len(), false));
    let mut bytes = text.as_bytes().to_vec();
    let mut eligible = 0;
    for (segment, in_table) in segments {
        for (mut range, _) in bare_links(&text[segment.clone()]) {
            range.start += segment.start;
            range.end += segment.start;
            while eligible < plain_ranges.len() && plain_ranges[eligible].0.end <= range.start {
                eligible += 1;
            }
            // Markdown delimiters may also be valid email local-part
            // characters. When the parser has identified them as opening
            // formatting, begin the address at the first text inside it.
            if eligible < plain_ranges.len()
                && range.start < plain_ranges[eligible].0.start
                && plain_ranges[eligible].0.start < range.end
                && text[range.clone()].contains('@')
                && text[range.start..plain_ranges[eligible].0.start]
                    .bytes()
                    .all(|byte| matches!(byte, b'*' | b'_' | b'~'))
            {
                range.start = plain_ranges[eligible].0.start;
            }
            if eligible == plain_ranges.len() || !plain_ranges[eligible].0.contains(&range.start) {
                continue;
            }
            if let Some(end) = plain_ranges[eligible].1 {
                range.end = range.end.min(end);
            }
            // Escaped constructs keep their source rendering and do not gain a link.
            let preceding = text.as_bytes()[..range.start]
                .iter()
                .rev()
                .take_while(|b| **b == b'\\')
                .count();
            if preceding % 2 != 0 {
                continue;
            }
            let mut index = range.start;
            while index < range.end {
                if in_table
                    && bytes[index] == b'\\'
                    && index + 1 < range.end
                    && bytes[index + 1] == b'|'
                {
                    bytes[index] = b'x';
                    bytes[index + 1] = b'x';
                    index += 2;
                    continue;
                }
                if matches!(
                    bytes[index],
                    b'*' | b'_' | b'~' | b'`' | b'[' | b']' | b'\\' | b'&'
                ) {
                    bytes[index] = b'x';
                }
                index += 1;
            }
        }
    }
    String::from_utf8(bytes).expect("only ASCII markdown delimiters are replaced")
}

fn original_list_marker(source: &str, ordered: bool) -> Option<String> {
    let line = source.trim_start_matches(' ');
    let bytes = line.as_bytes();
    let end = if ordered {
        let digits = bytes
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        if digits == 0 || digits > 9 || !matches!(bytes.get(digits), Some(b'.' | b')')) {
            return None;
        }
        digits + 1
    } else if matches!(bytes.first(), Some(b'-' | b'+' | b'*')) {
        1
    } else {
        return None;
    };
    if bytes
        .get(end)
        .is_some_and(|byte| !byte.is_ascii_whitespace())
    {
        return None;
    }
    Some(format!("{} ", &line[..end]))
}

// Pulldown-cmark does not expose list looseness directly. Paragraph events
// identify ordinary loose lists; trailing blank lines identify block-only
// sibling items. Record it before rendering so every pair is spaced alike.
fn loose_list_offsets(text: &str, options: Options) -> std::collections::HashSet<usize> {
    let mut loose = std::collections::HashSet::new();
    let mut lists: Vec<(usize, usize, bool)> = Vec::new();
    let mut quote_depth = 0usize;
    for (event, range) in Parser::new_ext(text, options).into_offset_iter() {
        match event {
            Event::Start(Tag::List(_)) => lists.push((range.start, quote_depth, false)),
            Event::End(TagEnd::List(_)) => {
                lists.pop();
            }
            Event::Start(Tag::Item) => {
                if let Some((offset, _, previous_blank)) = lists.last_mut() {
                    if *previous_blank {
                        loose.insert(*offset);
                    }
                    *previous_blank = false;
                }
            }
            Event::End(TagEnd::Item) => {
                if let Some((_, list_quote_depth, previous_blank)) = lists.last_mut() {
                    // Item ranges include blank lines between sibling items.
                    // Inspect only the trailing line, not blank lines inside
                    // fenced code or a nested blockquote.
                    let mut lines = text[range].split('\n').rev();
                    *previous_blank = lines.next() == Some("")
                        && lines
                            .next()
                            .is_some_and(|line| blank_list_separator(line, *list_quote_depth));
                }
            }
            Event::Start(Tag::BlockQuote(_)) => quote_depth += 1,
            Event::End(TagEnd::BlockQuote(_)) => quote_depth -= 1,
            Event::Start(Tag::Paragraph) => {
                if let Some(&(offset, list_quote_depth, _)) = lists.last()
                    && quote_depth == list_quote_depth
                {
                    loose.insert(offset);
                }
            }
            _ => {}
        }
    }
    loose
}

fn blank_list_separator(line: &str, quote_depth: usize) -> bool {
    let mut rest = line.trim_matches([' ', '\t', '\r']);
    if rest.is_empty() {
        return true;
    }
    for _ in 0..quote_depth {
        let Some(after) = rest.strip_prefix('>') else {
            return false;
        };
        rest = after.trim_start_matches([' ', '\t']);
    }
    rest.is_empty()
}

#[derive(Clone, Copy)]
struct MarkdownOptions<'a> {
    mermaid: super::mermaid::Mermaid,
    hyperlinks: bool,
    link_cwd: Option<&'a Path>,
    show_link_urls: bool,
    preserve_source: bool,
    code_block_indent: &'a str,
    terminal_block: bool,
}

fn message_markdown(
    text: &TranscriptMarkdown,
    theme: &Theme,
    width: usize,
    options: TranscriptOptions<'_>,
    mut cache: Option<&mut StreamingMarkdownCache>,
) -> Vec<Line> {
    let source = text.at_width(width);
    if source != text.original
        && let Some(cache) = cache.take()
    {
        cache.clear();
    }
    transcript_markdown_cached(source, theme, width, options, false, cache)
}

fn transcript_markdown(
    text: &str,
    theme: &Theme,
    width: usize,
    options: TranscriptOptions<'_>,
    preserve_source: bool,
) -> Vec<Line> {
    transcript_markdown_cached(text, theme, width, options, preserve_source, None)
}

fn transcript_markdown_cached(
    text: &str,
    theme: &Theme,
    width: usize,
    options: TranscriptOptions<'_>,
    preserve_source: bool,
    cache: Option<&mut StreamingMarkdownCache>,
) -> Vec<Line> {
    render_markdown(
        text,
        theme,
        width,
        0,
        MarkdownOptions {
            mermaid: options.mermaid,
            hyperlinks: options.hyperlinks,
            link_cwd: options.link_cwd,
            show_link_urls: options.show_link_urls,
            preserve_source,
            code_block_indent: options
                .code_block_indent
                .unwrap_or(crate::config::DEFAULT_CODE_BLOCK_INDENT),
            terminal_block: true,
        },
        cache,
    )
}

#[cfg(test)]
fn markdown_at_depth(
    text: &str,
    theme: &Theme,
    width: usize,
    depth: usize,
    mermaid: super::mermaid::Mermaid,
    hyperlinks: bool,
    preserve_source: bool,
) -> Vec<Line> {
    render_markdown(
        text,
        theme,
        width,
        depth,
        MarkdownOptions {
            mermaid,
            hyperlinks,
            link_cwd: None,
            show_link_urls: false,
            preserve_source,
            code_block_indent: crate::config::DEFAULT_CODE_BLOCK_INDENT,
            terminal_block: true,
        },
        None,
    )
}

fn render_markdown(
    raw: &str,
    theme: &Theme,
    width: usize,
    depth: usize,
    markdown: MarkdownOptions<'_>,
    cache: Option<&mut StreamingMarkdownCache>,
) -> Vec<Line> {
    let text = raw;
    // Pi expands tabs before lexing Markdown, including fenced code. Use the
    // same normalized text for block parsing and reference definitions.
    let normalized = text
        .contains('\r')
        .then(|| text.replace("\r\n", "\n").replace('\r', "\n"));
    let text = normalized.as_deref().unwrap_or(text);
    let expanded = text.contains('\t').then(|| text.replace('\t', "   "));
    let text = expanded.as_deref().unwrap_or(text);
    let parsed = super::markdown_lists::normalize_nested_ordered(text);
    let sanitized = super::math_blocks::reference_source(&parsed);
    let reference_source = sanitized.as_ref();
    markdown_at_depth_with_refs(
        (text, &parsed, reference_source),
        theme,
        width,
        depth,
        markdown,
        cache.map(|cache| (raw, cache)),
    )
}

fn markdown_at_depth_with_refs(
    (text, parsed, reference_source): (&str, &str, &str),
    theme: &Theme,
    width: usize,
    depth: usize,
    markdown: MarkdownOptions<'_>,
    streaming: Option<(&str, &mut StreamingMarkdownCache)>,
) -> Vec<Line> {
    let parsed = super::markdown_spaces::inline_indented_comments(parsed);
    let parsed = parsed.as_ref();
    if let Some(lines) = markdown_with_block_spacing(
        (text, parsed, reference_source),
        theme,
        width,
        depth,
        markdown,
        streaming,
    ) {
        return lines;
    }
    let blocks = super::math_blocks::top_level(parsed);
    if blocks.is_empty()
        || blocks.len() > 64
        || text.len().saturating_mul(blocks.len() + 1) > 1024 * 1024
    {
        return markdown_plain_at_depth(
            (text, parsed, reference_source),
            theme,
            width,
            depth,
            markdown,
            None,
        );
    }
    let mut lines = Vec::new();
    let mut start = 0;
    for block in &blocks {
        let segment = masked_math_segment(parsed, start..block.source.start);
        let before = markdown_plain_at_depth(
            (text, &segment, reference_source),
            theme,
            width,
            depth,
            markdown,
            Some(block.source.start),
        );
        append_math_section(&mut lines, before);
        let raw = &text[block.source.clone()];
        let expression = super::math_parser::trim_js(&text[block.content.clone()]);
        let rendered = (!block.pending)
            .then(|| super::math_parser::render(expression, true))
            .flatten()
            .filter(|value| value.lines().all(|line| text_width(line) <= width))
            .unwrap_or_else(|| super::math_parser::trim_js(raw).to_owned());
        append_math_section(
            &mut lines,
            wrap(&[Span::themed(rendered, theme, "text")], width),
        );
        start = block.source.end;
    }
    let segment = masked_math_segment(parsed, start..text.len());
    let after = markdown_plain_at_depth(
        (text, &segment, reference_source),
        theme,
        width,
        depth,
        markdown,
        None,
    );
    append_math_section(&mut lines, after);
    lines
}

const MAX_BLOCK_SPACING_WORK: usize = 8 * 1024 * 1024;

// Render source-ordered blocks and explicit space tokens. The complete source
// retains its offsets while references resolve against the complete source.
// The bounded fallback uses the existing
// renderer when a source is too large to inventory or render block by block.
fn markdown_with_block_spacing(
    (text, parsed, reference_source): (&str, &str, &str),
    theme: &Theme,
    width: usize,
    depth: usize,
    markdown: MarkdownOptions<'_>,
    streaming: Option<(&str, &mut StreamingMarkdownCache)>,
) -> Option<Vec<Line>> {
    use super::markdown_spaces::{BlockFlavor, BlockTokenKind};
    if text.trim().is_empty() {
        if let Some((_, cache)) = streaming {
            cache.clear();
        }
        return Some(Vec::new());
    }
    let mut reuse = streaming.and_then(|(raw, cache)| {
        cache.begin(
            raw,
            (text, parsed, reference_source),
            theme,
            width,
            markdown,
        )
    });
    let mut tokens = super::markdown_spaces::block_inventory(parsed)?;
    for index in (0..tokens.len()).rev() {
        let Some(token) = tokens.get(index) else {
            continue;
        };
        if token.kind != BlockTokenKind::Block(BlockFlavor::Html)
            || !strip_html_comments(&text[token.range.clone()])
                .trim()
                .is_empty()
        {
            continue;
        }
        tokens.remove(index);
        let space_before = index != 0 && tokens[index - 1].kind == BlockTokenKind::Space;
        let space_after = tokens
            .get(index)
            .is_some_and(|token| token.kind == BlockTokenKind::Space);
        if space_after && (index == 0 || space_before) {
            tokens.remove(index);
        } else if index == tokens.len() && space_before {
            tokens.remove(index - 1);
        }
    }
    if !tokens.iter().any(|token| {
        matches!(
            token.kind,
            BlockTokenKind::Space | BlockTokenKind::Definition
        )
    }) {
        return None;
    }
    let count = tokens
        .iter()
        .filter(|token| matches!(token.kind, BlockTokenKind::Block(_) | BlockTokenKind::Math))
        .count();
    if tokens.len() > 1024 || text.len().saturating_mul(count) > 1024 * 1024 {
        return None;
    }
    let last = reuse.as_ref().and_then(|_| {
        tokens.iter().rposition(|token| {
            matches!(token.kind, BlockTokenKind::Block(_) | BlockTokenKind::Math)
        })
    });
    if let Some(frame) = &reuse
        && (tokens.iter().any(|token| {
            matches!(
                token.kind,
                BlockTokenKind::Math | BlockTokenKind::Definition
            )
        }) || !tokens[..last.unwrap_or(0)].iter().any(|token| {
            token.kind == BlockTokenKind::Block(BlockFlavor::Paragraph)
                && frame.candidate(&token.range)
        }) || !empty_streaming_references(reference_source))
    {
        reuse = None;
    }
    // Every block scans the whole source. Bound that by size, not elapsed time,
    // so a slow redraw keeps the same blank lines as a fast one.
    if tokens.len().saturating_mul(text.len()) > MAX_BLOCK_SPACING_WORK {
        return None;
    }
    let mut lines = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        match token.kind {
            BlockTokenKind::Space => lines.push(Line::default()),
            BlockTokenKind::Definition => {}
            BlockTokenKind::Math => {
                let expression =
                    super::math_parser::trim_js(text.get(token.math_content.clone()?)?);
                let rendered = (!token.pending)
                    .then(|| super::math_parser::render(expression, true))
                    .flatten()
                    .filter(|value| value.lines().all(|line| text_width(line) <= width))
                    .unwrap_or_else(|| {
                        super::math_parser::trim_js(&text[token.range.clone()]).to_owned()
                    });
                lines.extend(wrap(&[Span::themed(rendered, theme, "text")], width));
            }
            BlockTokenKind::Block(flavor) => {
                let render = || {
                    let masked = masked_math_segment(parsed, token.range.clone());
                    markdown_plain_at_depth(
                        (text, &masked, reference_source),
                        theme,
                        width,
                        depth,
                        markdown,
                        None,
                    )
                };
                let mut block_lines = if flavor == BlockFlavor::Paragraph
                    && last.is_some_and(|last| index < last)
                    && let Some(frame) = &mut reuse
                    && frame.candidate(&token.range)
                {
                    frame.block(token.range.clone(), render)
                } else {
                    render()
                };
                // Masking preserves source newlines after the HTML token for
                // offset stability; Marked trims them from HTML output.
                if flavor == BlockFlavor::Html {
                    while block_lines
                        .last()
                        .is_some_and(|line| line.spans.iter().all(|span| span.text.is_empty()))
                    {
                        block_lines.pop();
                    }
                }
                lines.extend(block_lines);
            }
        }
        let next = tokens.get(index + 1).map(|token| token.kind);
        let auto_space = match token.kind {
            BlockTokenKind::Math | BlockTokenKind::Block(BlockFlavor::Other) => true,
            BlockTokenKind::Block(BlockFlavor::Paragraph) => {
                !matches!(next, Some(BlockTokenKind::Block(BlockFlavor::List)))
            }
            _ => false,
        };
        if auto_space && next.is_some() && next != Some(BlockTokenKind::Space) {
            lines.push(Line::default());
        }
    }
    if lines.is_empty() {
        lines.push(Line::default());
    }
    if let Some(frame) = reuse {
        frame.finish();
    }
    Some(lines)
}

fn empty_streaming_references(source: &str) -> bool {
    if !source.as_bytes().contains(&b'[') {
        return true;
    }
    // Only the empty authoritative map is reusable. Leave footnote syntax
    // to the ordinary renderer even when it has no link definitions.
    !source.as_bytes().windows(2).any(|bytes| bytes == b"[^")
        && Parser::new_ext(source, Options::ENABLE_TABLES | Options::ENABLE_TASKLISTS)
            .reference_definitions()
            .iter()
            .next()
            .is_none()
}

// Preserve offsets into the original message. Reference links are resolved
// separately against the whole document, without copying container contents.
fn masked_math_segment(text: &str, segment: Range<usize>) -> String {
    let mut bytes: Vec<_> = text
        .bytes()
        .map(|b| if matches!(b, b'\n' | b'\r') { b } else { b' ' })
        .collect();
    bytes[segment.clone()].copy_from_slice(&text.as_bytes()[segment]);
    String::from_utf8(bytes).expect("masks preserve UTF-8 boundaries")
}

fn append_math_section(output: &mut Vec<Line>, mut next: Vec<Line>) {
    if next.is_empty() {
        return;
    }
    if !output.is_empty()
        && output
            .last()
            .is_some_and(|line| line.spans.iter().any(|span| !span.text.is_empty()))
    {
        output.push(Line::default());
    }
    output.append(&mut next);
}

// Replace only complete inline events within list math ranges. Containers stay
// intact so the usual list marker and continuation indentation are retained.
fn insert_list_math(
    events: Vec<(Event<'static>, Range<usize>)>,
    blocks: &[super::math_blocks::ListMathBlock],
    source: &str,
) -> Vec<(Event<'static>, Range<usize>)> {
    if events.len().saturating_mul(blocks.len()) > 100_000 || super::strike::frame_expired() {
        return events;
    }
    let container = |event: &Event<'_>| {
        matches!(
            event,
            Event::Start(Tag::List(_) | Tag::Item | Tag::Paragraph)
                | Event::End(TagEnd::List(_) | TagEnd::Item | TagEnd::Paragraph)
        )
    };
    for block in blocks {
        let mut found = false;
        for (event, range) in &events {
            if container(event)
                || range.end <= block.source.start
                || range.start >= block.source.end
            {
                continue;
            }
            if range.start < block.source.start || range.end > block.source.end {
                return events;
            }
            found = true;
        }
        if !found {
            return events;
        }
    }
    let mut output: Vec<(Event<'static>, Range<usize>)> = Vec::with_capacity(events.len());
    let mut inserted = vec![false; blocks.len()];
    let mut after_math = false;
    for (mut event, mut range) in events {
        if !container(&event)
            && let Some((index, block)) = blocks
                .iter()
                .enumerate()
                .find(|(_, block)| range.start < block.source.end && block.source.start < range.end)
        {
            if !inserted[index] {
                if let Some((Event::Text(value), previous)) = output.last_mut()
                    && value.ends_with('\n')
                {
                    *value = value[..value.len() - 1].to_owned().into();
                    while previous.end > previous.start
                        && matches!(source.as_bytes()[previous.end - 1], b' ' | b'\t')
                    {
                        previous.end -= 1;
                    }
                    if previous.end > previous.start && source.as_bytes()[previous.end - 1] == b'\n'
                    {
                        previous.end -= 1;
                    }
                } else if matches!(output.last(), Some((Event::SoftBreak, _))) {
                    output.pop();
                }
                output.push((
                    Event::DisplayMath(block.expression.clone().into()),
                    block.source.clone(),
                ));
                inserted[index] = true;
                after_math = true;
            }
            continue;
        }
        if after_math && !container(&event) {
            match &mut event {
                Event::SoftBreak if source[range.clone()].starts_with('\n') => {
                    after_math = false;
                    continue;
                }
                Event::Text(value) if value.starts_with('\n') => {
                    let rest = value[1..].to_owned();
                    range.start += 1;
                    while range.start < range.end
                        && matches!(source.as_bytes()[range.start], b' ' | b'\t')
                    {
                        range.start += 1;
                    }
                    *value = rest.into();
                }
                _ => {}
            }
            after_math = false;
        }
        if matches!(event, Event::End(TagEnd::Item)) {
            after_math = false;
        }
        output.push((event, range));
    }
    output
}

// Pi unescapes punctuation in the info string but displays entity references literally.
fn fence_info(source: &str) -> String {
    let opening = source.lines().next().unwrap_or("");
    let Some(marker @ ('`' | '~')) = opening.chars().next() else {
        return String::new();
    };
    let info = super::math_parser::trim_js(opening.trim_start_matches(marker));
    let mut chars = info.chars().peekable();
    let mut label = String::with_capacity(info.len());
    while let Some(ch) = chars.next() {
        if ch == '\\' && chars.peek().is_some_and(char::is_ascii_punctuation) {
            label.extend(chars.next());
        } else {
            label.push(ch);
        }
    }
    label
}

// Keep raw terminal operations out of the transcript. Like Pi's ANSI wrapper,
// style and hyperlinks carry across the words and rows that use them.
fn fence_label(info: &str, theme: &Theme, hyperlinks: bool) -> Vec<Span> {
    const ESCAPES: [char; 7] = [
        '\x1b', '\u{9b}', '\u{9d}', '\u{9f}', '\u{90}', '\u{98}', '\u{9e}',
    ];
    let Some(start) = info.find(ESCAPES) else {
        return vec![Span::themed(
            format!("```{info}"),
            theme,
            "mdCodeBlockBorder",
        )];
    };

    let prefix = Span::themed(format!("```{}", &info[..start]), theme, "mdCodeBlockBorder");
    let mut style = prefix.fragment(String::new(), None);
    let mut spans = vec![prefix];
    let mut remaining = &info[start..];
    while !remaining.is_empty() {
        let (kind, payload, tail) = fence_escape(remaining);
        match kind {
            'm' => apply_fence_sgr(&mut style, payload),
            ']' => {
                if let Some((params, url)) =
                    payload.strip_prefix("8;").and_then(|s| s.split_once(';'))
                {
                    style.hyperlink = osc8_destination(hyperlinks, url);
                    let terminator = if remaining[..remaining.len() - tail.len()].ends_with('\x07')
                    {
                        "\x07"
                    } else {
                        "\x1b\\"
                    };
                    // Long parameters are repeated on every wrapped row.
                    // Keep the destination usable while bounding that output.
                    const MAX_OSC8_PARAMS_BYTES: usize = 256;
                    style.osc8 = style.hyperlink.as_ref().and_then(|_| {
                        (!params.chars().any(char::is_control)).then(|| {
                            Arc::new(Osc8 {
                                params: if params.len() <= MAX_OSC8_PARAMS_BYTES {
                                    params.to_owned()
                                } else {
                                    String::new()
                                },
                                terminator,
                            })
                        })
                    });
                    if style.osc8.is_none() {
                        style.hyperlink = None;
                    }
                }
            }
            _ => {}
        }
        let end = tail.find(ESCAPES).unwrap_or(tail.len());
        style.set_source(&tail[..end]);
        if !style.text.is_empty() {
            spans.push(style.clone());
        } else if let Some(raw) = &style.search_text {
            // A style change around a search-only control must not create an
            // empty span that bypasses word wrapping.
            let previous = spans.last_mut().unwrap();
            let source = previous
                .search_text
                .get_or_insert_with(|| previous.text.clone());
            source.push_str(raw);
        }
        remaining = &tail[end..];
    }
    join_split_graphemes(spans)
}

// A terminal grapheme can contain an escape between its code points. Apply
// the style at its first code point to the complete grapheme, so both wrapping
// and drawing measure the same cells.
fn join_split_graphemes(spans: Vec<Span>) -> Vec<Span> {
    let text: String = spans.iter().map(|span| span.text.as_str()).collect();
    let mut boundaries = spans
        .iter()
        .scan(0, |offset, span| {
            *offset += span.text.len();
            Some(*offset)
        })
        .peekable();
    let mut crossing = Vec::new();
    for (start, glyph) in text.grapheme_indices(true) {
        let end = start + glyph.len();
        while boundaries.peek().is_some_and(|boundary| *boundary <= start) {
            boundaries.next();
        }
        if boundaries.peek().is_some_and(|boundary| *boundary < end) {
            crossing.push(start..end);
        }
    }
    if crossing.is_empty() {
        return spans;
    }
    let mut output = Vec::new();
    let mut index = 0;
    let mut span_start = 0;
    let mut position = 0;
    let mut cursor = SearchCursor::new(&spans[0]);
    let mut consume = |end: usize, merge: bool| {
        let mut merged: Option<Span> = None;
        while position < end {
            let span = &spans[index];
            let span_end = span_start + span.text.len();
            if position == span_end {
                index += 1;
                span_start = span_end;
                cursor = SearchCursor::new(&spans[index]);
                continue;
            }
            let chunk_end = end.min(span_end);
            let range = position - span_start..chunk_end - span_start;
            let raw = cursor.take(range.end);
            let piece = &span.text[range];
            if merge {
                let current = merged.get_or_insert_with(|| span.fragment(String::new(), None));
                if raw.is_some_and(|source| source.contains('\u{85}'))
                    && current.search_text.is_none()
                {
                    current.search_text = Some(current.text.clone());
                }
                if let Some(source) = &mut current.search_text {
                    source.push_str(raw.unwrap_or(piece));
                }
                current.text.push_str(piece);
            } else {
                output.push(
                    span.fragment(
                        piece.to_owned(),
                        raw.filter(|source| source.contains('\u{85}'))
                            .map(str::to_owned),
                    ),
                );
            }
            position = chunk_end;
        }
        if let Some(span) = merged {
            output.push(span);
        }
    };
    for range in crossing {
        consume(range.start, false);
        consume(range.end, true);
    }
    consume(text.len(), false);
    output
}

// Recognize complete CSI and control strings even when they have no visual
// effect. Discard an unfinished sequence at the end of a streamed label.
fn fence_escape(source: &str) -> (char, &str, &str) {
    let mut chars = source.chars();
    let kind = match chars.next().unwrap() {
        '\u{9b}' => '[',
        '\u{9d}' => ']',
        '\u{9f}' => '_',
        '\u{90}' => 'P',
        '\u{98}' => 'X',
        '\u{9e}' => '^',
        _ => match chars.next() {
            Some(kind @ ('[' | ']' | '_' | 'P' | 'X' | '^')) => kind,
            _ => {
                let tail = &source[1..];
                let end = tail
                    .bytes()
                    .take_while(|b| (0x20..=0x2f).contains(b))
                    .count();
                let final_byte = usize::from(
                    tail.as_bytes()
                        .get(end)
                        .is_some_and(|b| (0x30..=0x7e).contains(b)),
                );
                return ('\0', "", &tail[end + final_byte..]);
            }
        },
    };
    let body = chars.as_str();
    if kind == '[' {
        let end = body
            .bytes()
            .take_while(|b| (0x20..=0x3f).contains(b))
            .count();
        if let Some(&byte @ (0x40..=0x7e)) = body.as_bytes().get(end) {
            let kind = if byte == b'm' { 'm' } else { '\0' };
            return (kind, &body[..end], &body[end + 1..]);
        }
        return ('\0', "", &body[end..]);
    }
    for (offset, ch) in body.char_indices() {
        match ch {
            '\x07' | '\u{9c}' => return (kind, &body[..offset], &body[offset + ch.len_utf8()..]),
            '\x1b' => {
                return if let Some(tail) = body[offset..].strip_prefix("\x1b\\") {
                    (kind, &body[..offset], tail)
                } else {
                    ('\0', "", &body[offset..])
                };
            }
            _ => {}
        }
    }
    ('\0', "", "")
}

fn apply_fence_sgr(style: &mut Span, params: &str) {
    let mut normalized = String::new();
    for (index, part) in params.split(';').enumerate() {
        if index > 0 {
            normalized.push(';');
        }
        if part.contains(':') {
            let fields: Vec<_> = part.split(':').collect();
            match fields.as_slice() {
                [channel @ ("38" | "48"), "2", r, g, b]
                | [channel @ ("38" | "48"), "2", "", r, g, b] => {
                    normalized.push_str(&format!("{channel};2;{r};{g};{b}"));
                }
                [channel @ ("38" | "48"), "5", value] => {
                    normalized.push_str(&format!("{channel};5;{value}"));
                }
                _ => return,
            }
        } else {
            normalized.push_str(part);
        }
    }
    if !normalized.bytes().all(|b| b.is_ascii_digit() || b == b';') {
        return;
    }
    let mut params = normalized
        .split(';')
        .map(|p| if p.is_empty() { Ok(0) } else { p.parse::<u8>() });
    while let Some(code) = params.next() {
        let Ok(code) = code else { continue };
        match code {
            0 => {
                let hyperlink = style.hyperlink.take();
                let osc8 = style.osc8.take();
                *style = Span::new("", Color::Reset);
                style.hyperlink = hyperlink;
                style.osc8 = osc8;
            }
            1 => style.bold = true,
            2 => style.dim = true,
            3 => style.italic = true,
            4 => style.underline = true,
            5 | 6 => style.blink = true,
            7 => style.inverse = true,
            8 => style.hidden = true,
            9 => style.strikethrough = true,
            21 => style.bold = false,
            22 => {
                style.bold = false;
                style.dim = false;
            }
            23 => style.italic = false,
            24 => style.underline = false,
            25 => style.blink = false,
            27 => style.inverse = false,
            28 => style.hidden = false,
            29 => style.strikethrough = false,
            30..=37 => style.color = Color::AnsiValue(code - 30),
            39 => style.color = Color::Reset,
            40..=47 => style.background = Some(Color::AnsiValue(code - 40)),
            49 => style.background = Some(Color::Reset),
            90..=97 => style.color = Color::AnsiValue(code - 90 + 8),
            100..=107 => style.background = Some(Color::AnsiValue(code - 100 + 8)),
            38 | 48 => {
                let color = match params.next() {
                    Some(Ok(5)) => params.next().and_then(Result::ok).map(Color::AnsiValue),
                    Some(Ok(2)) => match (params.next(), params.next(), params.next()) {
                        (Some(Ok(r)), Some(Ok(g)), Some(Ok(b))) => Some(Color::Rgb { r, g, b }),
                        _ => None,
                    },
                    _ => None,
                };
                if let Some(color) = color {
                    if code == 38 {
                        style.color = color;
                        style.ansi_fg = true;
                    } else {
                        style.background = Some(color);
                        style.ansi_bg = true;
                    }
                }
            }
            _ => {}
        }
    }
}

// The parser treats a short closing fence as code until its final marker
// arrives. Ignore that last display row only at the end of the document.
fn trim_partial_closing_fence(source: &str, code: &mut String) {
    let Some(marker @ (b'`' | b'~')) = source.bytes().next() else {
        return;
    };
    let Some((_, tail)) = source.rsplit_once('\n') else {
        return;
    };
    let pending = code.rsplit('\n').next().unwrap_or("");
    let opening_len = source.bytes().take_while(|&byte| byte == marker).count();
    if !pending.is_empty()
        && pending.len() < opening_len
        && pending == tail.trim_start_matches(' ')
        && pending.bytes().all(|byte| byte == marker)
    {
        code.truncate(code.len() - pending.len());
    }
}

fn markdown_plain_at_depth(
    (text, parsed, reference_source): (&str, &str, &str),
    theme: &Theme,
    width: usize,
    depth: usize,
    markdown: MarkdownOptions<'_>,
    following_math_start: Option<usize>,
) -> Vec<Line> {
    let MarkdownOptions {
        mermaid,
        hyperlinks,
        link_cwd,
        show_link_urls,
        preserve_source,
        code_block_indent,
        terminal_block,
    } = markdown;
    let mut lines = Vec::new();
    let mut spans = Vec::new();
    let mut bold = 0usize;
    let mut italic = 0usize;
    let mut strikethrough = 0usize;
    let mut heading = 0usize;
    let mut quote_skip = 0usize;
    let mut code: Option<(String, String, bool)> = None;
    let mut code_text = String::new();
    let mut tilde_indent = None;
    let mut lists: Vec<(Option<u64>, bool, bool)> = Vec::new();
    let options = Options::ENABLE_TABLES | Options::ENABLE_TASKLISTS;
    let loose_lists = loose_list_offsets(parsed, options);
    let mut definition_ranges: Vec<_> = Parser::new_ext(parsed, options)
        .reference_definitions()
        .iter()
        .map(|(_, def)| def.span.clone())
        .collect();
    definition_ranges.sort_unstable_by_key(|range| range.start);
    let mut item_prefixes = Vec::new();
    let mut item_source_indents = Vec::new();
    let mut item_block_ends: Vec<Option<usize>> = Vec::new();
    let mut item_after_math = Vec::new();
    let mut item_reference_scan_work = 0usize;
    let mut list_code_start = None;
    let mut table: Option<Table> = None;
    let mut table_cell_start = None;
    let mut links = Vec::new();
    let mut previous_paragraph_end = None;
    let mut paragraph_gap_comments = Vec::new();
    let paragraph_spacing = |end, start, comments: &[Range<usize>], next_is_list| {
        paragraph_gap_blank_rows(parsed, end..start, &definition_ranges, comments, next_is_list)
    };
    let mut last_heading_separator = None;
    let mut last_code_separator = None;
    let mut last_rule_separator = None;
    let comment_prefix = super::markdown_spaces::INLINE_COMMENT_PREFIX;
    let restore_comment_spaces = parsed.contains(comment_prefix) && !text.contains(comment_prefix);
    let protected_text = protect_bare_links(parsed, options, reference_source);
    let list_math = super::math_blocks::list_blocks(parsed);
    let mut events = insert_list_math(
        super::strike::events(parsed, &protected_text, options, reference_source),
        &list_math,
        parsed,
    )
    .into_iter()
    .peekable();
    let mut trim_after_comment = false;
    while let Some((mut event, mut range)) = events.next() {
        if quote_skip > 0 {
            match event {
                Event::Start(Tag::BlockQuote(_)) => quote_skip += 1,
                Event::End(TagEnd::BlockQuote(_)) => quote_skip -= 1,
                _ => {}
            }
            continue;
        }
        if let Event::InlineHtml(html) = &event
            && html.starts_with("<!--")
        {
            let before = &text[..range.start];
            trim_after_comment = trim_after_comment
                || before.ends_with([' ', '\t', '\n'])
                || spans.is_empty()
                || (spans.len() == 1 && spans.first() == item_prefixes.last());
            continue;
        }
        if std::mem::take(&mut trim_after_comment)
            && let Event::Text(value) = &mut event
        {
            let trimmed = value.trim_start_matches([' ', '\t']);
            if trimmed.is_empty() {
                trim_after_comment = true;
                continue;
            }
            range.start += value.len() - trimmed.len();
            *value = trimmed.to_owned().into();
        }
        let html = if matches!(&event, Event::Start(Tag::HtmlBlock))
            && text[range.clone()].contains("<!--")
        {
            let mut html = String::new();
            for (part, _) in events.by_ref() {
                match part {
                    Event::Html(value) => html.push_str(&value),
                    Event::End(TagEnd::HtmlBlock) => break,
                    _ => {}
                }
            }
            let html = strip_html_comments(&html);
            let html = html.trim();
            if html.is_empty() {
                if lists.is_empty() && previous_paragraph_end.is_some() {
                    paragraph_gap_comments.push(include_line_indent(parsed, range.start)..range.end);
                }
                continue;
            }
            Some(html.to_owned())
        } else {
            None
        };
        // Pulldown omits space and reference-definition tokens inside items.
        // Recover the blank runs between direct item blocks from their source ranges.
        let starts_item_block = html.is_some()
            || matches!(
                &event,
                Event::Start(
                    Tag::Paragraph
                        | Tag::CodeBlock(_)
                        | Tag::Heading { .. }
                        | Tag::BlockQuote(_)
                        | Tag::List(_)
                ) | Event::Rule
            );
        if starts_item_block
            && !item_after_math.last().copied().unwrap_or(false)
            && let Some(Some(end)) = item_block_ends.last().copied()
            && end <= range.start
            && (!matches!(&event, Event::Start(Tag::List(_)))
                || text[end..range.start]
                    .bytes()
                    .filter(|byte| *byte == b'\n')
                    .count()
                    >= if text[..end].ends_with('\n') { 1 } else { 2 })
        {
            let gap = &text[end..range.start];
            let gap = if html.is_some() {
                gap.trim_end_matches([' ', '\t'])
            } else {
                gap
            };
            let without_comments = strip_html_comments(gap);
            // Collapse spacing across a comment-only gap. Keep reference
            // definitions and their source spacing when they share the gap.
            let gap = if without_comments.trim().is_empty() {
                without_comments.as_ref()
            } else {
                gap
            };
            let mut blank = false;
            // Ignore the indentation of the next block. Only complete
            // intervening lines can represent blank rows.
            for line in gap.split_inclusive('\n') {
                if line.ends_with('\n') && line.trim().is_empty() {
                    if !blank {
                        lines.push(Line::default());
                    }
                    blank = true;
                } else {
                    blank = false;
                }
            }
        }
        if starts_item_block && let Some(after_math) = item_after_math.last_mut() {
            *after_math = false;
        }
        // Handle the paragraph gap before dispatching the next visible block.
        // A comment-only HTML block has already been skipped above.
        let starts_block = matches!(
            &event,
            Event::Start(
                Tag::Paragraph
                    | Tag::Heading { .. }
                    | Tag::BlockQuote(_)
                    | Tag::CodeBlock(_)
                    | Tag::List(_)
                    | Tag::Table(_)
                    | Tag::HtmlBlock
            ) | Event::Rule
        );
        let paragraph_gap_rows = if lists.is_empty() && starts_block {
            let rows = previous_paragraph_end.take().and_then(|end| {
                paragraph_spacing(
                    end,
                    include_line_indent(parsed, range.start),
                    &paragraph_gap_comments,
                    matches!(&event, Event::Start(Tag::List(_))),
                )
            });
            paragraph_gap_comments.clear();
            rows
        } else {
            None
        };
        if let Some(rows) = paragraph_gap_rows {
            lines.resize_with(lines.len() + rows, Line::default);
        }
        if let Some(html) = html {
            // Preserve a leading item marker, but finish any preceding text
            // before drawing the visible remainder of this HTML block.
            let prefix = item_prefixes.last();
            if !prefix.is_some_and(|prefix| spans.as_slice() == std::slice::from_ref(prefix)) {
                flush(&mut spans, &mut lines, width, prefix);
            }
            spans.push(Span::themed(html, theme, "text"));
            flush(&mut spans, &mut lines, width, prefix);
            if let Some(end) = item_block_ends.last_mut() {
                *end = Some(range.end);
            }
            continue;
        }
        let is_text = matches!(&event, Event::Text(_));
        match event {
            Event::Start(Tag::Paragraph) if lists.is_empty() => {
                let start = include_line_indent(text, range.start);
                if start != range.start {
                    spans.push(Span::themed(&text[start..range.start], theme, "text"));
                }
            }
            Event::Start(Tag::Table(alignments)) => {
                flush(&mut spans, &mut lines, width, item_prefixes.last());
                if lists.is_empty()
                    && paragraph_gap_rows.is_none()
                    && lines
                        .last()
                        .is_some_and(|line| line.spans.iter().any(|span| !span.text.is_empty()))
                {
                    lines.push(Line::default());
                }
                table = Some(Table {
                    alignments,
                    ..Table::default()
                });
            }
            Event::Start(Tag::TableCell) => table_cell_start = Some(range.start),
            Event::End(TagEnd::TableCell) => {
                if let Some(table) = &mut table {
                    table.row.push(std::mem::take(&mut spans));
                }
                table_cell_start = None;
            }
            Event::End(TagEnd::TableHead | TagEnd::TableRow) => {
                if let Some(table) = &mut table {
                    table.finish_row(matches!(event, Event::End(TagEnd::TableHead)));
                }
            }
            Event::End(TagEnd::Table) => {
                if let Some(table) = table.take() {
                    lines.extend(table.render(theme, width));
                }
            }
            Event::Start(Tag::Link { link_type, dest_url, id, .. }) => {
                // Pulldown gives us the mailbox itself for angle-bracketed email.
                let email_autolink = link_type == pulldown_cmark::LinkType::Email;
                let dest_url = if email_autolink {
                    email_href(&dest_url).into()
                } else {
                    dest_url
                };
                let raw_label = id.strip_prefix("\0pi-marked-label:").map(|label| {
                    if restore_comment_spaces {
                        label.replace(comment_prefix, " ")
                    } else {
                        label.to_owned()
                    }
                });
                let url = resolve_markdown_link(&dest_url, link_cwd);
                let openable = url.is_some();
                let hyperlink = url.and_then(|url| osc8_destination(hyperlinks, &url));
                links.push(MarkdownLink {
                    href: dest_url.into_string(),
                    label: String::new(),
                    raw_label,
                    openable,
                    email_autolink,
                    hyperlink,
                });
            }
            Event::End(TagEnd::Link) => {
                if let Some(link) = links.pop()
                    && !link.email_autolink
                    && let Some(target) = link_target(
                        link.raw_label.as_deref().unwrap_or(&link.label),
                        &link.href,
                        show_link_urls || !hyperlinks || !link.openable,
                    )
                {
                    let mut suffix = Span::themed(target, theme, "mdLinkUrl");
                    suffix.bold = bold > 0;
                    suffix.italic = italic > 0;
                    suffix.strikethrough = strikethrough > 0;
                    spans.push(suffix);
                }
            }
            Event::Start(Tag::Strikethrough) => strikethrough += 1,
            Event::End(TagEnd::Strikethrough) => strikethrough = strikethrough.saturating_sub(1),
            Event::Start(Tag::Strong) => bold += 1,
            Event::End(TagEnd::Strong) => bold = bold.saturating_sub(1),
            Event::Start(Tag::Emphasis) => italic += 1,
            Event::End(TagEnd::Emphasis) => italic = italic.saturating_sub(1),
            Event::Start(Tag::Heading { level, .. }) => {
                if !item_prefixes
                    .last()
                    .is_some_and(|prefix| spans.as_slice() == [prefix.clone()])
                {
                    flush(&mut spans, &mut lines, width, item_prefixes.last());
                }
                heading = level as usize;
                if heading >= 3 {
                    let mut prefix =
                        Span::themed(format!("{} ", "#".repeat(heading)), theme, "mdHeading");
                    prefix.bold = true;
                    spans.push(prefix);
                }
            }
            Event::End(TagEnd::Heading(_)) => {
                heading = 0;
                flush(&mut spans, &mut lines, width, item_prefixes.last());
                if lists.is_empty() {
                    last_heading_separator = Some(lines.len());
                    lines.push(Line::default());
                } else if let Some(end) = item_block_ends.last_mut() {
                    *end = Some(range.end);
                }
            }
            Event::Start(Tag::CodeBlock(kind)) => {
                if let Some(prefix) = item_prefixes.last() {
                    let marker = spans.as_slice() == [prefix.clone()];
                    if marker {
                        spans.clear();
                    } else {
                        flush(&mut spans, &mut lines, width, item_prefixes.last());
                    }
                    let unclosed = matches!(&kind, CodeBlockKind::Fenced(_))
                        && super::markdown_spaces::unclosed_fence(&text[range.clone()]);
                    list_code_start = Some((lines.len(), marker, unclosed));
                }
                flush(&mut spans, &mut lines, width, item_prefixes.last());
                tilde_indent = (matches!(&kind, CodeBlockKind::Fenced(_))
                    && text[range.clone()].starts_with("~~~"))
                .then(|| {
                    let container = item_source_indents.last().map_or(0, |&(_, column)| column);
                    let opening = text[..range.start].rsplit('\n').next().unwrap_or("");
                    (container, opening.len().saturating_sub(container))
                })
                .filter(|&(_, indent)| indent != 0);
                code = Some(match kind {
                    CodeBlockKind::Fenced(language) => (
                        fence_info(&text[range.clone()]),
                        language.into_string(),
                        true,
                    ),
                    CodeBlockKind::Indented => (String::new(), String::new(), false),
                });
            }
            Event::End(TagEnd::CodeBlock) => {
                if let Some((info, parsed_info, fenced)) = code.take() {
                    let block_width = width.saturating_sub(
                        item_prefixes
                            .last()
                            .map_or(0, |prefix| text_width(&prefix.text)),
                    );
                    if fenced && terminal_block && range.end == text.len() {
                        trim_partial_closing_fence(&text[range.clone()], &mut code_text);
                    }
                    let (art, warning) = if depth == 0
                        && lists.is_empty()
                        && parsed_info
                            .split_whitespace()
                            .next()
                            .is_some_and(|language| language.eq_ignore_ascii_case("mermaid"))
                    {
                        super::mermaid::render(&code_text, theme, width, mermaid)
                    } else {
                        (None, None)
                    };
                    if let Some(art) = art {
                        lines.extend(art);
                        code_text.clear();
                        continue;
                    }
                    lines.extend(wrap_words(
                        &fence_label(&info, theme, hyperlinks),
                        block_width,
                    ));
                    // Syntect's bundled grammars omit TypeScript and TSX. Use
                    // its JavaScript grammar for their shared syntax.
                    let syntax_language = if matches!(
                        info.to_ascii_lowercase().as_str(),
                        "ts" | "typescript" | "tsx"
                    ) {
                        "javascript"
                    } else {
                        &info
                    };
                    let syntax = (!syntax_language.chars().any(javascript_whitespace))
                        .then(|| SYNTAXES.find_syntax_by_token(syntax_language))
                        .flatten();
                    let mut highlighter =
                        syntax.map(|syntax| HighlightLines::new(syntax, &SYNTAX_THEME));
                    if list_code_start.is_some_and(|(_, _, unclosed)| unclosed) {
                        while code_text.ends_with("\n\n") {
                            code_text.pop();
                        }
                    }
                    let indent = clean(code_block_indent).replace('\n', "");
                    // Leave room for a wide code character when the block can fit one.
                    let indent_limit = block_width.saturating_sub(2);
                    let mut indent_width = 0;
                    let mut indent_end = 0;
                    for (offset, grapheme) in indent.grapheme_indices(true) {
                        let next_width = indent_width + grapheme_width(grapheme);
                        if next_width > indent_limit {
                            break;
                        }
                        indent_width = next_width;
                        indent_end = offset + grapheme.len();
                    }
                    let indent = Span::themed(&indent[..indent_end], theme, "mdCodeBlock");
                    for line in code_text
                        .split_inclusive('\n')
                        .chain(code_text.is_empty().then_some(""))
                    {
                        let display_line = line.strip_suffix('\n').unwrap_or(line);
                        let terminated;
                        let input = if line.ends_with('\n') {
                            line
                        } else {
                            terminated = format!("{line}\n");
                            &terminated
                        };
                        let pieces = highlighter
                            .as_mut()
                            .and_then(|highlighter| {
                                highlighter.highlight_line(input, &SYNTAXES).ok()
                            })
                            .map(|pieces| {
                                pieces
                                    .into_iter()
                                    .map(|(style, text)| {
                                        let role = usize::from(style.foreground.r)
                                            .checked_sub(1)
                                            .and_then(|index| SYNTAX_ROLES.get(index))
                                            .map_or("text", |(_, role)| *role);
                                        let mut span = Span::themed(
                                            text.strip_suffix('\n').unwrap_or(text),
                                            theme,
                                            role,
                                        );
                                        span.base_text = false;
                                        span
                                    })
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_else(|| {
                                vec![Span::themed(display_line, theme, "mdCodeBlock")]
                            });
                        for mut line in wrap(&pieces, block_width.saturating_sub(indent_width)) {
                            if indent_end > 0 {
                                line.spans.insert(0, indent.clone());
                            }
                            lines.push(line);
                        }
                    }
                    lines.extend(wrap(
                        &[Span::themed("```", theme, "mdCodeBlockBorder")],
                        block_width,
                    ));
                    if let Some(warning) = warning {
                        lines.extend(wrap(&[Span::themed(warning, theme, "warning")], width));
                    }
                    if let Some((start, marker, _)) = list_code_start.take() {
                        prefix_item_block(
                            &mut lines,
                            start,
                            item_prefixes.last().unwrap(),
                            marker,
                            width,
                        );
                    }
                    if let Some(end) = item_block_ends.last_mut() {
                        *end = Some(range.end);
                    }
                    if lists.is_empty() {
                        last_code_separator = Some(lines.len());
                        lines.push(Line::default());
                    }
                    code_text.clear();
                }
            }
            Event::Start(Tag::List(start)) => {
                let start = start.map(|value| {
                    super::markdown_lists::source_ordered_start(&text[range.clone()])
                        .unwrap_or(value)
                });
                lists.push((start, loose_lists.contains(&range.start), false));
            }
            Event::End(TagEnd::List(_)) => {
                lists.pop();
                // The nested list belongs to the parent item's preceding
                // block, so its internal gaps must not be counted again.
                if !lists.is_empty()
                    && let Some(end) = item_block_ends.last_mut()
                {
                    let trimmed =
                        text[range.clone()].trim_end_matches(|c: char| c.is_ascii_whitespace());
                    *end = Some(range.start + trimmed.len());
                }
            }
            Event::Start(Tag::Item) => {
                flush(&mut spans, &mut lines, width, item_prefixes.last());
                let ordered = matches!(lists.last(), Some((Some(_), _, _)));
                if let Some((_, loose, seen)) = lists.last_mut() {
                    if *loose && *seen {
                        lines.push(Line::default());
                    }
                    *seen = true;
                }
                let default_prefix = match lists.last_mut() {
                    Some((Some(index), _, _)) => {
                        let prefix = format!("{index}. ");
                        *index += 1;
                        prefix
                    }
                    _ => "- ".into(),
                };
                let prefix = if preserve_source {
                    original_list_marker(&text[range.clone()], ordered).unwrap_or(default_prefix)
                } else {
                    default_prefix
                };
                let prefix = Span::themed(
                    format!("{}{prefix}", "    ".repeat(lists.len().saturating_sub(1))),
                    theme,
                    "mdListBullet",
                );
                item_block_ends.push(None);
                item_after_math.push(false);
                item_prefixes.push(prefix.clone());
                let indent = super::strike::item_indent(parsed, range.start).unwrap_or(0);
                let line_start = parsed[..range.start]
                    .rfind('\n')
                    .map_or(0, |index| index + 1);
                item_source_indents.push((indent, range.start - line_start + indent));
                spans.push(prefix);
            }
            Event::Start(Tag::BlockQuote(_)) => {
                let marker = item_prefixes
                    .last()
                    .is_some_and(|prefix| spans.as_slice() == [prefix.clone()]);
                if marker {
                    spans.clear();
                }
                flush(&mut spans, &mut lines, width, item_prefixes.last());
                // The range indexes the original document; normalize only the
                // extracted quote before recursively parsing its local text.
                let quote = text[range.clone()]
                    .replace("\r\n", "\n")
                    .replace('\r', "\n");
                let quote_indent = item_source_indents
                    .last()
                    .map_or(3, |&(_, column)| column + 3);
                let body = quote
                    .lines()
                    .map(|line| {
                        let trimmed = line.trim_start_matches(' ');
                        if line.len() - trimmed.len() <= quote_indent {
                            trimmed
                                .strip_prefix('>')
                                .map(|line| line.strip_prefix([' ', '\t']).unwrap_or(line))
                                .unwrap_or(line)
                        } else {
                            line
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                let available_width = width
                    .saturating_sub(
                        item_prefixes
                            .last()
                            .map_or(0, |prefix| text_width(&prefix.text)),
                    )
                    .max(1);
                let bordered = available_width >= 3;
                let content_width = available_width.saturating_sub(if bordered { 2 } else { 0 });
                let mut quoted = if depth < 32 {
                    let parsed_body = super::markdown_lists::normalize_nested_ordered(&body);
                    markdown_at_depth_with_refs(
                        (&body, &parsed_body, reference_source),
                        theme,
                        content_width,
                        depth + 1,
                        MarkdownOptions {
                            terminal_block: terminal_block
                                && range.end == text.len()
                                && !text.ends_with('\n'),
                            ..markdown
                        },
                        None,
                    )
                } else {
                    wrap(&[Span::themed(body, theme, "mdQuote")], content_width)
                };
                if bordered {
                    while quoted
                        .last()
                        .is_some_and(|line| line.spans.iter().all(|span| span.text.is_empty()))
                    {
                        quoted.pop();
                    }
                }
                let block_start = lines.len();
                for mut line in quoted {
                    for span in &mut line.spans {
                        span.italic = true;
                        if span.base_text {
                            span.color = theme.color("mdQuote");
                            span.dim = theme.is_dim("mdQuote");
                            span.base_text = false;
                        }
                    }
                    if bordered {
                        line.spans
                            .insert(0, Span::themed("│ ", theme, "mdQuoteBorder"));
                    }
                    lines.push(line);
                }
                if let Some(prefix) = item_prefixes.last() {
                    if marker && lines.len() == block_start {
                        lines.push(Line {
                            spans: vec![prefix.clone()],
                            ..Line::default()
                        });
                    } else {
                        prefix_item_block(&mut lines, block_start, prefix, marker, width);
                    }
                    if let Some(end) = item_block_ends.last_mut() {
                        *end = Some(range.end);
                    }
                }
                quote_skip = 1;
            }
            Event::Text(content) | Event::Html(content) | Event::InlineHtml(content) => {
                if code.is_some() {
                    if let Some((container, indent)) = tilde_indent {
                        // Marked retains the indentation that Pulldown strips
                        // from tilde fences, beyond the enclosing list margin.
                        let skipped = text[..range.start]
                            .bytes()
                            .rev()
                            .take_while(|&byte| byte == b' ')
                            .count();
                        let spaces = skipped.saturating_sub(container).min(indent);
                        code_text.extend(std::iter::repeat_n(' ', spaces));
                    }
                    code_text.push_str(&content);
                } else {
                    let mut merged = content.into_string();
                    if is_text
                        && links.is_empty()
                        && protected_text.get(range.clone()) == Some(merged.as_str())
                    {
                        while let Some((Event::Text(next), next_range)) = events.peek() {
                            if next_range.start != range.end
                                || protected_text.get(next_range.clone()) != Some(next.as_ref())
                            {
                                break;
                            }
                            merged.push_str(next);
                            range.end = next_range.end;
                            events.next();
                        }
                        if protected_text[range.clone()] != text[range.clone()] {
                            merged = text[range.clone()].to_owned();
                        }
                    }
                    if restore_comment_spaces && merged.contains(comment_prefix) {
                        merged = merged.replace(comment_prefix, " ");
                    }
                    let preceding = text.as_bytes()[..range.start]
                        .iter()
                        .rev()
                        .take_while(|byte| **byte == b'\\')
                        .count();
                    let displayed = if preserve_source && preceding % 2 == 1 {
                        &text[range.start - 1..range.end]
                    } else if preserve_source && text[range.clone()].starts_with('\\') {
                        &text[range.clone()]
                    } else {
                        merged.as_str()
                    };
                    if let Some(link) = links.last_mut() {
                        link.label.push_str(displayed);
                    }
                    let openable = links.last().is_some_and(|link| link.openable);
                    let mut span = Span::themed(
                        displayed,
                        theme,
                        if heading > 0 {
                            "mdHeading"
                        } else if openable {
                            "mdLink"
                        } else {
                            "text"
                        },
                    );
                    span.bold = bold > 0 || heading > 0;
                    span.underline = heading == 1 || openable;
                    span.hyperlink = links
                        .last()
                        .and_then(|link| link.hyperlink.clone());
                    span.italic = italic > 0;
                    span.thinking_link = heading == 0 && openable;
                    span.strikethrough = strikethrough > 0;
                    if is_text
                        && links.is_empty()
                        && preceding % 2 == 0
                        && displayed == &text[range.clone()]
                    {
                        let mut cursor = 0;
                        for (link_range, url) in bare_links(displayed) {
                            let Some(mut url) = url else {
                                let mut plain = span.clone();
                                plain.set_source(&displayed[cursor..link_range.end]);
                                spans.push(plain);
                                cursor = link_range.end;
                                continue;
                            };
                            if url.starts_with("mailto:")
                                && has_email_prefix(
                                    text,
                                    range.start + link_range.start,
                                    table_cell_start.unwrap_or(0),
                                )
                            {
                                continue;
                            }
                            if cursor < link_range.start {
                                let mut plain = span.clone();
                                plain.set_source(&displayed[cursor..link_range.start]);
                                spans.push(plain);
                            }
                            let raw_label = &displayed[link_range.clone()];
                            let label = if table.is_some() {
                                url = url.replace("\\|", "|");
                                raw_label.replace("\\|", "|")
                            } else {
                                raw_label.to_owned()
                            };
                            let mut link = span.clone();
                            link.set_source(&label);
                            let resolved = resolve_markdown_link(&url, link_cwd);
                            let openable = resolved.is_some();
                            if let Some(resolved) = resolved {
                                link.color = theme.color("mdLink");
                                link.base_text = false;
                                link.thinking_link = heading == 0;
                                link.dim = theme.is_dim("mdLink");
                                link.underline = true;
                                link.hyperlink = osc8_destination(hyperlinks, &resolved);
                            }
                            spans.push(link);
                            if !url.starts_with("mailto:")
                                && let Some(target) = link_target(
                                    &label,
                                    &url,
                                    show_link_urls || !hyperlinks || !openable,
                                )
                            {
                                let mut suffix = Span::themed(target, theme, "mdLinkUrl");
                                suffix.bold = bold > 0;
                                suffix.italic = italic > 0;
                                suffix.strikethrough = strikethrough > 0;
                                spans.push(suffix);
                            }
                            cursor = link_range.end;
                        }
                        if cursor < displayed.len() {
                            span.set_source(&displayed[cursor..]);
                            spans.push(span);
                        }
                    } else {
                        spans.push(span);
                    }
                }
            }
            Event::InlineMath(raw) => {
                let rendered = super::math_tokenizer::inline(&raw)
                    .filter(|token| !token.pending && token.raw_len == raw.len())
                    .and_then(|token| super::math_parser::render(&raw[token.text], false))
                    .unwrap_or_else(|| raw.to_string());
                if let Some(link) = links.last_mut() {
                    link.label.push_str(&raw);
                }
                let openable = links.last().is_some_and(|link| link.openable);
                let mut span = Span::themed(
                    rendered,
                    theme,
                    if heading > 0 {
                        "mdHeading"
                    } else if openable {
                        "mdLink"
                    } else {
                        "text"
                    },
                );
                span.bold = bold > 0 || heading > 0;
                span.underline = heading == 1 || openable;
                span.hyperlink = links
                    .last()
                    .and_then(|link| link.hyperlink.clone());
                span.italic = italic > 0;
                span.thinking_link = heading == 0 && openable;
                span.strikethrough = strikethrough > 0;
                spans.push(span);
            }
            Event::DisplayMath(_) => {
                let Some(block) = list_math.iter().find(|block| block.source == range) else {
                    continue;
                };
                let marker_only = item_prefixes
                    .last()
                    .is_some_and(|prefix| spans.as_slice() == [prefix.clone()]);
                if !marker_only {
                    flush(&mut spans, &mut lines, width, item_prefixes.last());
                }
                let previous_line_blank =
                    text[..range.start]
                        .rsplit_once('\n')
                        .is_some_and(|(before, _)| {
                            before
                                .rsplit('\n')
                                .next()
                                .is_some_and(|line| line.trim().is_empty())
                        });
                if previous_line_blank
                    && !lines.is_empty()
                    && lines
                        .last()
                        .is_some_and(|line| line.spans.iter().any(|span| !span.text.is_empty()))
                {
                    lines.push(Line::default());
                }
                let available = width.saturating_sub(
                    item_prefixes
                        .last()
                        .map_or(0, |prefix| text_width(&prefix.text)),
                );
                let expression = super::math_parser::trim_js(&block.expression);
                let rendered = (!block.pending)
                    .then(|| super::math_parser::render(expression, true))
                    .flatten()
                    .filter(|value| value.lines().all(|line| text_width(line) <= available))
                    .unwrap_or_else(|| super::math_parser::trim_js(&block.raw).to_owned());
                spans.push(Span::themed(rendered, theme, "text"));
                flush(&mut spans, &mut lines, width, item_prefixes.last());
                if let Some(end) = item_block_ends.last_mut() {
                    *end = Some(range.end);
                }
                if let Some(after_math) = item_after_math.last_mut() {
                    *after_math = true;
                }
            }
            Event::Code(text) => {
                let text = if restore_comment_spaces && text.contains(comment_prefix) {
                    text.replace(comment_prefix, " ").into()
                } else {
                    text
                };
                if let Some(link) = links.last_mut() {
                    link.label.push_str(&text);
                }
                let mut span = Span::themed(text, theme, "mdCode");
                span.underline = heading == 1 || links.last().is_some_and(|link| link.openable);
                span.hyperlink = links
                    .last()
                    .and_then(|link| link.hyperlink.clone());
                span.bold = bold > 0 || heading > 0;
                span.italic = italic > 0;
                span.strikethrough = strikethrough > 0;
                spans.push(span);
            }
            Event::SoftBreak | Event::HardBreak => {
                let soft = matches!(event, Event::SoftBreak);
                if soft && matches!(events.peek(), Some((Event::DisplayMath(_), _))) {
                    continue;
                }
                let mut continuation = String::new();
                if soft {
                    continuation.push('\n');
                } else {
                    flush(&mut spans, &mut lines, width, item_prefixes.last());
                }
                if lists.is_empty() {
                    if let Some((next, next_range)) = events.peek()
                        && !matches!(next, Event::End(_))
                        && let Some(indent) = text.get(range.end..next_range.start)
                        && indent.bytes().all(|byte| byte == b' ')
                    {
                        continuation.push_str(indent);
                    }
                } else if !item_source_indents.is_empty()
                    && !matches!(events.peek(), Some((Event::Text(value), _)) if value.starts_with(' '))
                {
                    let spaces = list_continuation_spaces(&text[range.end..], &item_source_indents);
                    continuation.push_str(&" ".repeat(spaces));
                }
                if !continuation.is_empty() {
                    if soft && let Some(link) = links.last_mut() {
                        link.label.push_str(&continuation);
                    }
                    let mut span = Span::themed(continuation, theme, "text");
                    span.hyperlink = links
                        .last()
                        .and_then(|link| link.hyperlink.clone());
                    spans.push(span);
                }
            }
            Event::End(TagEnd::Item) => {
                flush(&mut spans, &mut lines, width, item_prefixes.last());
                if let Some(Some(end)) = item_block_ends.last()
                    && *end <= range.end
                {
                    let known = definition_ranges
                        .get(definition_ranges.partition_point(|def| def.start < *end))
                        .filter(|def| def.end <= range.end)
                        .map(|def| def.start);
                    // Pulldown retains only the first definition for each
                    // label. Reparse the bounded item suffix to locate later
                    // definitions that still own preceding space tokens.
                    let suffix_len = range.end - *end;
                    let duplicate = if known.is_none()
                        && suffix_len <= 64 * 1024
                        && item_reference_scan_work.saturating_add(suffix_len) <= 1024 * 1024
                        && !super::strike::frame_expired()
                        && parsed[*end..range.end].contains('[')
                    {
                        item_reference_scan_work += suffix_len;
                        super::strike::item_indent(parsed, range.start).and_then(|indent| {
                            let suffix = format!("\n{}", &parsed[*end..range.end]);
                            let (normalized, offsets) = super::strike::normalize_continuations(
                                &suffix,
                                &[super::strike::Container::Item(indent)],
                            )?;
                            let parser = Parser::new_ext(&normalized, options);
                            let start = parser
                                .reference_definitions()
                                .iter()
                                .map(|(_, def)| def.span.start)
                                .min()?;
                            Some(*end + offsets[start].saturating_sub(1))
                        })
                    } else {
                        None
                    };
                    if let Some(start) = known.or(duplicate)
                        && text[*end..start].lines().any(|line| line.trim().is_empty())
                    {
                        lines.push(Line::default());
                    }
                }
                item_prefixes.pop();
                item_source_indents.pop();
                item_block_ends.pop();
                item_after_math.pop();
            }
            Event::End(TagEnd::Paragraph) => {
                flush(&mut spans, &mut lines, width, item_prefixes.last());
                if lists.is_empty() {
                    previous_paragraph_end = Some(range.end);
                } else if let Some(end) = item_block_ends.last_mut() {
                    *end = Some(range.end);
                }
            }
            Event::Rule => {
                if let Some(prefix) = item_prefixes.last() {
                    if spans.as_slice() != [prefix.clone()] {
                        flush(&mut spans, &mut lines, width, Some(prefix));
                    }
                    let indent = text_width(&prefix.text).min(width.saturating_sub(1));
                    let rule_width = width.saturating_sub(indent).min(80);
                    spans.push(Span::themed("─".repeat(rule_width), theme, "mdHr"));
                    flush(&mut spans, &mut lines, width, Some(prefix));
                    if let Some(end) = item_block_ends.last_mut() {
                        *end = Some(range.end);
                    }
                } else {
                    flush(&mut spans, &mut lines, width, None);
                    lines.push(Line::themed(&"─".repeat(width.min(80)), theme, "mdHr"));
                    last_rule_separator = Some(lines.len());
                    lines.push(Line::default());
                }
            }
            Event::TaskListMarker(checked) => {
                let marker = if checked { "[x] " } else { "[ ] " };
                if let Some(prefix) = item_prefixes.last_mut() {
                    if spans.first() == Some(prefix) {
                        spans[0].text.push_str(marker);
                    }
                    prefix.text.push_str(marker);
                } else {
                    spans.push(Span::themed(marker, theme, "mdListBullet"));
                }
            }
            _ => {}
        }
    }
    flush(&mut spans, &mut lines, width, item_prefixes.last());
    // Source after a heading can consist solely of non-rendered link definitions.
    if last_heading_separator == lines.len().checked_sub(1) && last_heading_separator.is_some() {
        lines.pop();
    }
    if last_code_separator == lines.len().checked_sub(1) && last_code_separator.is_some() {
        lines.pop();
    }
    if last_rule_separator == lines.len().checked_sub(1) && last_rule_separator.is_some() {
        lines.pop();
    }
    // Display math is rendered outside the Markdown event stream.
    if let (Some(end), Some(start)) = (previous_paragraph_end, following_math_start)
        && let Some(rows) = paragraph_spacing(end, start, &paragraph_gap_comments, false)
    {
        lines.resize_with(lines.len() + rows, Line::default);
    }
    lines
}
// Marked removes each list container's indent only when the source line
// supplies it. Its text rule then removes up to one extra four-space indent.
fn list_continuation_spaces(source: &str, indents: &[(usize, usize)]) -> usize {
    let trimmed = source.trim_start_matches(' ');
    if trimmed.is_empty() || trimmed.starts_with(['\n', '\t']) {
        return 0;
    }
    let spaces = source.len() - trimmed.len();
    let remaining = indents.iter().fold(spaces, |spaces, &(indent, _)| {
        spaces.checked_sub(indent).unwrap_or(spaces)
    });
    remaining.checked_sub(4).unwrap_or(remaining)
}

// Apply the same marker and continuation layout used for inline item text to
// block renderers, preserving the individual themed spans and link metadata.
fn prefix_item_block(
    lines: &mut Vec<Line>,
    start: usize,
    prefix: &Span,
    marker: bool,
    width: usize,
) {
    let indent = text_width(&prefix.text).min(width.saturating_sub(1));
    let block: Vec<_> = lines.drain(start..).collect();
    let mut first = true;
    for line in block {
        for mut wrapped in wrap(&line.spans, width.saturating_sub(indent)) {
            let mut lead = prefix.clone();
            lead.text = if first && marker {
                prefix.text.chars().take(indent).collect()
            } else {
                " ".repeat(indent)
            };
            wrapped.spans.insert(0, lead);
            lines.push(wrapped);
            first = false;
        }
    }
}

fn flush(spans: &mut Vec<Span>, lines: &mut Vec<Line>, width: usize, prefix: Option<&Span>) {
    if spans.is_empty() {
        return;
    }
    if let Some(prefix) = prefix {
        let has_marker = spans.first() == Some(prefix);
        let indent = text_width(&prefix.text).min(width.saturating_sub(1));
        let body = if has_marker {
            &spans[1..]
        } else {
            spans.as_slice()
        };
        for (index, mut line) in wrap_words(body, width.saturating_sub(indent))
            .into_iter()
            .enumerate()
        {
            let mut marker = prefix.clone();
            marker.text = if index == 0 && has_marker {
                marker.text.chars().take(indent).collect()
            } else {
                " ".repeat(indent)
            };
            line.spans.insert(0, marker);
            lines.push(line);
        }
    } else {
        lines.extend(wrap_words(spans, width));
    }
    spans.clear();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assistant_block_spacing_does_not_change_after_frame_budget() {
        let theme = Theme::system();
        let entry = Entry::Assistant(
            "> quoted\n\nafter quote\n\n1. one\n2. two\n\nafter list\n\n```\ncode\n```\n\n- item\n\n# heading\n\n| a |\n|---|\n| b |\n\nafter table"
                .into(),
        );
        let render = || {
            entry
                .render(&theme, 96, false, true, TranscriptOptions::default())
                .into_iter()
                .map(|line| line.spans)
                .collect::<Vec<_>>()
        };
        let within = render();
        let expired = {
            let _budget = crate::ui::strike::expired_frame_budget();
            render()
        };
        assert_eq!(expired, within);
    }

    #[test]
    fn assistant_reference_spacing_survives_expired_frame_budget() {
        let theme = Theme::system();
        let options = TranscriptOptions {
            hyperlinks: true,
            ..Default::default()
        };
        let cases: [(&str, &[&str]); 4] = [
            (
                "[head][ref]\n\nbefore\n\n[ref]: https://example.invalid/\n\nafter\n\nfinal",
                &["head", "", "before", "", "", "after", "", "final", ""],
            ),
            (
                concat!(
                    "[head][ref]\n\nbefore\n\n[ref]: https://example.invalid/  \n",
                    "  [unused]:\n  https://unused.invalid/  \nafter",
                ),
                &["head", "", "before", "", "after", ""],
            ),
            (
                concat!(
                    "[head][ref]\n\nbefore\n\n[ref]: https://example.invalid/\n",
                    "  [REF]: https://ignored.invalid/  \n",
                    "\n \n\n[unused]: https://unused.invalid/\n \n\nafter",
                ),
                &["head", "", "before", "", "", "", "after", ""],
            ),
            (
                concat!(
                    "[head][ref]\n\n[ref]: https://example.invalid/\n\nbefore",
                    "\n\n[REF]: https://ignored.invalid/\n\n\n \nafter",
                ),
                &["head", "", "", "before", "", "", "after", ""],
            ),
        ];
        for (source, expected) in cases {
            let entry = Entry::Assistant(source.into());
            let live = entry.render_streaming(
                &theme,
                96,
                true,
                options,
                &mut StreamingMarkdownCache::default(),
            );
            let settled = {
                let _budget = crate::ui::strike::expired_frame_budget();
                entry.render(&theme, 96, false, true, options)
            };
            let text = live
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                })
                .collect::<Vec<_>>();
            assert_eq!(text, expected, "{source:?}");
            assert_eq!(
                live[0].spans[0].hyperlink.as_deref(),
                Some("https://example.invalid/"),
                "{source:?}"
            );
            assert_eq!(
                settled.iter().map(|line| &line.spans).collect::<Vec<_>>(),
                live.iter().map(|line| &line.spans).collect::<Vec<_>>(),
                "{source:?}"
            );
        }
    }

    #[test]
    fn assistant_reference_and_comment_spacing_survives_expired_frame_budget() {
        let theme = Theme::system();
        let options = TranscriptOptions {
            hyperlinks: true,
            ..Default::default()
        };
        let cases = [
            (
                "[before][r]\n\n[r]: https://example.invalid/\n\n<!-- note -->\n\nafter",
                2,
            ),
            (
                "[before][r]\n\n[r]: https://example.invalid/\n\n   <!-- indented -->\n\nafter",
                2,
            ),
            (
                "[before][r]\n\n<!-- note -->\n\n[r]: https://example.invalid/\n\nafter",
                2,
            ),
            (
                concat!(
                    "[before][r]\n\n[r]: https://example.invalid/\n\n",
                    "  <!-- first\n\ncomment -->\n\n<!-- second -->\n\n",
                    "[R]: https://ignored.invalid/\n\nafter",
                ),
                3,
            ),
        ];
        for (source, blanks) in cases {
            let entry = Entry::Assistant(source.into());
            let render = || entry.render(&theme, 96, false, true, options);
            let normal = render();
            let expired = {
                let _budget = crate::ui::strike::expired_frame_budget();
                render()
            };
            assert_eq!(normal.len(), blanks + 3, "{source:?}");
            assert_eq!(
                normal[0].spans[0].hyperlink.as_deref(),
                Some("https://example.invalid/"),
                "{source:?}"
            );
            assert!(normal[1..=blanks].iter().all(|line| line.spans.is_empty()));
            assert_eq!(normal[blanks + 1].spans[0].text, "after", "{source:?}");
            assert_eq!(
                expired.iter().map(|line| &line.spans).collect::<Vec<_>>(),
                normal.iter().map(|line| &line.spans).collect::<Vec<_>>(),
                "{source:?}"
            );
        }
    }

    #[test]
    fn assistant_adjacent_indented_comment_preserves_reference_spacing_after_deadline() {
        let theme = Theme::system();
        for source in [
            "before\n  <!-- note -->\n\n[r]: https://example.invalid/\n\nafter",
            "before\n   <!-- note -->\n\n[r]: https://example.invalid/\n\nafter",
        ] {
            let entry = Entry::Assistant(source.into());
            let render = || entry.render(&theme, 96, false, true, TranscriptOptions::default());
            let normal = render();
            let expired = {
                let _budget = crate::ui::strike::expired_frame_budget();
                render()
            };

            let text = normal
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                })
                .collect::<Vec<_>>();
            assert_eq!(
                text.iter().map(|line| line.trim_end()).collect::<Vec<_>>(),
                ["before", "", "", "", "after", ""],
                "{source:?}"
            );
            assert_eq!(
                expired.iter().map(|line| &line.spans).collect::<Vec<_>>(),
                normal.iter().map(|line| &line.spans).collect::<Vec<_>>(),
                "{source:?}"
            );
        }
    }

    #[test]
    fn assistant_reference_and_comment_spacing_before_nonparagraph_blocks() {
        let theme = Theme::system();
        let options = TranscriptOptions {
            hyperlinks: true,
            ..Default::default()
        };
        let prefixes = [
            (
                "[Guide][r]\n  <!-- adjacent note -->\n\n[r]: https://example.invalid/\n\n",
                3,
            ),
            (
                "[Guide][r]\n\n[r]: https://example.invalid/\n\n<!-- note -->\n\n",
                2,
            ),
        ];
        let blocks = [
            ("## Next", "Next"),
            ("~~~text\nNext\n~~~", "```text"),
            ("| Next |\n| --- |\n| item |", "┌"),
            ("- Next", "- Next"),
            ("> Next", "│ Next"),
            ("---", "─"),
            ("<div>Next</div>", "<div>Next</div>"),
            ("$$x^2$$", "x²"),
        ];
        for (prefix, blanks) in prefixes {
            for (block, marker) in blocks {
                let source = format!("{prefix}{block}");
                let entry = Entry::Assistant(source.clone().into());
                let render = || entry.render(&theme, 96, false, true, options);
                let normal = render();
                let fallback = {
                    let _budget = crate::ui::strike::expired_frame_budget();
                    render()
                };
                assert_eq!(
                    normal[0].spans[0].hyperlink.as_deref(),
                    Some("https://example.invalid/"),
                    "{source:?}"
                );
                assert!(
                    normal[1..=blanks].iter().all(|row| row
                        .spans
                        .iter()
                        .all(|span| span.text.trim().is_empty())),
                    "{source:?}"
                );
                let first_block_row: String = normal[blanks + 1]
                    .spans
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect();
                assert!(
                    first_block_row.starts_with(marker),
                    "{source:?}: {first_block_row:?}"
                );
                let mut expected = normal;
                if block == "$$x^2$$" {
                    assert_eq!(
                        expected[blanks + 1].spans,
                        [Span::themed(marker, &theme, "text")],
                        "{source:?}"
                    );
                    expected[blanks + 1].spans = vec![Span::themed(block, &theme, "text")];
                }
                assert_eq!(
                    fallback.iter().map(|row| &row.spans).collect::<Vec<_>>(),
                    expected.iter().map(|row| &row.spans).collect::<Vec<_>>(),
                    "{source:?}"
                );
            }
        }
    }

    #[test]
    fn assistant_large_comment_gap_keeps_blank_rows_before_heading_and_paragraph() {
        let theme = Theme::system();
        let options = TranscriptOptions {
            hyperlinks: true,
            ..Default::default()
        };
        let comment = "x".repeat(65_536);
        for block in ["## Next", "Next"] {
            let source = format!(
                "[Guide][r]\n\n[r]: https://example.invalid/\n\n<!-- {comment} -->\n\n{block}"
            );
            let entry = Entry::Assistant(source.into());
            let render = || entry.render(&theme, 96, false, true, options);
            let normal = render();
            let fallback = {
                let _budget = crate::ui::strike::expired_frame_budget();
                render()
            };
            assert_eq!(
                fallback
                    .iter()
                    .map(|row| display_text(&row.spans))
                    .collect::<Vec<_>>(),
                ["Guide", "", "", "Next", ""],
                "{block}"
            );
            assert_eq!(
                fallback[0].spans[0].hyperlink.as_deref(),
                Some("https://example.invalid/")
            );
            assert_eq!(
                fallback.iter().map(|row| &row.spans).collect::<Vec<_>>(),
                normal.iter().map(|row| &row.spans).collect::<Vec<_>>(),
                "{block}"
            );
        }
    }

    #[test]
    fn assistant_large_comment_gaps_keep_blank_rows_across_math_segments() {
        let comment = "x".repeat(36 * 1024);
        let source = format!(
            "First\n\n[a]: /first\n\n<!-- {comment} -->\n\n$$x^2$$\n\n\
             Second\n\n[b]: /second\n\n<!-- {comment} -->\n\n## Next"
        );
        let theme = Theme::system();
        let entry = Entry::Assistant(source.into());
        let render = || entry.render(&theme, 96, false, true, TranscriptOptions::default());
        let mut expected = render();
        let fallback = {
            let _budget = crate::ui::strike::expired_frame_budget();
            render()
        };
        assert_eq!(
            expected
                .iter()
                .map(|row| display_text(&row.spans))
                .collect::<Vec<_>>(),
            ["First", "", "", "x²", "", "Second", "", "", "Next", ""]
        );
        assert_eq!(expected[3].spans, [Span::themed("x²", &theme, "text")]);
        expected[3].spans = vec![Span::themed("$$x^2$$", &theme, "text")];
        assert_eq!(
            fallback.iter().map(|row| &row.spans).collect::<Vec<_>>(),
            expected.iter().map(|row| &row.spans).collect::<Vec<_>>()
        );
    }

    #[test]
    fn assistant_duplicate_definition_and_adjacent_comment_keep_list_tight() {
        let source = concat!(
            "[r]: https://example.invalid/\n[Guide][r]\n",
            "<!-- note -->\n[R]: https://ignored.invalid/\n- Next",
        );
        let theme = Theme::system();
        let entry = Entry::Assistant(source.into());
        let render = || entry.render(&theme, 96, false, true, TranscriptOptions::default());
        let normal = render();
        let fallback = {
            let _budget = crate::ui::strike::expired_frame_budget();
            render()
        };
        assert_eq!(normal.len(), 3);
        assert_eq!(display_text(&normal[1].spans), "- Next");
        assert_eq!(
            fallback.iter().map(|row| &row.spans).collect::<Vec<_>>(),
            normal.iter().map(|row| &row.spans).collect::<Vec<_>>(),
        );
    }

    #[test]
    fn long_assistant_reference_rows_match_live_and_settled_across_frame_budget() {
        use crate::ui::mermaid::Mermaid;

        let theme = Theme::parse(include_str!("../../assets/themes/dark.json"), None).unwrap();
        let paragraphs: String = (0..20)
            .map(|index| format!("Terminal paragraph {index}\n\n"))
            .collect();
        let entry = Entry::Assistant(
            format!(
                "[Head][fixture]\n\n{paragraphs}Visible\n\n\
                 [fixture]: https://example.invalid/\n\nResolved\n\nComplete"
            )
            .into(),
        );
        let live_options = TranscriptOptions {
            padding: 1,
            hyperlinks: false,
            mermaid: Mermaid::Streaming,
            ..Default::default()
        };
        let settled_options = TranscriptOptions {
            mermaid: Mermaid::Final,
            ..live_options
        };
        let live = || {
            entry.render_streaming(
                &theme,
                96,
                true,
                live_options,
                &mut StreamingMarkdownCache::default(),
            )
        };
        let settled = || entry.render(&theme, 96, false, true, settled_options);
        let expected = live();
        let settled_rows = settled();
        let (expired_live, expired_settled) = {
            let _budget = crate::ui::strike::expired_frame_budget();
            (live(), settled())
        };

        assert_eq!(expected.len(), 49);
        assert_eq!(
            expected[0]
                .spans
                .iter()
                .map(|span| span.text.as_str())
                .collect::<String>(),
            " Head (https://example.invalid/)"
        );
        for (path, rows) in [
            ("settled", settled_rows),
            ("expired live", expired_live),
            ("expired settled", expired_settled),
        ] {
            assert_eq!(rows.len(), expected.len(), "{path}");
            for (index, (row, expected)) in rows.iter().zip(&expected).enumerate() {
                assert_eq!(row.spans, expected.spans, "{path} row {index}");
                assert_eq!(row.background, expected.background, "{path} row {index}");
                assert_eq!(row.image, expected.image, "{path} row {index}");
            }
        }
    }

    #[test]
    fn markdown_preserves_indentation_around_html_comments() {
        let theme = Theme::system();
        for (source, expected) in [
            ("one\n  <!-- hidden --> text", vec!["one", "  text"]),
            ("one\n  <!-- hidden --> **text**", vec!["one", "  text"]),
            ("one\n  <!-- hidden -->\nnext", vec!["one", "", "next"]),
            ("one\n\n  <!-- hidden --> text", vec!["one", "", "text"]),
            ("  <!-- hidden --> text", vec!["text"]),
            (
                "[one\n  <!-- hidden --> text](https://example.com)",
                vec!["one", "  text (https://example.com)"],
            ),
            (
                "first `one\n  <!-- hidden --> text` end",
                vec!["first one   <!-- hidden --> text end"],
            ),
            (
                "> - one\n\n>   <!-- hidden --> text",
                vec!["│ - one", "", "│ text"],
            ),
        ] {
            let rendered: Vec<String> = markdown(source, &theme, 36)
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                        .trim_end()
                        .into()
                })
                .collect();
            assert_eq!(rendered, expected, "{source:?}");
        }
        assert!(
            markdown("one\n  <!-- c --> **text**", &theme, 36)[1]
                .spans
                .iter()
                .any(|span| span.bold && span.text == "text")
        );
    }

    #[test]
    fn markdown_hides_html_comments_without_hiding_literal_code() {
        let render = |source| {
            markdown(source, &Theme::system(), 60)
                .into_iter()
                .map(|line| {
                    line.spans
                        .into_iter()
                        .map(|span| span.text)
                        .collect::<String>()
                        .trim_end()
                        .to_owned()
                })
                .collect::<Vec<_>>()
        };
        for (source, reference) in [
            ("See <!-- inline --> the docs.", "See the docs."),
            ("a <!-- one --> <!-- two --> b", "a b"),
            ("a<!-- join -->b", "ab"),
            ("<!--\nmulti\nline\n-->\ntext", "text"),
            ("text\n\n<!-- streaming", "text"),
            (
                "<!-- start -->\n\n## Release\n\n<!-- notes -->\n\n- item\n\n<!-- end -->",
                "## Release\n\n- item",
            ),
            (
                "> q\n>\n> <!-- hidden -->\n>\n> r\n\n- a\n\n  <!-- hidden -->\n\n  b\n- <!-- hidden --> item",
                "> q\n>\n> r\n\n- a\n\n  b\n- item",
            ),
            ("<div>\n<!-- multi\nline -->a</div>", "<div>\na</div>"),
            ("<!-- hidden --> trailing text", "trailing text"),
        ] {
            assert_eq!(render(source), render(reference), "{source:?}");
        }
        assert_eq!(render("`<!-- literal -->`"), ["<!-- literal -->"],);
        assert_eq!(
            render("<!-- hidden --> trailing text\nnext paragraph"),
            ["trailing text", "next paragraph"],
        );
        for (source, expected) in [
            ("- <!-- hidden --> first", vec!["- first"]),
            (
                "- <!-- hidden --> first\n  <!-- hidden --> second",
                vec!["- first", "  second"],
            ),
            (
                "- <!-- hidden --> first\n\n  <!-- hidden --> second",
                vec!["- first", "", "  second"],
            ),
            (
                "- one\n  <!-- hidden --> trailing text",
                vec!["- one", "  trailing text"],
            ),
            (
                "2. one\n\n   <!-- hidden --> `literal`",
                vec!["2. one", "", "   `literal`"],
            ),
            (
                "> - one\n>   <!-- hidden --> trailing text",
                vec!["│ - one", "│   trailing text"],
            ),
        ] {
            assert_eq!(render(source), expected, "{source:?}");
        }
    }

    #[test]
    fn markdown_trailing_spaces_match_pinned_pi() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/markdown/pi-v150-trailing.json"
        ))
        .unwrap();
        let theme = Theme::system();
        let mut failures = Vec::new();
        for case in fixture["cases"].as_array().unwrap() {
            let source = case["source"].as_str().unwrap();
            let expected: Vec<_> = case["lines"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect();
            let actual: Vec<_> = markdown(source, &theme, 80)
                .into_iter()
                .map(|line| {
                    line.spans
                        .into_iter()
                        .map(|span| span.text)
                        .collect::<String>()
                        .trim_end()
                        .to_owned()
                })
                .collect();
            if actual != expected {
                failures.push(format!("{source:?}: {actual:?} != {expected:?}"));
            }
        }
        for case in fixture["narrowCases"].as_array().unwrap() {
            let source = case["source"].as_str().unwrap();
            let width = case["width"].as_u64().unwrap() as usize;
            let expected: Vec<_> = case["lines"]
                .as_array()
                .unwrap()
                .iter()
                .map(|line| line.as_str().unwrap().to_owned())
                .collect();
            let actual: Vec<_> = markdown(source, &theme, width)
                .into_iter()
                .map(|line| {
                    line.spans
                        .into_iter()
                        .map(|span| span.text)
                        .collect::<String>()
                        .trim_end()
                        .to_owned()
                })
                .collect();
            if actual != expected {
                failures.push(format!(
                    "{source:?} width={width}: {actual:?} != {expected:?}"
                ));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }
    #[test]
    fn markdown_nested_references_keep_document_destinations_and_styles() {
        let theme = Theme::system();
        for source in [
            "[x][r]\n\n- outer\n  - inner\n\n    [r]: https://first.example\n",
            "> [x][r]\n\n[r]: https://first.example",
            "[x][r]\n$$x$$\n- outer\n  - inner\n\n    [r]: https://first.example",
            "- first\n\n  [r]: https://first.example\n\ntext\n\n- [x][r]\n\n  [r]: https://second.example",
            "~~[x][r]~~\n\n- outer\n  - inner\n\n    [r]: https://first.example",
        ] {
            let lines = markdown_at_depth(
                source,
                &theme,
                80,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.text.contains('x')
                        && span.hyperlink.as_deref() == Some("https://first.example")),
                "{source:?}: {lines:?}"
            );
            assert!(
                !lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.hyperlink.as_deref() == Some("https://second.example")),
                "{source:?}: {lines:?}"
            );
            if source.starts_with("~~") {
                assert!(
                    lines
                        .iter()
                        .flat_map(|line| &line.spans)
                        .any(|span| span.text.contains('x')
                            && span.strikethrough
                            && span.hyperlink.as_deref() == Some("https://first.example")),
                    "{source:?}: {lines:?}"
                );
            }
        }
        let unresolved = markdown(
            "- [**bold**][r]\n\n  $$\n\n  [r]: /fake\n\n  $$",
            &theme,
            80,
        );
        assert!(
            unresolved
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.text.contains("bold") && span.bold)
        );
    }
    #[test]
    fn markdown_quote_math_limit_does_not_resolve_unverified_references() {
        let source = format!(
            "[x][r]\n\n{}> $$\n>\n> [r]: /fake\n>\n> $$\n\n[r]: /real",
            "> $$x$$\n\n".repeat(65)
        );
        let lines = markdown(&source, &Theme::system(), 80);
        let text = lines
            .into_iter()
            .flat_map(|line| line.spans)
            .map(|span| span.text)
            .collect::<String>();
        assert!(text.starts_with("[x][r]"), "{text:?}");
        let source = format!(
            "[x][r]\n\n{}- $$\n\n  [r]: /fake\n\n  $$\n\n[r]: /real",
            "- $$x$$\n\n".repeat(65)
        );
        let text = markdown(&source, &Theme::system(), 80)
            .into_iter()
            .flat_map(|line| line.spans)
            .map(|span| span.text)
            .collect::<String>();
        assert!(text.starts_with("[x][r]"), "{text:?}");
    }
    #[test]
    fn list_blocks_wrap_at_item_width() {
        for source in [
            "- > alpha beta gamma delta",
            "- ```\n  alpha beta gamma delta\n  ```",
        ] {
            let lines = markdown(source, &Theme::system(), 14);
            assert!(
                lines.iter().all(|line| UnicodeWidthStr::width(
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                        .as_str()
                ) <= 14),
                "{source:?}: {lines:?}"
            );
            assert!(
                lines[0]
                    .spans
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect::<String>()
                    .starts_with("- ")
            );
        }
    }

    #[test]
    fn markdown_many_paragraphs_keep_trailing_blank() {
        let source = format!(
            "{}\n\n",
            (0..33)
                .map(|i| format!("paragraph {i}"))
                .collect::<Vec<_>>()
                .join("\n\n")
        );
        let lines = markdown(&source, &Theme::system(), 80);
        let actual: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        let expected: Vec<String> = (0..33)
            .flat_map(|i| [format!("paragraph {i}"), String::new()])
            .collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn markdown_parses_nested_ordered_list_interruptions_like_pinned_pi() {
        let theme = Theme::system();
        let mut mismatches = Vec::new();
        for (source, expected) in [
            (
                "- root\n  2. child\n  3. sibling",
                vec!["- root", "    2. child", "    3. sibling"],
            ),
            (
                "1. root\n   7. child\n   8. sibling",
                vec!["1. root", "    7. child", "    8. sibling"],
            ),
            (
                "- root\n  007. child\n  012. sibling",
                vec!["- root", "    7. child", "    8. sibling"],
            ),
            (
                "- root\n  0. child\n  2. sibling",
                vec!["- root", "    0. child", "    1. sibling"],
            ),
            (
                "- root\n    2. child\n    3. sibling",
                vec!["- root", "    2. child", "    3. sibling"],
            ),
            (
                "- root\n      2. child\n      3. sibling",
                vec!["- root", "  2. child", "  3. sibling"],
            ),
            (
                "- root\n  2) child\n\n  tail\n- sibling",
                vec!["- root", "    2. child", "", "  tail", "", "- sibling"],
            ),
            (
                "- root\n  7. child\n     8. grandchild\n     9. sibling",
                vec![
                    "- root",
                    "    7. child",
                    "        8. grandchild",
                    "        9. sibling",
                ],
            ),
            (
                "> - root\n>   2. child\n>      **continuation**",
                vec!["│ - root", "│     2. child", "│        continuation"],
            ),
            (
                "- root\n  2. > quote\n     > continuation",
                vec!["- root", "    2. │ quote", "       │ continuation"],
            ),
            (
                "- root\n  6. [child][link]\n\n     [link]: /inside",
                vec!["- root", "    6. child (/inside)", ""],
            ),
            (
                "- root `inline\n  2. literal`",
                vec!["- root `inline", "    2. literal`"],
            ),
            (
                "- root\n  ```\n  2. literal\n  ```",
                vec!["- root", "  ```", "    2. literal", "  ```"],
            ),
            (
                "- root\n  2\\. not a marker",
                vec!["- root", "  2. not a marker"],
            ),
        ] {
            let lines: Vec<_> = markdown(source, &theme, 72)
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                })
                .collect();
            if lines != expected {
                mismatches.push(format!("{source:?}: {lines:?} != {expected:?}"));
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    #[test]
    fn markdown_expands_tabs_before_parsing_like_pinned_pi() {
        let theme = Theme::system();
        let rule = "─".repeat(80);
        for (source, expected) in [
            ("a\tb", vec!["a   b"]),
            ("\t# heading", vec!["heading"]),
            ("\n\n\t# heading", vec!["", "heading"]),
            ("\t> quote", vec!["│ quote"]),
            ("\t---", vec![rule.as_str()]),
            ("\t```\nx\n```", vec!["```", "  x", "```"]),
            ("`a\tb`", vec!["a   b"]),
            ("```\na\tb\n```", vec!["```", "  a   b", "```"]),
            ("> a\tb", vec!["│ a   b"]),
            ("- a\tb", vec!["- a   b"]),
            ("a\tb\r\nc\td", vec!["a   b", "c   d"]),
            (
                "[x][r]\n\n[r]:\thttps://example.org",
                vec!["x (https://example.org)", ""],
            ),
        ] {
            let lines = markdown(source, &theme, 80)
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                })
                .collect::<Vec<_>>();
            assert_eq!(lines, expected, "{source:?}");
        }
    }

    #[test]
    fn paragraph_indentation_matches_pinned_pi() {
        let theme = Theme::system();
        for (source, expected) in [
            ("   *emphasis*", vec!["   emphasis"]),
            ("\ttext", vec!["   text"]),
            ("\n\ttext", vec!["", "   text"]),
            ("text\n\tmore", vec!["text", "   more"]),
            ("text  \n\t**more**", vec!["text", "   more"]),
            ("text\n    more", vec!["text", "    more"]),
            ("> text\n>\tmore", vec!["│ text", "│   more"]),
            ("[r]: /a\n   text", vec!["   text"]),
        ] {
            let actual = markdown(source, &theme, 80)
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "{source:?}");
        }
    }

    #[test]
    fn markdown_spacing_normalizes_line_endings() {
        let theme = Theme::system();
        for source in [
            "hello\n\n",
            "# heading\n\ntext\n\n",
            "[x][r]\n\n[r]: https://e.co\n\n",
            "[x][r]\n\n$$\n\n[r]: /fake\n\n$$\n\n[r]: /real",
        ] {
            let render = |s: &str| {
                markdown(s, &theme, 80)
                    .into_iter()
                    .map(|line| {
                        line.spans
                            .into_iter()
                            .map(|span| span.text)
                            .collect::<String>()
                    })
                    .collect::<Vec<_>>()
            };
            let expected = render(source);
            assert_eq!(render(&source.replace('\n', "\r\n")), expected);
            assert_eq!(render(&source.replace('\n', "\r")), expected);
        }
    }
    #[test]
    fn markdown_dividers_separate_following_blocks_without_a_trailing_blank() {
        let theme = Theme::system();
        let render = |text: &str| {
            markdown(text, &theme, 8)
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|s| s.text.as_str())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            render("before\n\n---\n\nafter"),
            ["before", "", "────────", "", "after"]
        );
        assert_eq!(render("---\nafter"), ["────────", "", "after"]);
        assert_eq!(render("---\n- item"), ["────────", "", "- item"]);
        assert_eq!(render("---"), ["────────"]);
        assert_eq!(render("before\n***"), ["before", "", "────────"]);
    }

    #[test]
    fn inline_math_renders_without_consuming_currency_code_or_incomplete_source() {
        let theme = Theme::system();
        let rendered = |source: &str| {
            markdown(source, &theme, 120)
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            rendered(r"A $\mathbb{C}^3 \to \mathbb{C}^3$, $\frac{1}{2}$ and \(s \to \infty\)."),
            ["A ℂ³ → ℂ³, 1/2 and s → ∞."]
        );
        assert_eq!(
            rendered("Costs $5 and $10; use `$x$` and $HOME/$USER."),
            ["Costs $5 and $10; use $x$ and $HOME/$USER."]
        );
        assert_eq!(
            rendered("a!#$%&'*+-/=?^_`{|}~.z@example.com and $x^2$"),
            ["a!#$%&'*+-/=?^_`{|}~.z@example.com and x²"]
        );
        assert_eq!(
            rendered(r"Unknown $x + \unknown{y}$ and \(x^2"),
            [r"Unknown $x + \unknown{y}$ and \(x^2"]
        );
        assert_eq!(rendered(r"- Formula: $F_1 = u^2$"), ["- Formula: F₁ = u²"]);
        assert_eq!(rendered(r"Escaped \$x-y\$."), ["Escaped $x-y$."]);
        let lines = markdown(r"~~$x_1$~~", &theme, 120);
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.text == "x₁" && span.strikethrough)
        );
        let table = rendered("| Value |\n| --- |\n| $\\mathbb{C}^3$ |").join("\n");
        assert!(table.contains("ℂ³"), "{table}");
    }

    #[test]
    fn math_like_mailbox_keeps_link_and_following_formatting() {
        let theme = Theme::system();
        let lines = markdown("a$foo_bar@example.com after **bold**", &theme, 120);
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert_eq!(
            spans
                .iter()
                .map(|span| span.text.as_str())
                .collect::<String>(),
            "a$foo_bar@example.com after bold"
        );
        assert!(
            spans
                .iter()
                .any(|span| span.text == "a$foo_bar@example.com" && span.underline)
        );
        assert!(spans.iter().any(|span| span.text == "bold" && span.bold));
        let lines = markdown(
            "a$foo_bar@example.com or b$foo_bar@example.com",
            &theme,
            120,
        );
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert_eq!(
            spans
                .iter()
                .map(|span| span.text.as_str())
                .collect::<String>(),
            "a$foo_bar@example.com or b$foo_bar@example.com"
        );
        for address in ["a$foo_bar@example.com", "b$foo_bar@example.com"] {
            assert!(
                spans
                    .iter()
                    .any(|span| span.text == address && span.underline),
                "{spans:?}"
            );
        }
        let lines = markdown("a$foo_bar@example.com and$x^2$", &theme, 120);
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert_eq!(
            spans
                .iter()
                .map(|span| span.text.as_str())
                .collect::<String>(),
            "a$foo_bar@example.com andx²"
        );
        assert!(
            spans
                .iter()
                .any(|span| span.text == "a$foo_bar@example.com" && span.underline)
        );
    }

    #[test]
    fn display_math_preserves_links_code_and_width_fallback() {
        let theme = Theme::system();
        let rendered = |source: &str, width: usize| {
            markdown(source, &theme, width)
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
        };
        let source =
            "[before][ref]\n\n$$\\frac{1}{2}$$\n\n[after][ref]\n\n[ref]: https://example.org";
        let lines = rendered(source, 120);
        assert_eq!(
            lines,
            [
                "before (https://example.org)",
                "",
                "1",
                "─",
                "2",
                "",
                "after (https://example.org)",
                ""
            ]
        );
        let source = "```text\n$$x^2$$\n```\n\n$$x^2$$";
        let lines = rendered(source, 120);
        assert!(lines.iter().any(|line| line.contains("$$x^2$$")));
        assert_eq!(lines.last().unwrap(), "x²");
        let source = "$$\\frac{123456789}{123456789}$$";
        assert!(rendered(source, 8).join("\n").contains("$$"));
        assert_eq!(
            rendered("before\n$$x^2$$\nafter", 80),
            ["before", "", "x²", "", "after"]
        );
        assert_eq!(rendered("$$x$$\n$$y$$", 80), ["x", "", "y"]);
        assert_eq!(rendered("\\[\nx^2", 80), ["\\[", "x^2"]);
        assert_eq!(rendered("$$\\unknown{x}$$", 80), ["$$\\unknown{x}$$"]);
        assert_eq!(rendered("$$[x](y)$$", 80), ["[x](y)"]);
        assert_eq!(rendered("$$`x`$$", 80), ["`x`"]);
        assert_eq!(rendered("$$<x>$$", 80), ["< x >"]);
        for newline in ["\r\n", "\r"] {
            let source = format!("before{newline}$${newline}x^2{newline}$${newline}after");
            assert_eq!(rendered(&source, 80), ["before", "", "x²", "", "after"]);
        }
        let source = "$$\nx = 1\n\n| A | B |\n|---|---|\n| 1 | 2 |\n\n$$\ny^2\n$$";
        assert_eq!(
            rendered(source, 80),
            [
                "$$",
                "x = 1",
                "",
                "┌───┬───┐",
                "│ A │ B │",
                "├───┼───┤",
                "│ 1 │ 2 │",
                "└───┴───┘",
                "",
                "y²"
            ]
        );
    }

    #[test]
    fn display_math_uses_list_indentation() {
        let theme = Theme::system();
        for (source, expected) in [
            ("- $$x^2$$", vec!["- x²"]),
            ("- $$\\frac{1}{2}$$\n- z", vec!["- 1", "  ─", "  2", "- z"]),
            (
                "- item\n  $$\\frac{1}{2}$$\n  after",
                vec!["- item", "  1", "  ─", "  2", "  after"],
            ),
            (
                "- item\n  $$\n  \\frac{1}{2}\n  $$\n  after",
                vec!["- item", "  1", "  ─", "  2", "  after"],
            ),
            (
                "- outer\n  - $$\\frac{1}{2}$$\n  - z",
                vec!["- outer", "    - 1", "      ─", "      2", "    - z"],
            ),
            (
                "- item\n  \\[\n  x^2\n  \\]\n  after",
                vec!["- item", "  x²", "  after"],
            ),
            (
                "- item\n\n  $$x^2$$\n\n  after",
                vec!["- item", "", "  x²", "  after"],
            ),
            ("- `$$x^2$$`\n- $$x^2$$", vec!["- $$x^2$$", "- x²"]),
            (
                "- [link](https://e.co)\n  $$x^2$$",
                vec!["- link (https://e.co)", "  x²"],
            ),
            ("- $$\\unknown{x}$$", vec!["- $$\\unknown{x}$$"]),
            ("- \\[\n  x^2", vec!["- \\[", "  x^2"]),
            ("> - $$\\frac{1}{2}$$", vec!["│ - 1", "│   ─", "│   2"]),
            (
                "- item\r\n  $$\r\n  x^2\r\n  $$\r\n  after",
                vec!["- item", "  x²", "  after"],
            ),
        ] {
            let actual: Vec<_> = markdown(source, &theme, 80)
                .into_iter()
                .map(|line| {
                    line.spans
                        .into_iter()
                        .map(|span| span.text)
                        .collect::<String>()
                })
                .collect();
            assert_eq!(actual, expected, "{source:?}");
        }
    }

    #[test]
    fn marked_strike_normalizes_list_and_quote_continuations() {
        let theme = Theme::system();
        for (source, expected) in [
            ("- ~~`a\n  b`~~", "a b"),
            ("- ~~`a\n    b`~~", "a   b"),
            ("> - ~~`a\n>   b`~~", "a b"),
            ("1. ~~`a\n   b`~~", "a b"),
            ("- outer\n  - ~~`a\n    b`~~", "a b"),
            ("> ~~`a\n>\tb`~~", "a   b"),
            ("-\t~~`a\n\tb`~~", "a    b"),
            ("1.\t~~`a\n\tb`~~", "a    b"),
            ("- ~~`a\n\tb`~~", "a  b"),
            ("- ~~`a\n \tb`~~", "a   b"),
            ("- ~~`a\n  \tb`~~", "a    b"),
            ("- ~~`a\n b`~~", "a  b"),
            (" - ~~`a\n   b`~~", "a b"),
            ("  - ~~`a\n    b`~~", "a b"),
            ("   - ~~`a\n     b`~~", "a b"),
            ("  - ~~`a\n\tb`~~", "a    b"),
            ("  -\t~~`a\n\tb`~~", "a    b"),
            ("  1. ~~`a\n     b`~~", "a b"),
            ("  - outer\n    - ~~`a\n      b`~~", "a b"),
            (">   - ~~`a\n>     b`~~", "a b"),
        ] {
            let lines = markdown(source, &theme, 120);
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.text == expected && span.strikethrough),
                "{source:?}: {lines:?}"
            );
        }
    }

    #[test]
    fn marked_strike_normalizes_crlf_and_bare_cr() {
        let theme = Theme::system();
        for source in [
            "~~`a\r\nb`~~",
            "~~`a\rb`~~",
            "- ~~`a\r\n  b`~~",
            "- ~~`a\r  b`~~",
            "> ~~`a\r\n> b`~~",
            "> ~~`a\r> b`~~",
            "> - ~~`a\r>   b`~~",
        ] {
            let lines = markdown(source, &theme, 120);
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.text == "a b" && span.strikethrough),
                "{source:?}: {lines:?}"
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .all(|span| !span.text.contains('\r')),
                "{source:?}: {lines:?}"
            );
        }
        let source = "> ~~`a\r> b`~~\r> https://example.com";
        let lines = markdown_at_depth(
            source,
            &theme,
            120,
            0,
            super::super::mermaid::Mermaid::Off,
            true,
            false,
        );
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.hyperlink.as_deref() == Some("https://example.com")),
            "{lines:?}"
        );
    }

    #[test]
    fn marked_table_autolink_does_not_consume_next_cell() {
        let theme = Theme::system();
        for source in [
            "| a | b |\n|---|---|\n|https://example.com|keep|\n| ~~x~~ | y |",
            "| a | b |\n|---|---|\n|https://example.com ~~x~~|keep|",
            "| a | b |\n|---|---|\n|~~https://example.com~~|keep|",
            "| a | b |\n|---|---|\n|~~x~~ https://example.com|keep|",
        ] {
            let lines = markdown_at_depth(
                source,
                &theme,
                120,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.hyperlink.as_deref() == Some("https://example.com")),
                "{source:?}: {lines:?}"
            );
        }
    }

    #[test]
    fn marked_table_autolink_normalizes_escaped_pipe_in_destination() {
        let theme = Theme::system();
        let source = "| a | b |\n|---|---|\n|https://example.com/a\\|b ~~x~~|keep|";
        let lines = markdown_at_depth(
            source,
            &theme,
            120,
            0,
            super::super::mermaid::Mermaid::Off,
            true,
            false,
        );
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert!(
            spans
                .iter()
                .any(|span| span.hyperlink.as_deref() == Some("https://example.com/a|b")),
            "{lines:?}"
        );
        assert!(
            spans.iter().all(|span| !span
                .hyperlink
                .as_deref()
                .is_some_and(|url| url.contains("\\|"))),
            "{lines:?}"
        );
        assert!(
            spans
                .iter()
                .any(|span| span.text == "x" && span.strikethrough),
            "{lines:?}"
        );
        let unsafe_source = "| a | b |\n|---|---|\n|o’connor@example.com ~~x\\|y~~|keep|";
        let lines = markdown_at_depth(
            unsafe_source,
            &theme,
            120,
            0,
            super::super::mermaid::Mermaid::Off,
            true,
            false,
        );
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .all(|span| span.hyperlink.is_none()),
            "{lines:?}"
        );
    }
    #[test]
    fn marked_strike_keeps_bare_and_angle_autolinks() {
        let theme = Theme::system();
        for source in [
            "https://example.com ~~deleted~~",
            "<https://example.com> ~~deleted~~",
            "~~https://example.com~~",
        ] {
            let lines = markdown_at_depth(
                source,
                &theme,
                160,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
            assert!(
                spans
                    .iter()
                    .any(|span| span.hyperlink.as_deref() == Some("https://example.com")),
                "{source}: {lines:?}"
            );
            let struck = if source.starts_with("~~") {
                "https://example.com"
            } else {
                "deleted"
            };
            assert!(
                spans
                    .iter()
                    .any(|span| span.text == struck && span.strikethrough),
                "{source}: {lines:?}"
            );
        }
    }

    #[test]
    fn marked_strike_runs_keep_safe_autolink_boundaries() {
        let theme = Theme::system();
        for source in [
            "o’connor@example.com ~~x~~",
            "user@example.com.中国 ~~x~~",
            "www.user?tag@example.com ~~x~~",
            "~~o’connor@example.com~~",
        ] {
            let lines = markdown_at_depth(
                source,
                &theme,
                160,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .all(|span| span.hyperlink.is_none()),
                "{source}: {lines:?}"
            );
        }
        let oversized = format!("o’connor@example.com ~~{}", "x".repeat(65_536));
        let lines = markdown_at_depth(
            &oversized,
            &theme,
            160,
            0,
            super::super::mermaid::Mermaid::Off,
            true,
            false,
        );
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .all(|span| span.hyperlink.is_none())
        );
        for (source, expected) in [
            ("~~user@example.com~~", "mailto:user@example.com"),
            ("~~https://example.com/path~~", "https://example.com/path"),
            (
                "[www.user?tag@example.com](https://example.com) ~~x~~",
                "https://example.com",
            ),
        ] {
            let lines = markdown_at_depth(
                source,
                &theme,
                160,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.hyperlink.as_deref() == Some(expected)),
                "{source}: {lines:?}"
            );
        }
    }

    #[test]
    fn marked_strike_preserves_complete_native_mailboxes() {
        let theme = Theme::system();
        for (source, expected) in [
            ("o'connor@example.com ~~x~~", "mailto:o'connor@example.com"),
            ("foo/bar@example.com ~~x~~", "mailto:foo%2Fbar@example.com"),
            ("~~o'connor@example.com~~", "mailto:o'connor@example.com"),
            ("~~foo/bar@example.com~~", "mailto:foo%2Fbar@example.com"),
        ] {
            let lines = markdown_at_depth(
                source,
                &theme,
                160,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.hyperlink.as_deref() == Some(expected)),
                "{source:?}: {lines:?}"
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .all(
                        |span| span.hyperlink.as_deref() != Some("mailto:connor@example.com")
                            && span.hyperlink.as_deref() != Some("mailto:bar@example.com")
                    ),
                "{source:?}: {lines:?}"
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.strikethrough),
                "{source:?}: {lines:?}"
            );
        }
    }
    #[test]
    fn strict_strike_matches_pinned_marked_delimiters_and_code_boundaries() {
        let theme = Theme::system();
        // Expected text and strike spans were generated by the pinned Pi
        // MarkdownTokenizer with marked 18.0.11.
        for (source, expected, deleted) in [
            ("~foo ~~bar~~ baz~", "~foo bar baz~", "bar"),
            ("~~a ~b~ c~~", "a ~b~ c", "a ~b~ c"),
            ("~~x~~~", "~~x~~~", ""),
            ("x~~~a~~y", "x~~~a~~y", ""),
            (r"\~~~a~~", "~a", "a"),
            ("~~a~~~b~~", "a~~~b", "a~~~b"),
            ("*~~a`*~~", "*a`*", "a`*"),
            ("*~~a*~~", "~~a~~", ""),
            (r"~~a\~b~~", "a~b", "a~b"),
            (r"\~~a~~", "~~a~~", ""),
            ("~~a `b~~c` d", "a `bc` d", "a `b"),
            ("`~~x~~` ~~y~~", "~~x~~ y", "y"),
            ("~~a [link](url~~tail)", "a [link](urltail)", "a [link](url"),
            ("~~a~~ ~~b~~", "a b", "ab"),
        ] {
            let lines = markdown(source, &theme, 200);
            let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
            let rendered: String = spans.iter().map(|span| span.text.as_str()).collect();
            let strike: String = spans
                .iter()
                .filter(|span| span.strikethrough)
                .map(|span| span.text.as_str())
                .collect();
            assert_eq!(rendered, expected, "{source:?}");
            assert_eq!(strike, deleted, "{source:?}");
        }
    }

    #[test]
    fn strict_strike_keeps_inline_and_reference_link_destinations() {
        let theme = Theme::system();
        let url = "https://example.com/a~b";
        for source in [
            "[~~hi~~](https://example.com/a~b)",
            "~~[hi](https://example.com/a~b)~~",
            "[~~hi~~][id]\n\n[id]: https://example.com/a~b",
            "[~~hi~~][iD]\n\n[ID]: https://example.com/a~b",
            "~~[hi][id]~~\n\n[id]: https://example.com/a~b",
        ] {
            let lines = markdown_at_depth(
                source,
                &theme,
                120,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
            assert_eq!(
                spans
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect::<String>(),
                "hi",
                "{source:?}"
            );
            assert!(
                spans.iter().any(|span| span.text == "hi"
                    && span.strikethrough
                    && span.hyperlink.as_deref() == Some(url)),
                "{source:?}"
            );
        }
        let lines = markdown("~~[hi](https://example.com/a~b)~~", &theme, 120);
        let suffix = lines
            .iter()
            .flat_map(|line| &line.spans)
            .find(|span| span.text.contains("example.com"))
            .unwrap();
        assert!(suffix.strikethrough);

        // Pi compares the raw link label, including Markdown delimiters.
        let lines = markdown(
            "[~~https://example.com~~](https://example.com)",
            &theme,
            120,
        );
        let rendered: String = lines
            .iter()
            .flat_map(|line| &line.spans)
            .map(|span| span.text.as_str())
            .collect();
        assert_eq!(rendered, "https://example.com (https://example.com)");
    }

    #[test]
    fn marked_strike_preserves_offsets_after_link_label_unescaping() {
        let theme = Theme::system();
        for source in [
            r"[a\[b](https://example.com) ~~strike~~",
            "[a\\[b][id] ~~strike~~\n\n[id]: https://example.com",
            r"[a\]b](https://example.com) ~~strike~~",
            r"[a\[b](https://example.com/~~dest) ~~strike~~",
        ] {
            let lines = markdown(source, &theme, 120);
            let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
            let text: String = spans.iter().map(|span| span.text.as_str()).collect();
            assert!(
                text.contains(if source.contains(r"\]b") {
                    "a]b"
                } else {
                    "a[b"
                }),
                "{source:?}: {text:?}"
            );
            assert!(
                spans
                    .iter()
                    .any(|span| span.text == "strike" && span.strikethrough),
                "{source:?}"
            );
        }
    }

    #[test]
    fn marked_strike_unescapes_table_pipes_before_code_tokenization() {
        let theme = Theme::system();
        let source = "| header |\n| --- |\n| ~~a `x\\|y`~~ |";
        let lines = markdown(source, &theme, 120);
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert!(
            spans
                .iter()
                .any(|span| span.text.contains("a ") && span.strikethrough)
        );
        assert!(
            spans
                .iter()
                .any(|span| span.text == "x|y" && span.strikethrough),
            "{spans:?}"
        );
        assert!(!spans.iter().any(|span| span.text.contains(r"x\|y")));
    }

    #[test]
    fn inline_code_in_strikethrough_inherits_strikethrough() {
        let theme = Theme::system();
        let lines = markdown("~~deleted `code`~~ and `plain`", &theme, 80);
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        let code = spans.iter().find(|span| span.text == "code").unwrap();
        assert!(code.strikethrough);
        assert_eq!(code.color, theme.color("mdCode"));
        assert!(
            !spans
                .iter()
                .find(|span| span.text == "plain")
                .unwrap()
                .strikethrough
        );
    }
    #[test]
    fn markdown_requires_double_tildes_for_strikethrough() {
        let theme = Theme::system();
        for source in [
            "~one~",
            "before ~one~ after",
            "~**bold**~",
            "~~a ~b~ c~~",
            "~~x~~~",
        ] {
            let lines = markdown(source, &theme, 80);
            let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
            let rendered: String = spans.iter().map(|span| span.text.as_str()).collect();
            let expected = match source {
                "~**bold**~" => "~bold~",
                "~~a ~b~ c~~" => "a ~b~ c",
                _ => source,
            };
            assert_eq!(rendered, expected, "{source}");
            if source == "~~a ~b~ c~~" {
                assert!(spans.iter().all(|span| span.strikethrough));
            } else {
                assert!(spans.iter().all(|span| !span.strikethrough));
            }
            if source == "~**bold**~" {
                assert!(spans.iter().any(|span| span.text == "bold" && span.bold));
            }
        }
        let lines = markdown("~~deleted~~ and ~literal~", &theme, 80);
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert!(
            spans
                .iter()
                .any(|span| span.text == "deleted" && span.strikethrough)
        );
        assert!(
            spans
                .iter()
                .filter(|span| span.text.contains('~'))
                .all(|span| !span.strikethrough)
        );
        let lines = markdown_at_depth(
            "~[label](https://example.com)~ `~code~`",
            &theme,
            80,
            0,
            super::super::mermaid::Mermaid::Off,
            true,
            false,
        );
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert_eq!(
            spans
                .iter()
                .map(|span| span.text.as_str())
                .collect::<String>(),
            "~label~ ~code~"
        );
        assert!(
            spans.iter().any(|span| span.text == "label"
                && span.hyperlink.as_deref() == Some("https://example.com"))
        );
        let lines = markdown_at_depth(
            "~https://example.com~",
            &theme,
            80,
            0,
            super::super::mermaid::Mermaid::Off,
            true,
            false,
        );
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert_eq!(
            spans
                .iter()
                .map(|span| span.text.as_str())
                .collect::<String>(),
            "~https://example.com~"
        );
        assert!(
            spans
                .iter()
                .any(|span| span.hyperlink.as_deref() == Some("https://example.com"))
        );
    }
    #[test]
    fn fenced_code_preserves_full_info_string_and_uses_plain_fallback() {
        let theme = Theme::parse(include_str!("../../assets/themes/dark.json"), None).unwrap();
        for (source, expected, body) in [
            (
                "~~~  rust title=\"demo\"  \nfn main() {}\n~~~",
                ["```rust title=\"demo\"", "  fn main() {}", "```"],
                "fn main() {}",
            ),
            (
                "> ```txt example &amp; a\\+b\n> text\n> ```",
                ["│ ```txt example &amp; a+b", "│   text", "│ ```"],
                "text",
            ),
            (
                "- ```text example\n  content\n  ```",
                ["- ```text example", "    content", "  ```"],
                "content",
            ),
        ] {
            let lines = markdown(source, &theme, 80);
            let rows: Vec<String> = lines
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(rows, expected, "{source}");
            assert!(
                lines[0]
                    .spans
                    .iter()
                    .any(|span| span.text.starts_with("```")
                        && span.color == theme.color("mdCodeBlockBorder"))
            );
            assert!(
                lines[1]
                    .spans
                    .iter()
                    .any(|span| span.text == body && span.color == theme.color("mdCodeBlock"))
            );
        }
    }

    #[test]
    fn fence_info_wraps_and_selects_syntax_like_pi() {
        let theme = Theme::parse(include_str!("../../assets/themes/dark.json"), None).unwrap();
        let rows = markdown("```rust title=demo\nhello\n```", &theme, 12);
        let first_rows: Vec<String> = rows
            .iter()
            .take(2)
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        assert_eq!(first_rows, ["```rust", "title=demo"]);
        assert!(
            rows.iter()
                .take(2)
                .flat_map(|line| &line.spans)
                .all(|span| span.color == theme.color("mdCodeBlockBorder"))
        );

        for (info, highlighted) in [
            ("rust", true),
            ("\u{feff}rust\u{feff}", true),
            ("\u{0085}rust\u{0085}", false),
            ("rust title=demo", false),
            ("Bourne Again Shell (bash)", false),
        ] {
            let source = format!("```{info}\nfn main() {{}}\n```");
            let lines = markdown(&source, &theme, 80);
            let body = &lines[1].spans;
            if highlighted {
                assert!(body.iter().any(|span| span.text == "fn"
                    && span.color == theme.color("syntaxKeyword")), "{info:?}: {body:?}");
            } else {
                assert!(
                    body.iter().any(|span| span.text == "fn main() {}"
                        && span.color == theme.color("mdCodeBlock")),
                    "{info:?}: {body:?}"
                );
            }
        }
    }

    #[test]
    fn fence_ansi_empty_sgr_parameters_reset_attributes() {
        let theme = Theme::system();
        for (parameters, expected_color, bold, background) in [
            (";31", Color::AnsiValue(1), false, None),
            (";;31", Color::AnsiValue(1), false, None),
            ("1;;31", Color::AnsiValue(1), false, None),
            (";1;31", Color::AnsiValue(1), true, None),
            ("31;", Color::Reset, false, None),
            (";", Color::Reset, false, None),
            (";38:2::1:2:3", Color::Rgb { r: 1, g: 2, b: 3 }, false, None),
        ] {
            let source = format!("```x \x1b[1;44mA\x1b[{parameters}mB\nbody\n```");
            for width in [1, 80] {
                let lines = markdown(&source, &theme, width);
                let spans = || lines.iter().flat_map(|line| &line.spans);
                let first = spans().find(|span| span.text == "A").unwrap();
                assert!(first.bold);
                assert_eq!(first.background, Some(Color::AnsiValue(4)));
                let second = spans().find(|span| span.text == "B").unwrap();
                assert_eq!(
                    (second.color, second.bold, second.background),
                    (expected_color, bold, background),
                    "{parameters} at width {width}"
                );
            }
        }
    }

    #[test]
    fn fence_osc8_bounds_parameters_and_preserves_links() {
        let theme = Theme::system();
        for (params, retained) in [
            ("id=".to_owned() + &"p".repeat(253), true),
            ("id=".to_owned() + &"p".repeat(254), false),
            ("id=".to_owned() + &"界".repeat(85), false),
        ] {
            for terminator in ["\x07", "\x1b\\"] {
                let source = format!(
                    "```x \x1b]8;{params};https://example.test{terminator}hello world\x1b]8;;{terminator}\nbody\n```"
                );
                let lines = markdown_at_depth(
                    &source,
                    &theme,
                    8,
                    0,
                    super::super::mermaid::Mermaid::Off,
                    true,
                    false,
                );
                let linked: Vec<_> = lines
                    .iter()
                    .filter(|line| line.spans.iter().any(|span| span.hyperlink.is_some()))
                    .collect();
                assert_eq!(linked.len(), 2);
                for line in linked {
                    let mut bytes = Vec::new();
                    line.draw(&mut bytes, 8, ColorMode::TrueColor).unwrap();
                    let output = String::from_utf8(bytes).unwrap();
                    let expected_params = if retained { params.as_str() } else { "" };
                    assert!(
                        output.contains(&format!(
                            "\x1b]8;{expected_params};https://example.test{terminator}"
                        )),
                        "{output:?}"
                    );
                    assert!(output.contains(&format!("\x1b]8;;{terminator}")));
                }
            }
        }
    }

    #[test]
    fn fence_osc8_large_parameters_scale_linearly() {
        let theme = Theme::system();
        let mut sizes = Vec::new();
        for length in [10_000, 20_000, 40_000] {
            let source = format!(
                "```x \x1b]8;id={};https://example.test\x07{}\x1b]8;;\x07\nbody\n```",
                "p".repeat(length),
                "a".repeat(length)
            );
            let start = std::time::Instant::now();
            let lines = markdown_at_depth(
                &source,
                &theme,
                80,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            let mut output = Vec::new();
            for line in &lines {
                line.draw(&mut output, 80, ColorMode::TrueColor).unwrap();
            }
            eprintln!(
                "label length={length}, rows={}, output={} bytes, elapsed={:?}",
                lines.len(),
                output.len(),
                start.elapsed()
            );
            assert!(output.len() < length * 8);
            assert!(
                output
                    .windows(b"https://example.test".len())
                    .any(|part| part == b"https://example.test")
            );
            assert!(
                !output
                    .windows(64)
                    .any(|part| part.iter().all(|byte| *byte == b'p'))
            );
            sizes.push(output.len());
        }
        assert!(sizes[1] < sizes[0] * 3);
        assert!(sizes[2] < sizes[1] * 3);
    }

    #[test]
    fn fence_ansi_keeps_emoji_graphemes_across_escape_sequences() {
        let theme = Theme::system();
        for escape in ["\x1b[31m", "\x1b[2J"] {
            let input = format!("```a👩{escape}\u{200d}💻\nbody\n```");
            for width in [6, 7] {
                let lines = markdown(&input, &theme, width);
                let label: String = lines[0]
                    .spans
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect();
                assert_eq!(label, "```a👩‍💻", "{escape:?} width {width}");
                let mut output = Vec::new();
                lines[0]
                    .draw(&mut output, width, ColorMode::TrueColor)
                    .unwrap();
                let output = String::from_utf8(output).unwrap();
                assert!(output.contains("👩‍💻"));
                assert!(!output.contains("\x1b[2J"));
                let mut search = super::super::transcript_search::Search::default();
                search.paste("👩‍💻");
                assert_eq!(search.update(&lines, 0), Some(0..1));
            }
        }
    }

    #[test]
    fn fence_ansi_reuses_osc8_url_and_preserves_original_terminator() {
        let theme = Theme::system();
        let url = format!("https://example.test/{}", "x".repeat(8192 - 21));
        assert_eq!(url.len(), 8192);
        let mut input = format!("```x \x1b]8;id=fixture;{url}\x07");
        for index in 0..8000 {
            input.push_str(if index % 2 == 0 {
                "\x1b[31ma"
            } else {
                "\x1b[32mb"
            });
        }
        input.push_str("\x1b]8;;\x07\nbody\n```");
        let lines = markdown_at_depth(
            &input,
            &theme,
            9000,
            0,
            super::super::mermaid::Mermaid::Off,
            true,
            false,
        );
        let links: Vec<_> = lines[0]
            .spans
            .iter()
            .filter_map(|span| span.hyperlink.as_ref())
            .collect();
        assert_eq!(links.len(), 8000);
        assert!(links.iter().all(|link| Arc::ptr_eq(links[0], link)));
        let mut output = Vec::new();
        lines[0]
            .draw(&mut output, 9000, ColorMode::TrueColor)
            .unwrap();
        eprintln!("8000 styled spans: {} rendered bytes", output.len());
        assert!(output.len() < 1_000_000, "output bytes {}", output.len());
        let output = String::from_utf8(output).unwrap();
        assert_eq!(output.matches("\x1b]8;id=fixture;").count(), 1);
        assert!(output.contains(&format!("\x1b]8;id=fixture;{url}\x07")));
        assert!(output.contains("\x1b]8;;\x07"));

        for terminator in ["\x07", "\x1b\\"] {
            let source = format!(
                "```x \x1b]8;id=fixture;https://example.test{terminator}\x1b[31mhello world\x1b]8;;{terminator}\nbody\n```"
            );
            let lines = markdown_at_depth(
                &source,
                &theme,
                8,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            let linked: Vec<_> = lines
                .iter()
                .filter(|line| line.spans.iter().any(|span| span.hyperlink.is_some()))
                .collect();
            assert_eq!(linked.len(), 2);
            for line in linked {
                let mut output = Vec::new();
                line.draw(&mut output, 8, ColorMode::TrueColor).unwrap();
                let output = String::from_utf8(output).unwrap();
                assert!(
                    output.contains(&format!(
                        "\x1b]8;id=fixture;https://example.test{terminator}"
                    )),
                    "{output:?}"
                );
                assert!(
                    output.contains(&format!("\x1b]8;;{terminator}")),
                    "{output:?}"
                );
            }
        }
    }

    #[test]
    fn fence_ansi_colon_rgb_remains_truecolor_in_indexed_mode() {
        let theme = Theme::system();
        for sgr in [
            "38:2::1:2:3;48:2::4:5:6",
            "38:2:1:2:3;48:2:4:5:6",
            "38;2;1;2;3;48;2;4;5;6",
        ] {
            let source = format!("```x \x1b[{sgr}mcolor\x1b[0m\nbody\n```");
            let lines = markdown(&source, &theme, 80);
            let span = lines[0]
                .spans
                .iter()
                .find(|span| span.text == "color")
                .unwrap();
            assert_eq!(span.color, Color::Rgb { r: 1, g: 2, b: 3 });
            assert_eq!(span.background, Some(Color::Rgb { r: 4, g: 5, b: 6 }));
            let mut output = Vec::new();
            lines[0].draw(&mut output, 80, ColorMode::Indexed).unwrap();
            let output = String::from_utf8(output).unwrap();
            assert!(
                output.contains(&SetForegroundColor(Color::Rgb { r: 1, g: 2, b: 3 }).to_string())
            );
            assert!(
                output.contains(&SetBackgroundColor(Color::Rgb { r: 4, g: 5, b: 6 }).to_string())
            );
            let mut lines = lines;
            let mut search = super::super::transcript_search::Search::default();
            search.paste("color");
            assert!(search.update(&lines, 0).is_some());
            search.highlight(&mut lines, 0..1, &theme);
            let matched = lines[0]
                .spans
                .iter()
                .find(|span| span.text == "color")
                .unwrap();
            assert!(!matched.ansi_fg && !matched.ansi_bg);
        }
    }

    #[test]
    fn fence_ansi_preserves_style_wrap_and_search() {
        use super::super::transcript_search::Search;
        let theme = Theme::system();
        let source = "```rust \x1b[1;31;48;5;24mtitle=日本語\x1b[0m end\nbody\n```";
        let mut lines = markdown(source, &theme, 12);
        let rows: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        assert_eq!(rows, ["```rust", "title=日本語", "end", "  body", "```"]);
        for span in &lines[1].spans {
            assert_eq!(span.color, Color::AnsiValue(1));
            assert_eq!(span.background, Some(Color::AnsiValue(24)));
            assert!(span.bold);
        }
        assert_eq!(lines[2].spans[0].color, Color::Reset);
        assert!(!lines[2].spans[0].bold);

        let mut output = Vec::new();
        lines[1]
            .draw(&mut output, 12, ColorMode::TrueColor)
            .unwrap();
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains(&SetForegroundColor(Color::AnsiValue(1)).to_string()));
        assert!(output.contains(&SetBackgroundColor(Color::AnsiValue(24)).to_string()));
        assert!(output.contains("\x1b[1m"));

        let mut search = Search::default();
        search.paste("rust title=日本語");
        assert_eq!(search.update(&lines, 0), Some(0..2));
        search.highlight(&mut lines, 0..2, &theme);
        assert!(lines[1].spans.iter().all(|span| span.inverse));
        for residue in ["[1;31", "[0m"] {
            let mut search = Search::default();
            search.paste(residue);
            assert_eq!(search.update(&lines, 0), None);
        }
    }

    #[test]
    fn fence_ansi_handles_osc_apc_csi_and_streamed_prefixes() {
        let theme = Theme::system();
        for terminator in ["\x07", "\x1b\\"] {
            let source = format!(
                "```rust \x1b]8;id=fixture;https://example.test{terminator}\x1b[38;2;1;2;3mhello world\x1b]8;;{terminator}\x1b[39m\x1b]0;ignored{terminator}\x1b_ignored{terminator}\x1b[2J end\nbody\n```"
            );
            let lines = markdown_at_depth(
                &source,
                &theme,
                10,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            let rows: Vec<String> = lines
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(rows, ["```rust", "hello", "world end", "  body", "```"]);
            for (row, word) in [(1, "hello"), (2, "world")] {
                let span = lines[row]
                    .spans
                    .iter()
                    .find(|span| span.text == word)
                    .unwrap();
                assert_eq!(span.color, Color::Rgb { r: 1, g: 2, b: 3 });
                assert_eq!(span.hyperlink.as_deref(), Some("https://example.test"));
            }
            assert!(lines[2].spans.last().unwrap().hyperlink.is_none());
            let mut output = Vec::new();
            lines[2]
                .draw(&mut output, 10, ColorMode::TrueColor)
                .unwrap();
            let output = String::from_utf8(output).unwrap();
            assert!(
                output.contains(&SetForegroundColor(Color::Rgb { r: 1, g: 2, b: 3 }).to_string())
            );
            assert!(!output.contains("\x1b[2J"));
            assert!(!output.contains("ignored"));
        }

        for suffix in [
            "\x1b",
            "\x1b[",
            "\x1b[31",
            "\x1b]8;;https://example.test",
            "\x1b_ignored",
        ] {
            let lines = markdown(&format!("```rust {suffix}"), &theme, 20);
            let label: String = lines[0].spans.iter().map(Span::searchable).collect();
            assert_eq!(label, "```rust ", "{suffix:?}");
        }
    }

    #[test]
    fn fence_ansi_keeps_search_only_whitespace_at_the_wrap() {
        use super::super::transcript_search::Search;
        let theme = Theme::system();
        let mut lines = markdown(
            "```rust  \x1b[31m\u{85}\x1b[39m  verylongtitle=demo\nbody\n```",
            &theme,
            20,
        );
        let visible: String = lines[0]
            .spans
            .iter()
            .map(|span| span.text.as_str())
            .collect();
        assert_eq!(visible, "```rust");
        let mut search = Search::default();
        search.paste("rust \u{85}");
        assert_eq!(search.update(&lines, 0), Some(0..1));
        search.highlight(&mut lines, 0..1, &theme);
        assert!(
            lines[0]
                .spans
                .iter()
                .any(|span| span.text == "rust" && span.bold)
        );
        let mut search = Search::default();
        search.paste("rust\u{85}");
        assert_eq!(search.update(&lines, 0), None);
    }

    #[test]
    fn fence_info_wraps_search_only_controls_at_word_boundaries() {
        let theme = Theme::parse(include_str!("../../assets/themes/dark.json"), None).unwrap();
        for (width, info, expected) in [
            (12, "rust\u{85} title=demo", vec!["```rust", "title=demo"]),
            (12, "rust\u{feff} title=demo", vec!["```rust", "title=demo"]),
            (12, "rust\u{85}   title=demo", vec!["```rust", "title=demo"]),
            (
                12,
                "rust  \u{85}  title=demo",
                vec!["```rust", "title=demo"],
            ),
            (
                12,
                "rust\u{85} 日本語 test",
                vec!["```rust 日本", "語 test"],
            ),
            (12, "rust\u{85} 👩‍💻 test", vec!["```rust 👩‍💻", "test"]),
            (
                8,
                "rust\u{85} title=demo",
                vec!["```rust", "title=de", "mo"],
            ),
            (20, "rust\u{85} title=demo", vec!["```rust title=demo"]),
            (12, "\u{85}rust title=demo", vec!["```rust", "title=demo"]),
            (12, "rust title=demo\u{85}", vec!["```rust", "title=demo"]),
        ] {
            let source = format!("```{info}\nbody\n```");
            let lines = markdown(&source, &theme, width);
            let label = &lines[..expected.len()];
            let actual: Vec<String> = label
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(actual, expected, "{info:?} at {width}");
            assert!(
                label
                    .iter()
                    .flat_map(|line| &line.spans)
                    .all(|span| span.color == theme.color("mdCodeBlockBorder"))
            );
            if info.contains('\u{85}') {
                let searchable: String = label
                    .iter()
                    .flat_map(|line| &line.spans)
                    .map(Span::searchable)
                    .collect();
                assert_eq!(
                    searchable.matches('\u{85}').count(),
                    1,
                    "{info:?} at {width}"
                );
            }
        }
    }

    #[test]
    fn nested_fence_keeps_search_only_spaces_invisible() {
        let theme = Theme::system();
        let lines = markdown(
            "- ```rust  \u{85}  verylongtitle=demo\n  body\n  ```",
            &theme,
            22,
        );
        let rows: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        assert_eq!(&rows[..2], ["- ```rust", "  verylongtitle=demo"]);
        assert!(
            lines[0]
                .spans
                .iter()
                .any(|span| span.text.is_empty() && span.searchable() == "  \u{85}  ")
        );
    }

    #[test]
    fn word_wrap_preserves_search_text_and_styles_across_spans() {
        let first = Span::new("alpha\u{85} beta", Color::Red);
        let second = Span::new(" gamma", Color::Blue);
        let lines = wrap_words(&[first, second], 7);
        let visible: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        assert_eq!(visible, ["alpha", "beta", "gamma"]);
        let searchable: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(Span::searchable).collect())
            .collect();
        assert_eq!(searchable, ["alpha\u{85}", "beta", "gamma"]);
        assert_eq!(lines[0].spans[0].color, Color::Red);
        assert_eq!(lines[1].spans[0].color, Color::Red);
        assert_eq!(lines[2].spans[0].color, Color::Blue);
    }

    #[test]
    #[ignore = "manual performance measurement"]
    fn long_searchable_word_wrap_measurement() {
        let theme = Theme::system();
        for (size, control) in [(80_000, true), (160_000, false), (160_000, true)] {
            let mut text = "x".repeat(size);
            if control {
                text.insert(size / 2, '\u{85}');
            }
            let span = Span::new(text.clone(), Color::Red);
            let start = std::time::Instant::now();
            let lines = wrap_words(&[span], 80);
            eprintln!(
                "{size} characters, control={control}: wrap {:?}, {} lines",
                start.elapsed(),
                lines.len()
            );
            assert_eq!(lines.len(), size / 80);

            let entry = Entry::Assistant(text.into());
            let start = std::time::Instant::now();
            let lines = entry.render(&theme, 80, false, true, TranscriptOptions::default());
            eprintln!(
                "{size} characters, control={control}: transcript {:?}, {} lines",
                start.elapsed(),
                lines.len()
            );
            assert!(lines.len() >= size / 80);
        }
    }

    #[test]
    fn mermaid_fence_uses_decoded_parser_info() {
        use super::super::mermaid::Mermaid;
        let theme = Theme::system();
        for (info, diagram) in [
            ("mermaid", true),
            ("mermaid&#32;title=demo", true),
            ("mermaidish&#32;title=demo", false),
        ] {
            let source = format!("```{info}\nflowchart LR\nA[Build] --> B[Ship]\n```");
            let lines = markdown_at_depth(&source, &theme, 80, 0, Mermaid::Final, false, false);
            let rows: Vec<String> = lines
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(
                rows.iter().any(|row| row.contains("flowchart LR")),
                !diagram,
                "{info}: {rows:?}"
            );
            assert_eq!(rows[0].starts_with("```"), !diagram, "{info}: {rows:?}");
        }
    }

    #[test]
    fn markdown_partial_closing_fences_keep_their_rows_when_completed() {
        let theme = Theme::parse(include_str!("../../assets/themes/dark.json"), None).unwrap();
        let rows = |source| {
            markdown(source, &theme, 80)
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
        };
        for (partial, complete) in [
            ("```ts\nconst x = 1;\n``", "```ts\nconst x = 1;\n```"),
            ("```ts\n``", "```ts\n```"),
            ("````\n```", "````\n````"),
            ("~~~~~\n~~~~", "~~~~~\n~~~~~"),
            (
                "> ```ts\n> const x = 1;\n> ``",
                "> ```ts\n> const x = 1;\n> ```",
            ),
            (
                "- item\n  ~~~\n  sample\n  ~~",
                "- item\n  ~~~\n  sample\n  ~~~",
            ),
            (
                "> - item\n>   ```\n>   sample\n>   ``",
                "> - item\n>   ```\n>   sample\n>   ```",
            ),
        ] {
            assert_eq!(rows(partial), rows(complete), "{partial:?}");
        }
        for (source, literal) in [
            ("```ts\nconst x = 1;\n``\n```", "``"),
            ("    ```\n    ``", "``"),
            ("~~~~~\n~~~~\n~~~~~", "~~~~"),
            ("```ts\n``\n", "``"),
            ("> ```ts\n> ``\n\nafter", "``"),
            ("- item\n  ```ts\n  ``\n- another item", "``"),
        ] {
            assert!(
                rows(source)
                    .iter()
                    .any(|row| row.trim_start_matches(['│', ' ']) == literal),
                "{source:?}"
            );
        }
    }

    #[test]
    fn mermaid_partial_closing_fences_render_like_complete_fences() {
        use super::super::mermaid::Mermaid;

        let theme = Theme::system();
        for (open, partial) in [("```", "``"), ("~~~~~", "~~~~")] {
            let body = format!("{open}mermaid\nflowchart LR\nA[Build] --> B[Ship]\n");
            for (name, mode) in [("final", Mermaid::Final), ("streaming", Mermaid::Streaming)] {
                let render = |source: String| {
                    Entry::Assistant(source.into())
                        .render(
                            &theme,
                            80,
                            false,
                            true,
                            TranscriptOptions {
                                mermaid: mode,
                                ..TranscriptOptions::default()
                            },
                        )
                        .iter()
                        .map(|line| {
                            line.spans
                                .iter()
                                .map(|span| span.text.as_str())
                                .collect::<String>()
                        })
                        .collect::<Vec<_>>()
                };
                let complete = render(format!("{body}{open}"));
                assert!(
                    complete
                        .iter()
                        .any(|row| row.contains("Build") && row.contains("Ship"))
                );
                assert!(!complete.iter().any(|row| row.contains("mermaid")));
                assert_eq!(render(body.clone()), complete, "{name}, unclosed {open}");
                assert_eq!(
                    render(format!("{body}{partial}")),
                    complete,
                    "{name}, partial {open}"
                );
            }
        }
    }

    #[test]
    fn transcript_code_block_indent_changes_only_code_rows() {
        let source =
            "intro `inline`\n\n```rust\nfn main() {}\n```\n\n> ```unknown\n> nested\n> ```";
        for theme_source in [
            include_str!("../../assets/themes/dark.json"),
            include_str!("../../assets/themes/light.json"),
        ] {
            let theme = Theme::parse(theme_source, None).unwrap();
            let entry = Entry::Assistant(source.into());
            for (configured, prefix) in [(None, "  "), (Some(""), ""), (Some("· "), "· ")] {
                let lines = entry.render(
                    &theme,
                    80,
                    false,
                    true,
                    TranscriptOptions {
                        code_block_indent: configured,
                        ..TranscriptOptions::default()
                    },
                );
                let row_text = |line: &Line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                };
                let rows = lines.iter().map(row_text).collect::<Vec<_>>();
                assert_eq!(rows[0], "intro inline");
                assert_eq!(rows[2], "```rust");
                assert_eq!(rows[3], format!("{prefix}fn main() {{}}"));
                assert_eq!(rows[4], "```");
                assert!(rows.iter().any(|row| row == &format!("│ {prefix}nested")));
                assert_eq!(lines[2].spans[0].color, theme.color("mdCodeBlockBorder"));
                if !prefix.is_empty() {
                    assert_eq!(lines[3].spans[0].color, theme.color("mdCodeBlock"));
                }
                assert!(lines[3].spans.iter().any(|span| {
                    span.text == "fn" && span.color == theme.color("syntaxKeyword")
                }));
            }
        }
    }

    #[test]
    fn transcript_code_block_indent_keeps_narrow_wide_text_and_strips_controls() {
        let entry = Entry::user("```\n日本\n```".into());
        let lines = entry.render(
            &Theme::system(),
            4,
            false,
            true,
            TranscriptOptions {
                code_block_indent: Some("│\n\x07  >>>"),
                ..TranscriptOptions::default()
            },
        );
        let rows = lines
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect::<String>()
            })
            .collect::<Vec<_>>();
        assert_eq!(&rows[..4], ["```", "│ 日", "│ 本", "```"]);
    }

    #[test]
    fn empty_fenced_code_has_one_indented_content_row() {
        for language in ["", "rust", "unknown-language"] {
            for content in ["", "\n"] {
                let source = format!("before\n\n```{language}\n{content}```\n\nafter");
                let theme = Theme::system();
                let lines = markdown(&source, &theme, 80);
                let rendered: Vec<String> = lines
                    .iter()
                    .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                    .collect();
                assert_eq!(
                    rendered,
                    [
                        "before",
                        "",
                        &format!("```{language}"),
                        "  ",
                        "```",
                        "",
                        "after"
                    ],
                    "{source:?}"
                );
                assert_eq!(lines[3].spans[0].color, theme.color("mdCodeBlock"));
            }
        }
    }
    #[test]
    fn fenced_code_separates_following_blocks_without_trailing_blank_line() {
        for source in ["```\ncode\n```\nnext", "```\ncode\n```\n\nnext"] {
            let lines: Vec<String> = markdown(source, &Theme::system(), 80)
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(lines, ["```", "  code", "```", "", "next"]);
        }
        let lines = markdown("```\ncode\n```", &Theme::system(), 80);
        assert_eq!(lines.len(), 3);
        for source in [
            "hello this is text\n```\ncode block\n```\nmore text",
            "hello this is text\n\n```\ncode block\n```\n\nmore text",
        ] {
            let lines: Vec<String> = markdown(source, &Theme::system(), 80)
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(
                lines,
                [
                    "hello this is text",
                    "",
                    "```",
                    "  code block",
                    "```",
                    "",
                    "more text"
                ]
            );
        }
    }

    #[test]
    fn tilde_fences_preserve_source_indentation() {
        for (source, expected) in [
            (
                "before\n  ~~~\n  body\n body\nnone\n    four\n  ~~~",
                vec![
                    "before",
                    "",
                    "```",
                    "    body",
                    "   body",
                    "  none",
                    "      four",
                    "```",
                ],
            ),
            (
                "- one\n    ~~~\n    body\n   body\n  none\n    ~~~",
                vec![
                    "- one",
                    "  ```",
                    "      body",
                    "     body",
                    "    none",
                    "  ```",
                ],
            ),
            (
                "> one\n>   ~~~\n>   body\n>  body\n> none\n>   ~~~",
                vec![
                    "│ one",
                    "│",
                    "│ ```",
                    "│     body",
                    "│    body",
                    "│   none",
                    "│ ```",
                ],
            ),
            ("- ~~~\n  body\n  ~~~", vec!["- ```", "    body", "  ```"]),
            ("  ```\n  body\n  ```", vec!["```", "  body", "```"]),
            ("  ~~~\n  partial", vec!["```", "    partial", "```"]),
        ] {
            let lines: Vec<_> = markdown(source, &Theme::system(), 36)
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                        .trim_end()
                        .to_owned()
                })
                .collect();
            assert_eq!(lines, expected, "{source:?}");
        }
    }

    #[test]
    fn fenced_code_preserves_line_states_and_typescript_fallback() {
        let mut definition: serde_json::Value =
            serde_json::from_str(include_str!("../../assets/themes/dark.json")).unwrap();
        definition["name"] = "custom".into();
        definition["colors"]["syntaxKeyword"] = "#123456".into();
        definition["colors"]["syntaxComment"] = "#654321".into();
        definition["colors"]["mdCodeBlock"] = "#abcdef".into();
        let theme = Theme::parse(&definition.to_string(), None).unwrap();
        for language in ["javascript", "ts", "typescript", "tsx", "TypeScript"] {
            let source = format!(
                "```{language}\n// comment\nconst value = 1;\n\nconst jsx = <div>ok</div>;\n```"
            );
            let lines = markdown(&source, &theme, 80);
            let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
            assert!(
                spans.iter().any(|span| span.text.contains("comment")
                    && span.color == theme.color("syntaxComment")),
                "{language}"
            );
            assert!(
                spans.iter().any(|span| span.text.contains("const")
                    && span.color == theme.color("syntaxKeyword")),
                "{language}: {spans:?}"
            );
            let rendered: Vec<String> = lines
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(
                rendered,
                [
                    format!("```{language}"),
                    "  // comment".into(),
                    "  const value = 1;".into(),
                    "  ".into(),
                    "  const jsx = <div>ok</div>;".into(),
                    "```".into()
                ]
            );
        }
        let lines = markdown(
            "```python\n# comment\ndef hello():\n    pass\n```",
            &theme,
            80,
        );
        assert!(lines.iter().flat_map(|line| &line.spans).any(|span| span.text.contains("def") && span.color == theme.color("syntaxKeyword")));
    }
    #[test]
    fn fenced_code_uses_active_theme_roles_and_plain_fallback() {
        let mut definition: serde_json::Value =
            serde_json::from_str(include_str!("../../assets/themes/dark.json")).unwrap();
        definition["name"] = "custom".into();
        definition["colors"]["syntaxKeyword"] = "#123456".into();
        definition["colors"]["syntaxComment"] = "#654321".into();
        definition["colors"]["mdCodeBlock"] = "#abcdef".into();
        let theme = Theme::parse(&definition.to_string(), None).unwrap();
        let lines = markdown(
            "```rust\nfn main() {\n  // hello\n}\n```\n\n```unknown-language\nplain code\n```",
            &theme,
            80,
        );
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert!(
            spans
                .iter()
                .any(|span| span.text.contains("fn") && span.color == theme.color("syntaxKeyword")),
            "{spans:?}"
        );
        assert!(
            spans
                .iter()
                .any(|span| span.text.contains("hello")
                    && span.color == theme.color("syntaxComment"))
        );
        assert!(spans.iter().any(
            |span| span.text.contains("plain code") && span.color == theme.color("mdCodeBlock")
        ));

        definition["colors"]["syntaxKeyword"] = "#ff0000".into();
        let changed = Theme::parse(&definition.to_string(), None).unwrap();
        let lines = markdown("```rust\nfn main() {}\n```", &changed, 80);
        assert!(
            lines.iter().flat_map(|line| &line.spans).any(
                |span| span.text.contains("fn") && span.color == changed.color("syntaxKeyword")
            )
        );
        let system = Theme::system();
        let lines = markdown("```rust\n// comment\n```", &system, 80);
        assert!(lines.iter().flat_map(|line| &line.spans).any(|span| {
            span.text.contains("comment")
                && span.color == system.color("syntaxComment")
                && span.dim == system.is_dim("syntaxComment")
        }));
    }
    #[test]
    fn markdown_separates_paragraphs_from_headings_and_quotes() {
        for (source, expected) in [
            ("one\n# Head", vec!["one", "", "Head"]),
            ("one\n\n# Head", vec!["one", "", "Head"]),
            ("one\n> quote", vec!["one", "", "│ quote"]),
            ("one\n\n> quote", vec!["one", "", "│ quote"]),
            ("> one\n> # Head", vec!["│ one", "│ ", "│ Head"]),
            ("> one\n> > quote", vec!["│ one", "│ ", "│ │ quote"]),
            ("one\n- item", vec!["one", "- item"]),
            ("- one\n  # Head", vec!["- one", "  Head"]),
            ("- one\n  > quote", vec!["- one", "  │ quote"]),
        ] {
            let rendered: Vec<String> = markdown(source, &Theme::system(), 36)
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(rendered, expected, "{source:?}");
        }
    }

    #[test]
    fn markdown_separates_headings_from_following_blocks() {
        for (source, expected) in [
            ("# Hello\nworld", vec!["Hello", "", "world"]),
            ("# Hello\n\nworld", vec!["Hello", "", "world"]),
            ("# Hello\n## Next", vec!["Hello", "", "Next"]),
            ("# Hello\n\n", vec!["Hello", ""]),
        ] {
            let rendered: Vec<String> = markdown(source, &Theme::system(), 80)
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(rendered, expected, "{source:?}");
        }
    }
    #[test]
    fn markdown_heading_ignores_nonrendered_reference_definitions() {
        for (source, expected) in [
            ("# Hello\n\n[ref]: https://example.com", vec!["Hello", ""]),
            (
                "# Hello\n\n[ref]: https://example.com\n\nworld",
                vec!["Hello", "", "", "world"],
            ),
            (
                "# First\n\n## Last\n\n[ref]: https://example.com",
                vec!["First", "", "Last", ""],
            ),
        ] {
            let rendered: Vec<String> = markdown(source, &Theme::system(), 80)
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(rendered, expected, "{source:?}");
        }
    }
    #[test]
    fn markdown_keeps_blank_lines_between_paragraphs() {
        let theme = Theme::system();
        for source in [
            "first\n\nsecond",
            "first\n\n\nsecond",
            "> first\n>\n> second",
        ] {
            let lines = markdown(source, &theme, 80);
            let rendered: Vec<String> = lines
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            if source.starts_with('>') {
                assert_eq!(rendered, ["│ first", "│ ", "│ second"]);
            } else {
                assert_eq!(rendered, ["first", "", "second"]);
            }
        }
        let lines = markdown("first  \nsecond", &theme, 80);
        assert_eq!(lines.len(), 2);
    }
    #[test]
    fn markdown_list_block_indentation_does_not_add_a_blank_row() {
        let rule = format!("  {}", "─".repeat(34));
        let nested_rule = format!("│   {}", "─".repeat(32));
        for (source, expected) in [
            ("- one\n  ***\n\n  text", vec!["- one", &rule, "", "  text"]),
            (
                "- one\n  ### head\n\n  text",
                vec!["- one", "  ### head", "", "  text"],
            ),
            (
                "- one\n  > quote\n  ***\n- tail",
                vec!["- one", "  │ quote", &rule, "- tail"],
            ),
            (
                "> - one\n>   > quote\n>   ----\n> - tail",
                vec!["│ - one", "│   │ quote", &nested_rule, "│ - tail"],
            ),
        ] {
            let rendered: Vec<String> = markdown(source, &Theme::system(), 36)
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(rendered, expected, "{source:?}");
        }
    }

    #[test]
    fn markdown_spaces_loose_list_items_at_each_depth() {
        let theme = Theme::system();
        for (source, expected) in [
            (
                "- first\n\n- second\n- third",
                vec!["- first", "", "- second", "", "- third"],
            ),
            ("- first\n- second", vec!["- first", "- second"]),
            (
                "- outer\n  - one\n\n  - two\n- next",
                vec!["- outer", "    - one", "", "    - two", "- next"],
            ),
            ("- > quote\n- next", vec!["- │ quote", "- next"]),
            (
                "- > first\n\n- > second\n- > third",
                vec!["- │ first", "", "- │ second", "", "- │ third"],
            ),
            (
                "- > first\r\n \r\n- > second",
                vec!["- │ first", "", "- │ second"],
            ),
            ("- > first\n- > second", vec!["- │ first", "- │ second"]),
            (
                "- outer\n  - > first\n\n  - > second\n- next",
                vec!["- outer", "    - │ first", "", "    - │ second", "- next"],
            ),
        ] {
            let actual: Vec<String> = markdown(source, &theme, 80)
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(actual, expected, "{source}");
        }
    }

    #[test]
    fn blank_lines_inside_fenced_code_do_not_make_the_list_loose() {
        let source = "- ```\n  a\n\n  b\n  ```\n- ```\n  c\n  ```";
        assert!(
            loose_list_offsets(source, Options::ENABLE_TABLES | Options::ENABLE_TASKLISTS)
                .is_empty()
        );
    }

    #[test]
    fn quoted_block_only_loose_list_keeps_item_spacing() {
        let source = "> - > first\n>\n> - > second";
        let options = Options::ENABLE_TABLES | Options::ENABLE_TASKLISTS;
        assert!(!loose_list_offsets(source, options).is_empty());
        assert!(blank_list_separator(" > >  ", 2));
        assert!(!blank_list_separator("> > content", 2));
        assert!(!blank_list_separator("> >", 1));
        let lines = markdown(source, &Theme::system(), 80);
        let text: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        assert!(text.iter().any(|line| line == "│ "), "{text:?}");
    }

    #[test]
    fn loose_block_lists_keep_configured_bullet_style() {
        let theme = Theme::parse(include_str!("../../assets/themes/dark.json"), None).unwrap();
        let lines = markdown("- > first\n\n- > second", &theme, 80);
        let bullets: Vec<_> = lines
            .iter()
            .flat_map(|line| &line.spans)
            .filter(|span| span.text == "- ")
            .collect();
        assert_eq!(bullets.len(), 2);
        assert!(
            bullets
                .iter()
                .all(|span| span.color == theme.color("mdListBullet"))
        );
        assert!(lines.iter().any(|line| line.spans.is_empty()));
    }

    #[test]
    fn system_dim_roles_survive_wrapping_and_emit_dim_attributes() {
        let system = Theme::system();
        let spans = [
            Span::themed("muted text", &system, "muted"),
            Span::themed("normal", &system, "text"),
        ];
        let lines = wrap(&spans, 6);
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.dim && span.text.contains("muted"))
        );
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| !span.dim && !span.text.is_empty())
        );
        let mut output = Vec::new();
        lines[0].draw(&mut output, 6, ColorMode::TrueColor).unwrap();
        assert!(String::from_utf8(output).unwrap().contains("\x1b[2m"));
        let custom = Theme::parse(include_str!("../../assets/themes/dark.json"), None).unwrap();
        assert!(!Span::themed("muted", &custom, "muted").dim);
    }

    #[test]
    fn hidden_thinking_label_uses_theme_and_skips_blank_blocks() {
        let theme = Theme::system();
        let entry = Entry::Thinking {
            text: "internal text".into(),
            expanded: None,
        };
        let options = TranscriptOptions {
            padding: 1,
            hidden_thinking_label: Some("Extension\nlabel"),
            ..Default::default()
        };
        let rows = entry.render(&theme, 20, false, false, options);
        assert_eq!(rows.len(), 3);
        for (line, text) in rows.iter().zip(["Extension", "label"]) {
            assert!(line.spans.iter().any(|span| {
                span.text == text && span.italic && span.color == theme.color("thinkingText")
            }));
        }
        let options = TranscriptOptions {
            hidden_thinking_label: Some(" \n \u{feff}"),
            ..options
        };
        assert!(entry.render(&theme, 20, false, false, options).is_empty());
        assert!(!entry.render(&theme, 20, false, true, options).is_empty());

        let long_label = "wide label\n".repeat(128);
        let options = TranscriptOptions {
            hidden_thinking_label: Some(&long_label),
            ..options
        };
        // The label is clipped to 16 visual rows, followed by transcript spacing.
        assert_eq!(entry.render(&theme, 20, false, false, options).len(), 17);
    }

    #[test]
    fn thinking_renders_markdown_with_thinking_style_and_no_mermaid_transform() {
        let mut json: serde_json::Value =
            serde_json::from_str(include_str!("../../assets/themes/dark.json")).unwrap();
        json["colors"]["mdCode"] = json["colors"]["text"].clone();
        json["colors"]["thinkingText"] = serde_json::json!("#ff0000");
        let theme = Theme::parse(&json.to_string(), None).unwrap();
        let entry = Entry::Thinking {
            text: "plain **bold** `code` [label](https://example.org) https://example.com\n\n```rust\nlet value = 42;\n```\n\n```mermaid\nflowchart LR\nA --> B\n```".into(),
            expanded: None,
        };
        let options = TranscriptOptions {
            mermaid: super::super::mermaid::Mermaid::Final,
            ..Default::default()
        };
        let hidden = entry.render(&theme, 80, false, false, options);
        assert!(
            hidden
                .iter()
                .flat_map(|line| &line.spans)
                .any(|s| s.text == "Thinking...")
        );
        let lines = entry.render(&theme, 80, false, true, options);
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert!(spans.iter().any(|s| s.text.contains("plain")
            && s.italic
            && s.color == theme.color("thinkingText")));
        assert!(spans.iter().any(|s| s.text == "bold"
            && s.bold
            && s.italic
            && s.color == theme.color("thinkingText")));
        assert!(
            spans
                .iter()
                .any(|s| s.text == "code" && s.color == theme.color("mdCode"))
        );
        assert!(spans.iter().any(|s| s.text.contains("```mermaid")));
        assert!(spans.iter().any(|s| s.text.contains("A --> B")));
        for label in ["label", "https://example.com"] {
            assert!(
                spans
                    .iter()
                    .any(|s| s.text == label && s.italic && s.color == theme.color("mdLink")),
                "{label}"
            );
        }
        assert!(spans.iter().any(|s| s.text.contains("value")
            && !s.italic
            && s.color != theme.color("thinkingText")));
    }

    #[test]
    fn bounded_component_lines_preserve_the_wrapped_prefix() {
        let theme = Theme::system();
        let lines = vec![vec![pi_rs::UiComponentSpan {
            text: "◆ab\ncd".repeat(512),
            ..Default::default()
        }]];
        assert!(component_lines_bounded(&lines, &theme, 2, 0).is_empty());
        let expected = component_lines(&lines, &theme, 2);
        let actual = component_lines_bounded(&lines, &theme, 2, 3);
        assert_eq!(actual.len(), 3);
        for (actual, expected) in actual.iter().zip(expected.iter()) {
            assert_eq!(actual.spans, expected.spans);
        }
    }

    #[test]
    fn extension_message_renderer_controls_padding_colors_and_sanitized_rows() {
        let theme = Theme::load("dark", &[], std::path::Path::new("."), false, false).unwrap();
        let entry = Entry::CustomMessage {
            id: 1,
            custom_type: "card".into(),
            text: "fallback".into(),
            images: vec![],
            rendered: Some(pi_rs::RenderedCustomMessage {
                lines: vec![vec![pi_rs::UiComponentSpan {
                    text: "status\u{7}".into(),
                    color: Some("accent".into()),
                    bold: true,
                    ..Default::default()
                }]],
                background: Some("customMessageBg".into()),
                padding: 2,
            }),
        };
        let rows = entry.render(&theme, 40, false, true, TranscriptOptions::default());
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].background, None);
        assert_eq!(rows[1].background, Some(theme.color("customMessageBg")));
        assert_eq!(rows[1].spans[0].text, "  ");
        assert_eq!(rows[1].spans[1].text, "status");
        assert_eq!(rows[1].spans[1].color, theme.color("accent"));
        assert!(rows[1].spans[1].bold);
    }

    #[test]
    fn custom_message_uses_markdown_theme_and_safe_terminal_output() {
        let theme = Theme::system();
        let entry = Entry::CustomMessage {
            id: 1,
            rendered: None,
            custom_type: "fixture\x1b]bad".into(),
            text: "**bold**\n\nplain \x1b]0;bad\x07text".into(),
            images: vec![],
        };
        for width in [12, 80] {
            let lines = entry.render(
                &theme,
                width,
                false,
                true,
                TranscriptOptions {
                    padding: 1,
                    ..Default::default()
                },
            );
            assert!(
                lines
                    .iter()
                    .any(|line| line.background == Some(theme.color("customMessageBg")))
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.bold
                        && span.color == theme.color("customMessageLabel")
                        && span.text.contains("fixture"))
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.bold && span.text == "bold")
            );
            let mut output = Vec::new();
            for line in lines {
                line.draw(&mut output, width, ColorMode::TrueColor).unwrap();
            }
            assert!(
                !output
                    .windows(b"\x1b]0;bad".len())
                    .any(|part| part == b"\x1b]0;bad")
            );
            assert!(!output.contains(&7));
        }
    }

    #[test]
    fn custom_message_base_style_does_not_replace_colliding_markdown_roles() {
        let mut json: serde_json::Value =
            serde_json::from_str(include_str!("../../assets/themes/dark.json")).unwrap();
        json["colors"]["mdCode"] = json["colors"]["text"].clone();
        json["colors"]["customMessageText"] = serde_json::json!("#ff0000");
        let theme = Theme::parse(&json.to_string(), None).unwrap();
        let entry = Entry::CustomMessage {
            id: 1,
            rendered: None,
            custom_type: "x".into(),
            text: "plain `code`".into(),
            images: vec![],
        };
        let lines = entry.render(&theme, 80, false, false, TranscriptOptions::default());
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert!(
            spans.iter().any(|span| span.text.contains("plain")
                && span.color == theme.color("customMessageText"))
        );
        assert!(
            spans
                .iter()
                .any(|span| span.text == "code" && span.color == theme.color("mdCode"))
        );
        let mut dim = Line::themed("text", &theme, "text");
        dim.spans[0].dim = true;
        custom_message_base_style(std::slice::from_mut(&mut dim), &theme);
        assert_eq!(dim.spans[0].color, theme.color("customMessageText"));
        assert_eq!(dim.spans[0].dim, theme.is_dim("customMessageText"));
    }

    #[test]
    fn skill_invocation_hides_the_body_and_keeps_user_text_visible() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let entry = Entry::user(
            "<skill name=\"fixture\" location=\"/tmp/SKILL.md\">\n**skill body**\n</skill>\n\nUser request".into(),
        );
        let theme = Theme::system();
        let options = TranscriptOptions {
            expand_key: Some(KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL)),
            ..TranscriptOptions::default()
        };
        let collapsed = entry.render(&theme, 80, false, true, options);
        let text: String = collapsed
            .iter()
            .flat_map(|line| &line.spans)
            .map(|span| span.text.as_str())
            .collect();
        assert!(text.contains("[skill] fixture (Ctrl+G to expand)"));
        assert!(!text.contains("skill body"));
        assert!(collapsed.iter().any(|line| {
            line.background == Some(theme.color("userMessageBg"))
                && line.spans.iter().any(|span| span.text == "User request")
        }));
        let expanded = entry.render(&theme, 80, true, true, options);
        assert!(
            expanded
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.bold && span.text == "skill body")
        );
    }

    #[test]
    fn summaries_fold_the_markdown_and_use_the_configured_expand_key() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let options = TranscriptOptions {
            padding: 1,
            expand_key: Some(KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL)),
            ..TranscriptOptions::default()
        };
        let mut entry = Entry::Summary {
            id: 7,
            kind: SummaryKind::Compaction {
                tokens_before: 12_345,
            },
            text: "**recovered context**".into(),
            expanded: None,
        };
        let theme = Theme::system();
        let render = |entry: &Entry, expand| entry.render(&theme, 72, expand, true, options);
        let folded = render(&entry, false);
        let text: String = folded
            .iter()
            .flat_map(|line| &line.spans)
            .map(|span| span.text.as_str())
            .collect();
        assert!(text.contains("Compacted from 12,345 tokens (Ctrl+G to expand)"));
        assert!(!text.contains("recovered context"));
        assert!(
            folded
                .iter()
                .any(|line| line.background == Some(theme.color("customMessageBg")))
        );
        if let Entry::Summary { expanded, .. } = &mut entry {
            *expanded = Some(true);
        }
        assert!(
            render(&entry, false)
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.bold && span.text == "recovered context")
        );
    }

    #[test]
    fn list_continuations_keep_indent_and_deep_quotes_are_bounded() {
        let theme = Theme::system();
        let lines = markdown("- abcdefghijkl", &theme, 8);
        let text = |line: &Line| {
            line.spans
                .iter()
                .map(|span| span.text.as_str())
                .collect::<String>()
        };
        assert_eq!(text(&lines[0]), "- abcdef");
        assert_eq!(text(&lines[1]), "  ghijkl");
        let deep = format!("{}text", "> ".repeat(128));
        let lines = markdown(&deep, &theme, 1);
        assert!(!lines.is_empty());
        assert!(lines.len() <= deep.len());
        assert!(
            lines
                .iter()
                .all(|line| UnicodeWidthStr::width(text(line).as_str()) <= 1)
        );
    }

    #[test]
    fn user_markdown_preserves_list_markers_and_wraps_tasks() {
        let theme = Theme::system();
        let options = TranscriptOptions::default();
        let lines = user_lines("+ **bold**\n+ [x] abcdefgh", &theme, 10, options);
        let rendered: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        assert_eq!(rendered[0], "+ bold");
        assert!(
            lines[0]
                .spans
                .iter()
                .any(|span| span.text == "bold" && span.bold)
        );
        assert_eq!(rendered[1], "+ [x] abcd");
        assert_eq!(rendered[2], "      efgh");
        assert!(
            lines[..3]
                .iter()
                .all(|line| line.background == Some(theme.color("userMessageBg")))
        );
        let assistant = markdown("- [ ] pending\n  - child", &theme, 40);
        let rendered: Vec<String> = assistant
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        assert_eq!(rendered, ["- [ ] pending", "    - child"]);
        let escaped = user_lines(r"\*literal\*", &theme, 40, options);
        let text: String = escaped
            .iter()
            .flat_map(|line| &line.spans)
            .map(|span| span.text.as_str())
            .collect();
        assert_eq!(text, r"\*literal\*");
    }

    #[test]
    fn reference_headings_fences_and_quote_continuations() {
        let theme = Theme::system();
        let lines = markdown(
            "# Top\n\n### Third\n\n```rust\nlet x = 1;\n```\n\n> A long quoted sentence wraps.\n>\n> > nested quote\n",
            &theme,
            16,
        );
        let texts: Vec<_> = lines
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect::<String>()
            })
            .collect();
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.text == "Top" && span.underline)
        );
        assert!(texts.iter().any(|line| line == "### Third"));
        assert!(texts.iter().any(|line| line == "```rust"));
        assert!(texts.iter().any(|line| line == "  let x = 1;"));
        assert!(texts.iter().any(|line| line == "```"));
        let quote_lines: Vec<_> = texts.iter().filter(|line| line.starts_with("│ ")).collect();
        assert!(quote_lines.len() >= 3, "{texts:?}");
        assert!(
            quote_lines.iter().any(|line| line.starts_with("│ │ ")),
            "{texts:?}"
        );
        assert!(
            texts
                .iter()
                .all(|line| UnicodeWidthStr::width(line.as_str()) <= 16)
        );
        for width in 1..=3 {
            let narrow = markdown("> > > nested quote", &theme, width);
            assert!(narrow.len() < 20);
            assert!(narrow.iter().all(|line| {
                line.spans
                    .iter()
                    .map(|span| UnicodeWidthStr::width(span.text.as_str()))
                    .sum::<usize>()
                    <= width
            }));
        }
        assert_eq!(
            markdown("---", &theme, 120)[0].spans[0].text.len() / "─".len(),
            80
        );
    }

    #[test]
    fn tool_renderer_keeps_per_section_fallback_and_uses_host_theme() {
        let theme = Theme::system();
        let styled = || pi_rs::RenderedExtensionRows {
            lines: vec![vec![pi_rs::UiComponentSpan {
                text: "custom\u{7}".into(),
                color: Some("accent".into()),
                bold: true,
                ..Default::default()
            }]],
            ..Default::default()
        };
        let entry = |rendered| Entry::Tool {
            id: "example".into(),
            call_id: None,
            name: "search".into(),
            arguments: r#"{"pattern":"test"}"#.into(),
            output: "fallback result".into(),
            failed: true,
            finished: true,
            numbered_diff: None,
            render_records: None,
            render_call_id: None,
            rendered: Some(std::sync::Arc::new(rendered)),
            parts: Vec::new(),
        };
        let default_shell = entry(pi_rs::RenderedTool {
            call: Some(styled()),
            ..Default::default()
        });
        let lines = default_shell.render(&theme, 40, false, false, TranscriptOptions::default());
        assert_eq!(lines[0].spans[0].text, "custom");
        assert_eq!(lines[0].spans[0].color, theme.color("accent"));
        assert!(lines[0].spans[0].bold);
        assert_eq!(lines[0].background, Some(theme.color("toolErrorBg")));
        assert_eq!(lines[1].spans[0].text, "fallback result");

        let self_framed = entry(pi_rs::RenderedTool {
            shell: pi_rs::ToolRenderShell::SelfFramed,
            call: None,
            result: Some(styled()),
        });
        let lines = self_framed.render(
            &theme,
            40,
            false,
            false,
            TranscriptOptions {
                padding: 4,
                ..Default::default()
            },
        );
        assert!(lines[0].spans.is_empty());
        assert_eq!(lines[1].spans[0].text, "search test");
        assert_eq!(lines[2].spans[0].text, "custom");
        assert!(lines.iter().all(|line| line.background.is_none()));
    }

    #[test]
    fn edit_preview_reserves_space_for_the_custom_heading_and_both_changes() {
        let theme = Theme::system();
        let operation = uuid::Uuid::new_v4();
        for shell in [
            pi_rs::ToolRenderShell::default(),
            pi_rs::ToolRenderShell::SelfFramed,
        ] {
            let entry = Entry::Tool {
                id: "preview".into(),
                call_id: None,
                name: "edit".into(),
                arguments: r#"{"path":"b.txt"}"#.into(),
                output: String::new(),
                failed: false,
                finished: false,
                numbered_diff: None,
                render_records: None,
                render_call_id: None,
                rendered: Some(std::sync::Arc::new(pi_rs::RenderedTool {
                    shell,
                    call: Some(pi_rs::RenderedExtensionRows {
                        lines: vec![
                            vec![],
                            vec![pi_rs::UiComponentSpan {
                                text: "  ".into(),
                                ..Default::default()
                            }],
                            vec![pi_rs::UiComponentSpan {
                                text: "custom edit b.txt".into(),
                                color: Some("accent".into()),
                                ..Default::default()
                            }],
                        ],
                        ..Default::default()
                    }),
                    result: None,
                })),
                parts: vec![ToolPart::EditPreview {
                    text: "-1 old\n+1 new\n 2 context\n 3 more".into(),
                    is_error: false,
                    omitted: false,
                    awaiting_frame: Some(operation),
                    diff_sha256: None,
                }],
            };
            let lines = entry.render(
                &theme,
                64,
                false,
                true,
                TranscriptOptions {
                    edit_preview_height: Some(3),
                    ..Default::default()
                },
            );
            let frame: Vec<_> = lines
                .iter()
                .filter(|line| line.edit_preview_frame == Some(operation))
                .collect();
            let text: Vec<String> = frame
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(text.len(), 3, "{text:?}");
            assert_eq!(text[0].trim(), "custom edit b.txt");
            let full = entry.render(&theme, 64, false, true, TranscriptOptions::default());
            let title = full
                .iter()
                .position(|line| line.spans.iter().any(|span| span.text == "custom edit b.txt"))
                .unwrap();
            assert!(title >= 2, "the unconstrained call keeps its spacers");
            assert!(
                text[1].contains("-1 old") && text[2].contains("+1 new"),
                "{text:?}"
            );
            assert!(
                frame[0]
                    .spans
                    .iter()
                    .any(|s| s.text == "custom edit b.txt" && s.color == theme.color("accent"))
            );
        }
    }

    #[test]
    fn collapsed_tool_previews_follow_pi_limits() {
        let theme = Theme::system();
        let numbered = (1..=30)
            .map(|number| format!("row-{number:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        let render = |name: &str, output: &str, failed, parts, expanded| {
            let entry = Entry::Tool {
                id: "tool".into(),
                call_id: None,
                name: name.into(),
                arguments: r#"{"path":"p"}"#.into(),
                output: output.into(),
                failed,
                finished: true,
                numbered_diff: None,
                render_records: None,
                render_call_id: None,
                rendered: None,
                parts,
            };
            entry
                .render(&theme, 40, expanded, true, TranscriptOptions::default())
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
                .join("\n")
        };

        let read = render(
            "read",
            &numbered,
            false,
            vec![ToolPart::TruncationNotice("[cut]".into())],
            false,
        );
        assert!(!read.contains("row-") && !read.contains("more lines") && !read.contains("[cut]"));
        assert!(render("read", &numbered, false, vec![], true).contains("row-30"));
        assert!(render("read", &numbered, true, vec![], false).contains("row-10"));

        let bash = render("bash", &format!("{numbered}\n"), false, vec![], false);
        assert!(bash.contains("… 25 earlier lines"));
        assert!(!bash.contains("row-25") && bash.contains("row-26") && bash.contains("row-30"));
        // One logical line that wraps over many screen rows is limited too.
        let long = render("bash", &"x".repeat(400), false, vec![], false);
        assert_eq!(long.lines().filter(|line| line.contains("xxxx")).count(), 5);

        let user = render("bash", &numbered, false, vec![ToolPart::UserShell], false);
        assert!(!user.contains("row-10") && user.contains("row-11"));
        assert!(user.find("row-30") < user.find("… 10 more lines"));

        for (name, shown) in [("grep", 15), ("find", 20), ("ls", 20), ("other", 5)] {
            let text = render(name, &numbered, false, vec![], false);
            assert!(text.contains(&format!("row-{shown:02}")), "{name}");
            assert!(!text.contains(&format!("row-{:02}", shown + 1)), "{name}");
        }
    }

    #[test]
    fn collapsed_fallback_uses_configured_line_limit_and_expand_key() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let theme = Theme::system();
        let entry = Entry::Tool {
            id: "t".into(),
            call_id: None,
            name: "other".into(),
            arguments: "{}".into(),
            output: (0..8).map(|i| format!("line {i}")).collect::<Vec<_>>().join("\n"),
            failed: false,
            finished: true,
            numbered_diff: None,
            render_records: None,
            render_call_id: None,
            rendered: None,
            parts: Vec::new(),
        };
        let collapsed = entry.render(
            &theme,
            40,
            false,
            false,
            TranscriptOptions {
                collapsed_lines: Some(3),
                expand_key: Some(KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL)),
                ..Default::default()
            },
        );
        let text = |lines: &[Line]| -> Vec<String> {
            lines
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect::<String>())
                .collect()
        };
        let collapsed_text = text(&collapsed);
        assert!(collapsed_text.iter().any(|line| line.contains("line 0")), "{collapsed_text:?}");
        assert!(collapsed_text.iter().any(|line| line.contains("line 2")), "{collapsed_text:?}");
        assert!(!collapsed_text.iter().any(|line| line.contains("line 3")), "{collapsed_text:?}");
        assert!(
            collapsed_text.iter().any(|line| line.contains("5 more lines (Ctrl+G to expand)")),
            "{collapsed_text:?}"
        );
        let expanded = entry.render(
            &theme,
            40,
            true,
            false,
            TranscriptOptions { collapsed_lines: Some(3), ..Default::default() },
        );
        assert!(text(&expanded).iter().any(|line| line.contains("line 7")));
    }

    #[test]
    fn collapsed_custom_result_is_host_capped() {
        let theme = Theme::system();
        let rows = |n: usize| pi_rs::RenderedExtensionRows {
            lines: (0..n)
                .map(|i| {
                    vec![pi_rs::UiComponentSpan { text: format!("row {i}"), ..Default::default() }]
                })
                .collect(),
            ..Default::default()
        };
        let entry = Entry::Tool {
            id: "t".into(),
            call_id: None,
            name: "search".into(),
            arguments: "{}".into(),
            output: "".into(),
            failed: false,
            finished: true,
            numbered_diff: None,
            render_records: None,
            render_call_id: None,
            rendered: Some(std::sync::Arc::new(pi_rs::RenderedTool {
                result: Some(rows(9)),
                ..Default::default()
            })),
            parts: Vec::new(),
        };
        let collapsed = entry.render(
            &theme,
            40,
            false,
            false,
            TranscriptOptions { collapsed_lines: Some(3), ..Default::default() },
        );
        let text = collapsed
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect::<String>())
            .collect::<Vec<_>>();
        assert!(text.iter().any(|line| line.contains("row 2")), "{text:?}");
        assert!(!text.iter().any(|line| line.contains("row 3")), "{text:?}");
        assert!(text.iter().any(|line| line.contains("more lines")), "{text:?}");
        let expanded = entry.render(
            &theme,
            40,
            true,
            false,
            TranscriptOptions { collapsed_lines: Some(3), ..Default::default() },
        );
        assert!(expanded.iter().any(|line| line.spans.iter().any(|span| span.text.contains("row 8"))));
    }

    #[test]
    fn completed_numbered_edits_keep_the_pi_panel_layout_when_tools_collapse() {
        let theme = Theme::system();
        let mut output = (1..=14)
            .map(|number| format!("+{number:>2} content-{number}"))
            .collect::<Vec<_>>()
            .join("\n");
        output.push_str("\n-15     foo\n+15     bar foo");
        let entry = Entry::Tool {
            id: "edit-14".into(),
            call_id: None,
            name: "edit".into(),
            arguments: r#"{"file_path":"sample.txt"}"#.into(),
            output: String::new(),
            failed: false,
            finished: true,
            numbered_diff: Some(output),
            render_records: None,
            render_call_id: None,
            rendered: None,
            parts: Vec::new(),
        };
        let render = |expanded| {
            entry.render(
                &theme,
                48,
                expanded,
                true,
                TranscriptOptions {
                    padding: 1,
                    ..Default::default()
                },
            )
        };
        let collapsed = render(false);
        let expanded = render(true);
        assert_eq!(collapsed.len(), expanded.len());
        for (collapsed, expanded) in collapsed.iter().zip(expanded) {
            assert_eq!(collapsed.spans, expanded.spans);
            assert_eq!(collapsed.background, expanded.background);
        }
        let text = collapsed
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect::<String>()
            })
            .collect::<Vec<_>>();
        assert_eq!(text[..4], ["", " edit sample.txt", "", " + 1 content-1"]);
        assert_eq!(
            text[16..],
            [
                " +14 content-14",
                " -15     foo",
                " +15     bar foo",
                "",
                ""
            ]
        );
        assert!(collapsed[1].spans[1].bold);
        assert_eq!(collapsed[1].spans[2].color, theme.color("accent"));
        assert!(collapsed[17].spans.iter().all(|span| !span.inverse));
        assert!(
            collapsed[18]
                .spans
                .iter()
                .any(|span| span.inverse && span.text == "bar ")
        );
        assert_eq!(collapsed[19].background, Some(theme.color("toolSuccessBg")));
        assert!(collapsed[20].background.is_none());
    }

    #[test]
    fn expanded_tools_keep_text_and_images_in_sequence() {
        use base64::Engine;
        let mut bytes = std::io::Cursor::new(Vec::new());
        image::RgbaImage::from_pixel(1, 1, image::Rgba([255, 0, 0, 255]))
            .write_to(&mut bytes, image::ImageFormat::Png)
            .unwrap();
        let image = super::super::images::InlineAttachment::new(pi_rs::ImageContent {
            data: base64::engine::general_purpose::STANDARD.encode(bytes.into_inner()),
            mime_type: "image/png".into(),
        });
        let entry = Entry::Tool {
            id: "test".into(),
            call_id: None,
            name: "codemode".into(),
            arguments: "{}".into(),
            output: "before\n[image]\nafter".into(),
            failed: false,
            finished: true,
            numbered_diff: None,
            render_records: None,
            render_call_id: None,
            rendered: None,
            parts: vec![
                ToolPart::Text("before".into()),
                ToolPart::Image(image),
                ToolPart::Text("after".into()),
            ],
        };
        let lines = entry.render(
            &Theme::system(),
            80,
            true,
            true,
            TranscriptOptions {
                inline_images: Some((super::super::images::Protocol::Kitty, 60)),
                padding: 1,
                ..Default::default()
            },
        );
        let before = lines
            .iter()
            .position(|line| line.spans.iter().any(|span| span.text.contains("before")))
            .unwrap();
        let image = lines.iter().position(|line| line.image.is_some()).unwrap();
        let after = lines
            .iter()
            .position(|line| line.spans.iter().any(|span| span.text.contains("after")))
            .unwrap();
        assert!(before < image && image < after);
        assert!(
            entry
                .render(
                    &Theme::system(),
                    80,
                    false,
                    true,
                    TranscriptOptions {
                        inline_images: Some((super::super::images::Protocol::Kitty, 60)),
                        padding: 1,
                        ..Default::default()
                    }
                )
                .iter()
                .all(|line| line.image.is_none())
        );
    }

    #[test]
    fn tables_align_unicode_cells_and_wrap_at_terminal_width() {
        let source = "| Name | Count |\n| :--- | ---: |\n| 日本語 | 12 |\n| long description | 3 |";
        for width in [5, 20, 50] {
            let lines = markdown(source, &Theme::system(), width);
            assert!(lines.iter().all(|line| {
                line.spans
                    .iter()
                    .map(|span| UnicodeWidthStr::width(span.text.as_str()))
                    .sum::<usize>()
                    <= width
            }));
            let text = lines
                .iter()
                .flat_map(|line| line.spans.iter().map(|span| span.text.as_str()))
                .collect::<String>();
            assert!(text.contains("12"));
            assert!(text.contains("日本"));
        }
        let lines = markdown("[Documentation](https://example.com)", &Theme::system(), 80);
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.text.contains("https://example.com"))
        );
    }

    #[test]
    fn markdown_table_keeps_longest_words_when_columns_fit() {
        let source = "| Column One | Column Two With Detail |\n| --- | --- |\n| super**califra**gil short | otherword |\n| small | tiny |";
        let lines = markdown(source, &Theme::system(), 32);
        let text: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        assert!(
            text.iter()
                .any(|line| line.contains("supercalifragil") && line.contains("otherword")),
            "{text:#?}"
        );
        assert!(
            text.iter()
                .all(|line| UnicodeWidthStr::width(line.as_str()) <= 32)
        );
        let unicode =
            "| Header | Other Column Name |\n| --- | --- |\n| 日本**語文**字列 | example |";
        let lines = markdown(unicode, &Theme::system(), 32);
        assert!(lines.iter().any(|line| {
            line.spans
                .iter()
                .map(|span| span.text.as_str())
                .collect::<String>()
                .contains("日本語文字列")
        }));
        // When words cannot all fit, preserve the width bound and all content.
        let lines = markdown(
            "| A | B |\n| - | - |\n| abcdefghijk | xyzabcdefgh |",
            &Theme::system(),
            12,
        );
        let text: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        assert!(
            text.iter()
                .all(|line| UnicodeWidthStr::width(line.as_str()) <= 12)
        );
        assert!(text.iter().any(|line| line.starts_with('│')));
        let mut cells = [String::new(), String::new()];
        for line in text
            .iter()
            .skip_while(|line| !line.starts_with('├'))
            .skip(1)
        {
            if line.starts_with('└') {
                break;
            }
            for (cell, part) in cells.iter_mut().zip(line.split('│').skip(1)) {
                cell.push_str(part.trim());
            }
        }
        assert_eq!(cells, ["abcdefghijk", "xyzabcdefgh"]);
    }

    #[test]
    fn markdown_tables_separate_data_rows_after_wrapped_cells() {
        let source = "| Name | Count |\n| :--- | ---: |\n| long description | 12 |\n| 日本語 | 3 |\n| last | 40 |";
        let lines = markdown(source, &Theme::system(), 20);
        let text: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        let dividers: Vec<_> = text
            .iter()
            .enumerate()
            .filter(|(_, line)| line.starts_with('├'))
            .map(|(index, _)| index)
            .collect();
        assert_eq!(dividers.len(), 3, "{text:#?}");
        assert!(
            text[dividers[0] + 1..dividers[1]].len() > 1,
            "first row should wrap: {text:#?}"
        );
        assert!(
            text[dividers[1] + 1..dividers[2]]
                .iter()
                .any(|line| line.contains("日本")),
            "{text:#?}"
        );
        assert!(text[dividers[2] + 1].contains("last"), "{text:#?}");
        assert!(text.last().unwrap().starts_with('└'), "{text:#?}");
        assert!(
            text.iter()
                .all(|line| UnicodeWidthStr::width(line.as_str()) <= 20)
        );
        for source in ["| H |\n| - |", "| H |\n| - |\n| one |"] {
            let lines = markdown(source, &Theme::system(), 30);
            assert_eq!(
                lines
                    .iter()
                    .filter(|line| line
                        .spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                        .starts_with('├'))
                    .count(),
                1,
                "{source}"
            );
        }
    }

    #[test]
    fn bare_links_do_not_change_adjacent_table_cells() {
        let source = "| A | B | C |\n|---|---|---|\n|https://example.com|**important**|[docs](https://other.example)|\n|https://one.example|https://two.example|end|";
        let lines = markdown_at_depth(
            source,
            &Theme::system(),
            120,
            0,
            super::super::mermaid::Mermaid::Off,
            true,
            false,
        );
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert!(
            spans
                .iter()
                .any(|s| s.hyperlink.as_deref() == Some("https://example.com"))
        );
        assert!(
            spans.iter().any(|s| s.bold && s.text.contains("important")),
            "{spans:?}"
        );
        assert!(
            spans
                .iter()
                .any(|s| s.hyperlink.as_deref() == Some("https://other.example"))
        );
        assert!(
            spans
                .iter()
                .any(|s| s.hyperlink.as_deref() == Some("https://one.example"))
        );
        assert!(
            spans
                .iter()
                .any(|s| s.hyperlink.as_deref() == Some("https://two.example"))
        );
        let source = "| A | B |\n|---|---|\n|https://example.com/a\\|b|keep|";
        let lines = markdown_at_depth(
            source,
            &Theme::system(),
            120,
            0,
            super::super::mermaid::Mermaid::Off,
            true,
            false,
        );
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert!(
            spans
                .iter()
                .any(|s| s.text.contains("https://example.com/a|b")
                    && s.hyperlink.as_deref() == Some("https://example.com/a|b")),
            "{spans:?}"
        );
        assert!(spans.iter().any(|s| s.text.contains("keep")), "{spans:?}");
        let source = "| A | B |\n|---|---|\n|user@example.com|keep|";
        let lines = markdown_at_depth(
            source,
            &Theme::system(),
            100,
            0,
            super::super::mermaid::Mermaid::Off,
            true,
            false,
        );
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert!(
            spans
                .iter()
                .any(|s| s.hyperlink.as_deref() == Some("mailto:user@example.com")),
            "{spans:?}"
        );
        assert!(spans.iter().any(|s| s.text.contains("keep")));
    }

    #[test]
    fn long_link_lists_keep_every_target() {
        for (item, expected, absent_is_web) in [
            ("user@example.com", "mailto:user@example.com", true),
            ("https://example.com", "https://example.com", false),
        ] {
            let source = vec![item; 512].join(" ");
            BARE_LINK_SEARCHES.with(|counts| counts.set((0, 0)));
            let links = bare_links(&source);
            assert_eq!(links.len(), 512);
            assert!(
                links
                    .iter()
                    .all(|(_, target)| target.as_deref() == Some(expected))
            );
            let (web, mail) = BARE_LINK_SEARCHES.with(|counts| counts.get());
            assert_eq!(if absent_is_web { web } else { mail }, 1, "{item}");
        }
        for separator in ['，', '。', '・', '…', '—'] {
            let source = vec!["https://a.example/中文"; 512].join(&separator.to_string());
            BARE_WEB_MATCH_BYTES.with(|bytes| bytes.set(0));
            let links = bare_links(&source);
            assert_eq!(links.len(), 512, "{separator}");
            assert!(
                links
                    .iter()
                    .all(|(_, target)| target.as_deref() == Some("https://a.example/中文"))
            );
            assert_eq!(
                BARE_WEB_MATCH_BYTES.with(|bytes| bytes.get()),
                512 * "https://a.example/中文".len(),
                "{separator}"
            );
        }
    }

    #[test]
    fn bare_url_keeps_enclosing_emphasis_separate_from_suffix() {
        for (source, target, bold) in [
            ("**https://example.com**suffix", "https://example.com", true),
            ("*https://example.com*suffix", "https://example.com", false),
        ] {
            for hyperlinks in [false, true] {
                let lines = markdown_at_depth(
                    source,
                    &Theme::system(),
                    100,
                    0,
                    super::super::mermaid::Mermaid::Off,
                    hyperlinks,
                    false,
                );
                let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
                assert!(
                    spans.iter().any(|s| s.text == target
                        && s.underline
                        && s.bold == bold
                        && (!hyperlinks || s.hyperlink.as_deref() == Some(target))),
                    "{source}: {spans:?}"
                );
                assert!(
                    spans.iter().any(|s| s.text == "suffix"
                        && !s.bold
                        && !s.italic
                        && s.hyperlink.is_none()),
                    "{source}: {spans:?}"
                );
            }
        }
    }

    #[test]
    fn bare_emails_preserve_complete_local_parts() {
        let theme = Theme::system();
        for (address, target) in [
            ("o'connor@example.com", "mailto:o'connor@example.com"),
            ("foo!bar@example.com", "mailto:foo!bar@example.com"),
            ("foo%bar@example.com", "mailto:foo%25bar@example.com"),
            ("foo/bar@example.com", "mailto:foo%2Fbar@example.com"),
            (
                "a!#$%&'*+-/=?^_`{|}~.z@example.com",
                "mailto:a!%23$%25%26'*+-%2F%3D%3F%5E_%60%7B%7C%7D~.z@example.com",
            ),
            (
                "\"quoted local\"@example.com",
                "mailto:%22quoted%20local%22@example.com",
            ),
            ("\"a@b\"@example.com", "mailto:%22a%40b%22@example.com"),
            ("\"a,b\"@example.com", "mailto:%22a%2Cb%22@example.com"),
            (
                "\"a\\\"b\"@example.com",
                "mailto:%22a%5C%22b%22@example.com",
            ),
        ] {
            for hyperlinks in [false, true] {
                let lines = markdown_at_depth(
                    address,
                    &theme,
                    160,
                    0,
                    super::super::mermaid::Mermaid::Off,
                    hyperlinks,
                    false,
                );
                let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
                assert_eq!(
                    spans.iter().map(|s| s.text.as_str()).collect::<String>(),
                    address,
                    "{address}: {spans:?}"
                );
                assert!(
                    spans.iter().any(|s| s.underline
                        && if hyperlinks {
                            s.hyperlink.as_deref() == Some(target)
                        } else {
                            s.hyperlink.is_none()
                        }),
                    "{address}: {spans:?}"
                );
            }
        }
        for address in [
            "o’connor@example.com",
            "éconnor@example.com",
            "e\u{301}connor@example.com",
            "foo..bar@example.com",
            "é*foo*bar@example.com",
            "user@example.comé",
            "user@example.com.中国",
            "user@example.com。evil",
            "user@example.com．evil",
            "user@example.com｡evil",
        ] {
            let lines = markdown_at_depth(
                address,
                &theme,
                100,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .all(|span| span.hyperlink.is_none()),
                "{address}: {lines:?}"
            );
        }
        for (source, target) in [
            (
                "**first.last+tag@example.com**",
                "mailto:first.last+tag@example.com",
            ),
            ("**o'co*nor@example.com**", "mailto:o'co*nor@example.com"),
            ("**o'*co*nor@example.com**", "mailto:o'*co*nor@example.com"),
        ] {
            let lines = markdown_at_depth(
                source,
                &theme,
                100,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.bold && span.hyperlink.as_deref() == Some(target)),
                "{source}: {lines:?}"
            );
        }
    }

    #[test]
    fn ambiguous_www_email_candidates_are_not_linked() {
        for source in [
            "www.user?tag@example.com",
            "www.user#tag@example.com",
            "www.user/tag@example.com",
            "www.foo@example.com",
            "www.example.com/a@other.example",
            "www.example.com?to=user@other.example",
            "www.example.com#user@other.example",
            "www.user?tag@example.com.",
            "www.user?tag@example.com。后文",
        ] {
            for hyperlinks in [false, true] {
                let lines = markdown_at_depth(
                    source,
                    &Theme::system(),
                    100,
                    0,
                    super::super::mermaid::Mermaid::Off,
                    hyperlinks,
                    false,
                );
                let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
                assert_eq!(
                    spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>(),
                    source
                );
                assert!(
                    spans
                        .iter()
                        .all(|span| span.hyperlink.is_none() && !span.underline),
                    "{source}: {spans:?}"
                );
            }
        }
        for (source, target) in [
            (
                "www.example.com/a@other.example/more",
                "http://www.example.com/a@other.example/more",
            ),
            (
                "[website](http://www.user?tag@example.com)",
                "http://www.user?tag@example.com",
            ),
            (
                "<mailto:www.user?tag@example.com>",
                "mailto:www.user?tag@example.com",
            ),
        ] {
            let lines = markdown_at_depth(
                source,
                &Theme::system(),
                100,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.hyperlink.as_deref() == Some(target)),
                "{source}: {lines:?}"
            );
        }
    }

    #[test]
    fn bare_links_keep_ampersands_and_inline_markdown_delimiters() {
        let theme = Theme::system();
        let render = |source: &str, hyperlinks| {
            markdown_at_depth(
                source,
                &theme,
                160,
                0,
                super::super::mermaid::Mermaid::Off,
                hyperlinks,
                false,
            )
        };
        for (source, href) in [
            ("https://example.com/path&", "https://example.com/path&"),
            (
                "https://example.com/foo*bar*",
                "https://example.com/foo*bar",
            ),
            (
                "https://example.com/foo~~bar~~",
                "https://example.com/foo~~bar",
            ),
            (
                "https://example.com/?a=1&amp;b=2",
                "https://example.com/?a=1&amp;b=2",
            ),
            ("https://example.com/path&amp;", "https://example.com/path"),
        ] {
            let lines = render(source, true);
            let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
            assert!(
                spans
                    .iter()
                    .any(|span| span.hyperlink.as_deref() == Some(href)),
                "{source}: {spans:?}"
            );
            let fallback = render(source, false);
            let fallback: Vec<_> = fallback.iter().flat_map(|line| &line.spans).collect();
            assert!(
                fallback
                    .iter()
                    .any(|span| span.underline && span.text == href),
                "{source}: {fallback:?}"
            );
        }
        let lines = render("**https://example.com/foo*bar***", true);
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.bold
                    && span.hyperlink.as_deref() == Some("https://example.com/foo*bar"))
        );
        let lines = render(
            "`https://example.com/foo*bar*` [https://example.com/*foo*](https://other.example)",
            true,
        );
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert!(
            spans
                .iter()
                .any(|s| s.text == "https://example.com/foo*bar*" && s.hyperlink.is_none())
        );
        assert!(
            spans
                .iter()
                .any(|s| s.hyperlink.as_deref() == Some("https://other.example"))
        );
        assert!(
            spans
                .iter()
                .all(|s| s.hyperlink.as_deref() != Some("https://example.com/*foo*"))
        );
    }

    #[test]
    fn markdown_bare_links_preserve_cjk_boundaries_and_styles() {
        let theme = Theme::system();
        let render = |source: &str, hyperlinks| {
            markdown_at_depth(
                source,
                &theme,
                160,
                0,
                super::super::mermaid::Mermaid::Off,
                hyperlinks,
                false,
            )
        };
        for punctuation in "。，；：！？、“”‘’（）【】《》「」『』…—·・〈〉［］｛｝．｡｢｣､･".chars()
        {
            let source = format!("https://example.com/中文?q=搜索#片段{punctuation}后文");
            let lines = render(&source, true);
            let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
            assert!(
                spans.iter().any(|span| span.hyperlink.as_deref()
                    == Some("https://example.com/中文?q=搜索#片段")),
                "{source}: {spans:?}"
            );
            assert_eq!(
                spans
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect::<String>(),
                source
            );
            assert!(
                spans
                    .iter()
                    .any(|span| span.text.contains(punctuation) && span.hyperlink.is_none())
            );
        }
        for (source, expected) in [
            (
                "https://example.com/a_(b).，后文",
                "https://example.com/a_(b)",
            ),
            (
                "https://example.com/path(unclosed",
                "https://example.com/path",
            ),
            ("www.example.com/path", "http://www.example.com/path"),
            ("user@example.com", "mailto:user@example.com"),
            (
                "https://example.com/テストー한글",
                "https://example.com/テストー한글",
            ),
        ] {
            let lines = render(source, true);
            assert!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.underline && span.hyperlink.as_deref() == Some(expected)),
                "{source}: {lines:?}"
            );
        }
        let lines = render("Contact user@example.com and https://example.com.", false);
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert_eq!(
            spans.iter().map(|s| s.text.as_str()).collect::<String>(),
            "Contact user@example.com and https://example.com."
        );
        assert!(
            spans
                .iter()
                .any(|s| s.underline && s.text == "user@example.com")
        );
        assert!(spans.iter().all(|s| s.hyperlink.is_none()));
        let lines = render("www.example.com", false);
        assert_eq!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .map(|s| s.text.as_str())
                .collect::<String>(),
            "www.example.com (http://www.example.com)"
        );
        let lines = render("https://a.example，https://b.example", true);
        let targets: Vec<_> = lines
            .iter()
            .flat_map(|line| &line.spans)
            .filter_map(|span| span.hyperlink.as_deref())
            .collect();
        assert_eq!(targets, ["https://a.example", "https://b.example"]);
        let lines = render(
            "`https://example.com` [link](https://example.com/中文，路径)",
            true,
        );
        let spans: Vec<_> = lines.iter().flat_map(|line| &line.spans).collect();
        assert!(
            spans
                .iter()
                .any(|s| s.text == "https://example.com" && s.hyperlink.is_none())
        );
        assert!(
            spans
                .iter()
                .any(|s| s.hyperlink.as_deref() == Some("https://example.com/中文，路径"))
        );
        let lines = render("https://example.com/\u{1b}]malicious", true);
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .all(|span| !span.text.contains('\u{1b}') && span.hyperlink.is_none())
        );
    }

    #[test]
    fn markdown_links_do_not_duplicate_their_visible_destination() {
        for (source, expected) in [
            ("<https://example.com>", "https://example.com"),
            (
                "[https://example.com](https://example.com)",
                "https://example.com",
            ),
            ("<hello@example.com>", "hello@example.com"),
            (
                "[**docs**](https://example.com)",
                "docs (https://example.com)",
            ),
        ] {
            let lines = markdown(source, &Theme::system(), 100);
            let spans = lines
                .iter()
                .flat_map(|line| &line.spans)
                .collect::<Vec<_>>();
            assert_eq!(
                spans
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect::<String>(),
                expected
            );
            assert!(spans[0].underline, "{source}");
        }
    }

    #[test]
    fn markdown_links_encode_angle_bracket_email_local_parts() {
        let theme = Theme::system();
        for (address, destination, struck) in [
            (
                "dev%2Bops@example.com",
                "mailto:dev%252Bops@example.com",
                false,
            ),
            (
                "dev%2Bops@example.com",
                "mailto:dev%252Bops@example.com",
                true,
            ),
            ("dev#ops@example.com", "mailto:dev%23ops@example.com", false),
            ("dev?ops@local", "mailto:dev%3Fops@local", false),
            ("foo/bar@example.com", "mailto:foo%2Fbar@example.com", false),
        ] {
            let source = if struck {
                format!("~~<{address}>~~")
            } else {
                format!("<{address}>")
            };
            let entry = Entry::Assistant(source.into());
            for (hyperlinks, show_link_urls) in [(true, false), (true, true), (false, false)] {
                let rows = entry.render(
                    &theme,
                    100,
                    false,
                    true,
                    TranscriptOptions {
                        hyperlinks,
                        show_link_urls,
                        ..Default::default()
                    },
                );
                let spans: Vec<_> = rows.iter().flat_map(|line| &line.spans).collect();
                assert_eq!(
                    spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>(),
                    address
                );
                assert!(
                    spans.iter().all(|span| {
                        span.underline
                            && span.color == theme.color("mdLink")
                            && span.strikethrough == struck
                            && span.hyperlink.as_deref() == hyperlinks.then_some(destination)
                    }),
                    "{address}: {spans:?}"
                );
            }
        }
    }

    #[test]
    fn markdown_links_preserve_explicit_mailto_destinations() {
        let href = "mailto:dev%2Bops@example.com";
        for (source, label) in [
            (format!("[Contact]({href})"), "Contact"),
            (format!("~~[Contact]({href})~~"), "Contact"),
            (format!("~~<{href}>~~"), href),
        ] {
            let rows = Entry::Assistant(source.into()).render(
                &Theme::system(),
                100,
                false,
                true,
                TranscriptOptions {
                    hyperlinks: true,
                    ..Default::default()
                },
            );
            assert!(
                rows.iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| { span.text == label && span.hyperlink.as_deref() == Some(href) })
            );
        }
    }

    #[test]
    fn markdown_link_resolution_uses_the_session_directory_and_strips_line_suffixes() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().canonicalize().unwrap();
        let file = cwd.join("@source #1.md");
        std::fs::write(&file, "").unwrap();
        let file_url = reqwest::Url::from_file_path(&file).unwrap().to_string();
        assert!(file_url.ends_with("/@source%20%231.md"), "{file_url}");
        for href in [
            "@source #1.md",
            "./@source #1.md:12",
            "not-created/../@source #1.md:12",
            "@source #1.md:12:3",
            "@source #1.md#L12",
            "@source #1.md#L12-L14",
            "@source #1.md#L12-14",
            file.to_str().unwrap(),
        ] {
            assert_eq!(
                resolve_markdown_link(href, Some(&cwd)).as_deref(),
                Some(file_url.as_str()),
                "{href:?}"
            );
        }
        for href in ["HTTPS://pi.dev/", "mailto:a@b.c", "file:///elsewhere"] {
            assert_eq!(resolve_markdown_link(href, Some(&cwd)).as_deref(), Some(href));
        }
        for href in ["", "#L12", "#section", "missing.md", "vscode://file/notes.md",
            "ftp://example.test/x", "https://example.test/\x1b]0;bad"]
        {
            assert!(resolve_markdown_link(href, Some(&cwd)).is_none(), "{href:?}");
        }
        assert!(resolve_markdown_link("@source #1.md", None).is_none());
    }

    #[test]
    fn markdown_links_resolve_relative_session_directories_before_opening() {
        let file = std::env::current_dir().unwrap().join("Cargo.toml");
        let url = reqwest::Url::from_file_path(file).unwrap().to_string();
        for dir in [".", "missing/.."] {
            assert_eq!(
                resolve_markdown_link("Cargo.toml:4", Some(Path::new(dir))).as_deref(),
                Some(url.as_str()),
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn markdown_links_resolve_drive_relative_targets_against_the_session() {
        let root = Path::new(r"C:\session\work");
        for path in ["c:notes.md", "C:notes.md"] {
            assert_eq!(markdown_file_path(root, path).unwrap(), root.join("notes.md"));
        }
    }

    #[test]
    fn markdown_links_style_openable_labels_and_show_original_targets() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().canonicalize().unwrap();
        let file = cwd.join("AGENTS.md");
        std::fs::write(&file, "").unwrap();
        let file_url = reqwest::Url::from_file_path(&file).unwrap().to_string();
        let entry = Entry::Assistant(
            "[Source](AGENTS.md:12:3) [*Missing*](missing.md) [Web](https://pi.dev/) <mail@example.com> foo/bar@example.com ftp://example.com/pub".into(),
        );
        for source in [
            include_str!("../../assets/themes/dark.json"),
            include_str!("../../assets/themes/light.json"),
        ] {
            let theme = Theme::parse(source, None).unwrap();
            for (hyperlinks, show_link_urls) in [(true, false), (true, true), (false, false)] {
                let options = TranscriptOptions {
                    hyperlinks,
                    link_cwd: Some(&cwd),
                    show_link_urls,
                    ..Default::default()
                };
                let rows = entry.render(&theme, 150, false, true, options);
                let spans: Vec<_> = rows.iter().flat_map(|line| &line.spans).collect();
                let find = |text: &str| {
                    spans.iter().copied().find(|span| span.text == text).unwrap_or_else(|| {
                        panic!("missing {text:?} in {spans:?}");
                    })
                };
                for (label, url) in [
                    ("Source", file_url.as_str()),
                    ("Web", "https://pi.dev/"),
                    ("mail@example.com", "mailto:mail@example.com"),
                    ("foo/bar@example.com", "mailto:foo%2Fbar@example.com"),
                ] {
                    let span = find(label);
                    assert_eq!(span.color, theme.color("mdLink"));
                    assert!(span.underline);
                    assert_eq!(span.hyperlink.as_deref(), hyperlinks.then_some(url));
                }
                let missing = find("Missing");
                assert_eq!(missing.color, theme.color("text"));
                assert!(missing.italic && !missing.underline && missing.hyperlink.is_none());
                assert_eq!(find(" (missing.md)").color, theme.color("mdLinkUrl"));
                let ftp = find("ftp://example.com/pub");
                assert_eq!(ftp.color, theme.color("text"));
                assert!(!ftp.underline && ftp.hyperlink.is_none());

                let mut output = Vec::new();
                for row in &rows {
                    row.draw(&mut output, 150, ColorMode::TrueColor).unwrap();
                }
                let output = String::from_utf8(output).unwrap();
                assert_eq!(output.contains(&format!("\x1b]8;;{file_url}\x1b\\")), hyperlinks);
                assert_eq!(output.contains(" (AGENTS.md:12:3)"), !hyperlinks || show_link_urls);
                assert_eq!(output.contains(" (https://pi.dev/)"), !hyperlinks || show_link_urls);
                assert!(!output.contains(" (mailto:mail@example.com)"));
                assert!(!output.contains(" (mailto:foo%2Fbar@example.com)"));
                assert!(!output.contains("\x1b]8;;missing.md"));
            }

            let mut custom: serde_json::Value = serde_json::from_str(source).unwrap();
            custom["colors"]["mdLinkUrl"] = custom["vars"]["text"].clone();
            custom["colors"]["userMessageText"] = serde_json::json!("#ff0000");
            let theme = Theme::parse(&custom.to_string(), None).unwrap();
            let rows = Entry::user("[Missing](missing.md)".into()).render(
                &theme, 80, false, true, TranscriptOptions { hyperlinks: true, ..Default::default() },
            );
            let spans: Vec<_> = rows.iter().flat_map(|line| &line.spans).collect();
            assert!(spans.iter().any(|span| span.text == "Missing"
                && span.color == theme.color("userMessageText") && !span.underline));
            assert!(spans.iter().any(|span| span.text == " (missing.md)"
                && span.color == theme.color("mdLinkUrl") && span.hyperlink.is_none()));
        }
    }

    #[test]
    fn markdown_link_targets_inherit_surrounding_emphasis() {
        for source in [
            include_str!("../../assets/themes/dark.json"),
            include_str!("../../assets/themes/light.json"),
        ] {
            let theme = Theme::parse(source, None).unwrap();
            for (markdown, target, expected_style) in [
                (
                    "**[Bold](https://example.com)**",
                    " (https://example.com)",
                    (true, false, false),
                ),
                (
                    "*[Italic](https://example.com)*",
                    " (https://example.com)",
                    (false, true, false),
                ),
                (
                    "~~**[Struck](https://example.com)**~~",
                    " (https://example.com)",
                    (true, false, true),
                ),
                (
                    "*www.example.com*",
                    " (http://www.example.com)",
                    (false, true, false),
                ),
            ] {
                let rows = Entry::Assistant(markdown.into()).render(
                    &theme,
                    100,
                    false,
                    true,
                    TranscriptOptions {
                        hyperlinks: true,
                        show_link_urls: true,
                        ..Default::default()
                    },
                );
                let suffix = rows
                    .iter()
                    .flat_map(|line| &line.spans)
                    .find(|span| span.text == target)
                    .unwrap_or_else(|| panic!("missing target in {markdown}"));
                assert_eq!(
                    (suffix.bold, suffix.italic, suffix.strikethrough),
                    expected_style,
                    "{markdown}",
                );
                assert_eq!(suffix.color, theme.color("mdLinkUrl"));
                assert!(!suffix.underline && suffix.hyperlink.is_none());
            }
        }
    }

    #[test]
    fn package_update_notice_uses_upstream_theme_roles() {
        let entry = Entry::PackageUpdates(vec!["example.invalid/team/repo".into()]);
        for source in [
            include_str!("../../assets/themes/dark.json"),
            include_str!("../../assets/themes/light.json"),
        ] {
            let theme = Theme::parse(source, None).unwrap();
            let lines = entry.render(&theme, 80, false, true, TranscriptOptions::default());
            assert_eq!(lines[1].spans[0].text, "─".repeat(80));
            assert_eq!(lines[1].spans[0].color, theme.color("warning"));
            assert_eq!(lines.last().unwrap().spans, lines[1].spans);
            let title = &lines[2].spans[1];
            assert_eq!(title.text, "Package Updates Available");
            assert_eq!(title.color, theme.color("warning"));
            assert!(title.bold);
            assert_eq!(lines[3].spans[1].color, theme.color("muted"));
            assert_eq!(lines[3].spans[2].text, "pi update --extensions");
            assert_eq!(lines[3].spans[2].color, theme.color("accent"));
            assert_eq!(lines[4].spans[1].color, theme.color("muted"));
            assert_eq!(lines[5].spans[1].text, "- example.invalid/team/repo");
            assert_eq!(lines[5].spans[1].color, theme.color("text"));
            let narrow = entry.render(&theme, 50, false, true, TranscriptOptions::default());
            assert!(narrow.iter().flat_map(|line| &line.spans).any(|span|
                span.text.contains("--extensions") && span.color == theme.color("accent")
            ));
            assert!(narrow.iter().all(|line| text_width(&display_text(&line.spans)) <= 50));
        }
    }

    #[test]
    fn changelog_markdown_uses_transcript_link_options_in_both_themes() {
        use crate::changelog::Notice;

        let directory = tempfile::tempdir().unwrap();
        let cwd = directory.path().canonicalize().unwrap();
        let source = cwd.join("source.md");
        std::fs::write(&source, "").unwrap();
        let file_url = reqwest::Url::from_file_path(source).unwrap();
        let notes = "[Release](https://pi.dev/changelog)\n\n[Source](source.md#L12-L14)";
        let entries = [
            Entry::Changelog(Notice::Full(notes.into())),
            Entry::Changelog(Notice::ExtensionsFull(notes.into())),
        ];

        for source in [
            include_str!("../../assets/themes/dark.json"),
            include_str!("../../assets/themes/light.json"),
        ] {
            let theme = Theme::parse(source, None).unwrap();
            for entry in &entries {
                for (hyperlinks, show_link_urls) in [(true, false), (true, true), (false, false)] {
                    let options = TranscriptOptions {
                        hyperlinks,
                        link_cwd: Some(&cwd),
                        show_link_urls,
                        ..Default::default()
                    };
                    let rows = entry.render(&theme, 100, false, true, options);
                    for (label, href, destination) in [
                        (
                            "Release",
                            "https://pi.dev/changelog",
                            "https://pi.dev/changelog",
                        ),
                        ("Source", "source.md#L12-L14", file_url.as_str()),
                    ] {
                        let label = rows
                            .iter()
                            .flat_map(|line| &line.spans)
                            .find(|span| span.text == label)
                            .expect("changelog link label");
                        assert_eq!(label.color, theme.color("mdLink"));
                        assert!(label.underline);
                        assert_eq!(
                            label.hyperlink.as_deref(),
                            hyperlinks.then_some(destination)
                        );

                        let target = format!(" ({href})");
                        let suffix = rows
                            .iter()
                            .flat_map(|line| &line.spans)
                            .find(|span| span.text == target);
                        assert_eq!(
                            suffix.map(|span| (span.color, span.hyperlink.as_deref())),
                            (!hyperlinks || show_link_urls)
                                .then_some((theme.color("mdLinkUrl"), None)),
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn osc8_links_wrap_and_close_before_padding() {
        let lines = markdown_at_depth(
            "[**documentation**](https://example.com)",
            &Theme::system(),
            6,
            0,
            super::super::mermaid::Mermaid::Off,
            true,
            false,
        );
        assert!(lines.len() >= 2);
        assert_eq!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .map(|s| s.text.as_str())
                .collect::<String>(),
            "documentation"
        );
        for line in lines
            .iter()
            .filter(|line| line.spans.iter().any(|span| !span.text.is_empty()))
        {
            let mut bytes = Vec::new();
            line.draw(&mut bytes, 6, ColorMode::TrueColor).unwrap();
            let output = String::from_utf8(bytes).unwrap();
            assert!(output.contains("\x1b]8;;https://example.com\x1b\\"));
            assert!(output.contains("\x1b]8;;\x1b\\"));
            assert!(!output.contains(" (https://example.com)"));
        }
        assert!(!safe_hyperlink("https://example.com/\x1b]0;bad"));
    }

    #[test]
    fn osc8_skips_oversized_destinations_and_keeps_link_text() {
        let theme = Theme::system();
        let long_url = format!("https://example.com/{}", "x".repeat(20_000));
        for (source, visible) in [
            (long_url.clone(), long_url.as_str()),
            (format!("[**documentation**]({long_url})"), "documentation"),
        ] {
            let lines = markdown_at_depth(
                &source,
                &theme,
                80,
                0,
                super::super::mermaid::Mermaid::Off,
                true,
                false,
            );
            let mut bytes = Vec::new();
            for line in &lines {
                line.draw(&mut bytes, 80, ColorMode::TrueColor).unwrap();
            }
            assert!(!String::from_utf8(bytes).unwrap().contains("\x1b]8;"));
            assert_eq!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .map(|span| span.text.as_str())
                    .collect::<String>(),
                visible
            );
        }

        let prefix = "https://example.com/";
        let at_limit = format!("{prefix}{}", "🌐".repeat((8192 - prefix.len()) / 2));
        assert_eq!(at_limit.encode_utf16().count(), 8192);
        assert_eq!(
            osc8_destination(true, &at_limit).as_deref(),
            Some(at_limit.as_str())
        );
        assert!(osc8_destination(true, &format!("{at_limit}x")).is_none());
    }

    #[test]
    fn detects_hyperlinks_conservatively_with_explicit_override() {
        let detect = |values: &[(&str, &str)], tmux: bool| {
            detect_hyperlinks(
                |key| {
                    values
                        .iter()
                        .find(|(name, _)| *name == key)
                        .map(|(_, value)| (*value).to_owned())
                },
                || tmux,
            )
        };
        assert!(detect(&[("TERM_PROGRAM", "iTerm.app")], false));
        assert!(detect(&[("TERM", "alacritty")], false));
        assert!(detect(&[("TERM", "alacritty-direct")], false));
        assert!(detect(
            &[("TERM", "xterm-256color"), ("ALACRITTY_WINDOW_ID", "0")],
            false
        ));
        assert!(!detect(
            &[("TERM", "screen-256color"), ("ALACRITTY_WINDOW_ID", "0")],
            true
        ));
        assert!(!detect(
            &[("TERM", "screen-256color"), ("TERM_PROGRAM", "iTerm.app")],
            true
        ));
        assert!(!detect(
            &[("TMUX", "1"), ("TERM_PROGRAM", "iTerm.app")],
            false
        ));
        assert!(detect(&[("TMUX", "1")], true));
        assert!(detect(&[("TERM", "screen"), ("PI_HYPERLINKS", "1")], false));
        assert!(!detect(
            &[("TERM_PROGRAM", "kitty"), ("PI_HYPERLINKS", "0")],
            true
        ));
        assert!(!detect(&[], false));
        for key in [
            "KITTY_WINDOW_ID",
            "GHOSTTY_RESOURCES_DIR",
            "WEZTERM_PANE",
            "WARP_SESSION_ID",
            "WARP_TERMINAL_SESSION_UUID",
            "ITERM_SESSION_ID",
            "WT_SESSION",
            "ALACRITTY_WINDOW_ID",
        ] {
            assert!(!detect(&[(key, "")], false), "{key}");
        }
        assert!(detect(
            &[("TMUX", ""), ("TERM_PROGRAM", "iTerm.app")],
            false
        ));
    }
    #[test]
    fn table_padding_uses_the_same_cells_as_terminal_drawing() {
        let theme = Theme::system();
        let lines = markdown("| xx |\n| --- |\n| **ل**ا |", &theme, 6);
        let data = lines
            .iter()
            .find(|line| line.spans.iter().any(|span| span.text == "ل"))
            .unwrap();
        assert!(data.spans.iter().any(|span| span.text == "ل" && span.bold));
        let mut output = Vec::new();
        data.draw(&mut output, 6, ColorMode::Indexed).unwrap();
        assert_eq!(
            strip_shell_ansi(&String::from_utf8(output).unwrap()),
            "│ لا │"
        );
    }

    #[test]
    fn long_japanese_message_draw_skips_grapheme_clipping() {
        let theme = Theme::system();
        let entry = Entry::Assistant(
            format!(
                "**日本語の履歴**。[参照](https://example.test/) {}",
                "全角の文章を繰り返します。ＡＢＣカナ".repeat(256)
            )
            .into(),
        );
        let options = TranscriptOptions {
            hyperlinks: true,
            ..TranscriptOptions::default()
        };
        for (width, mode) in [(81, ColorMode::TrueColor), (41, ColorMode::Indexed)] {
            let rows = entry.render(&theme, width, false, false, options);
            let mut wide_rows = 0;
            for (index, row) in rows.iter().enumerate() {
                let mut text = display_text(&row.spans).into_owned();
                let cells: usize = DisplayGraphemes::new(&row.spans)
                    .map(|(_, cells)| cells)
                    .sum();
                assert_eq!(
                    simple_draw_extent(&row.spans, width),
                    Some((text.len(), cells))
                );
                wide_rows += usize::from(text.len() > width);

                let mut output = Vec::new();
                row.draw(&mut output, width, mode).unwrap();
                let output = String::from_utf8(output).unwrap();
                if index == 0 {
                    assert!(row.spans.iter().any(|span| span.bold));
                    assert!(output.contains("\x1b]8;;https://example.test/\x1b\\"));
                    assert!(output.contains("\x1b]8;;\x1b\\"));
                }
                text.push_str(&" ".repeat(width - cells));
                assert_eq!(strip_shell_ansi(&output), text);
            }
            assert!(wide_rows > 64);

            let first = &rows[0];
            assert_eq!(simple_draw_extent(&first.spans, 1), None);
            let mut clipped = Vec::new();
            first.draw(&mut clipped, 1, mode).unwrap();
            assert_eq!(strip_shell_ansi(&String::from_utf8(clipped).unwrap()), " ");
        }
    }

    #[test]
    fn display_prefix_keeps_full_grapheme_context_without_copying_unread_text() {
        for text in ["🇯🇵🇺🇸🇯\u{301}B", "e\u{301}👩🏽‍💻", "क्\u{200d}ष", "\r\nلا"]
        {
            let expected: Vec<_> = text
                .grapheme_indices(true)
                .map(|(start, glyph)| (start..start + glyph.len(), grapheme_width(glyph)))
                .collect();
            // Try each two-span split, and also put every code point in its own span.
            for (split, _) in text.char_indices() {
                let spans = [
                    Span::new("", Color::Reset),
                    Span {
                        text: text[..split].into(),
                        ..Span::new("", Color::Reset)
                    },
                    Span {
                        text: text[split..].into(),
                        ..Span::new("", Color::Reset)
                    },
                ];
                assert_eq!(
                    DisplayGraphemes::new(&spans).collect::<Vec<_>>(),
                    expected,
                    "{text:?} at {split}"
                );
            }
            let spans: Vec<_> = text
                .chars()
                .map(|ch| Span {
                    text: ch.to_string(),
                    ..Span::new("", Color::Reset)
                })
                .collect();
            assert_eq!(simple_draw_extent(&spans, 80), None);
            assert_eq!(
                DisplayGraphemes::new(&spans).collect::<Vec<_>>(),
                expected,
                "{text:?}"
            );
        }
        let suffix = format!("{}🇵{}", "\u{301}".repeat(129), "x".repeat(64 * 1024));
        let spans = [
            Span::new("🇯", Color::Reset),
            Span::new(suffix, Color::Reset),
        ];
        let mut glyphs = DisplayGraphemes::new(&spans);
        assert_eq!(glyphs.next(), Some((0..262, 2)));
        assert_eq!(glyphs.next(), Some((262..266, 2)));
        assert!(glyphs.prefix.len() < 512);
    }

    #[test]
    fn regional_indicator_review_styled_flag_is_atomic() {
        let theme = Theme::system();
        let source = "**🇯**🇵";
        let text = |line: &Line| {
            line.spans
                .iter()
                .map(|span| span.text.as_str())
                .collect::<String>()
        };
        let expected = "🇯🇵";
        let rendered = markdown(source, &theme, 2);
        let visible: Vec<_> = rendered
            .iter()
            .map(text)
            .filter(|row| !row.is_empty())
            .collect();
        assert_eq!(visible, [expected]);
        let styled = &rendered[0].spans;
        assert!(styled.iter().any(|span| span.text == "🇯" && span.bold));
        assert!(styled.iter().any(|span| span.text == "🇵" && !span.bold));

        let mut line = Line::plain("🇯", Color::Green);
        line.spans[0].bold = true;
        line.spans.push(Span::new("🇵", Color::Red));
        line.spans[1].hyperlink = Some("https://example.test/".into());
        line.spans.push(Span::new("B", Color::Blue));
        for width in [1, 2, 3] {
            let mut output = Vec::new();
            line.draw(&mut output, width, ColorMode::Indexed).unwrap();
            let output = String::from_utf8(output).unwrap();
            assert_eq!(
                strip_shell_ansi(&output).trim_end(),
                ["", "", expected, "🇯🇵B"][width]
            );
            assert_eq!(output.contains("https://example.test/"), width >= 2);
        }
        assert!(line.link_ranges(1).is_empty());
        assert_eq!(
            line.link_ranges(2),
            [(0..2, "https://example.test/".into())]
        );
        for col in [0, 1, 2] {
            let mut marked = line.clone();
            marked.mark_cursor(col);
            let inverse: String = marked
                .spans
                .iter()
                .filter(|span| span.inverse)
                .map(|span| span.text.as_str())
                .collect();
            assert_eq!(inverse, if col < 2 { expected } else { "B" });
            assert!(
                marked
                    .spans
                    .iter()
                    .any(|span| span.text == "🇵" && span.hyperlink.is_some())
            );
        }
    }

    #[test]
    fn regional_indicator_width_wraps_marks_cursor_and_clips() {
        for glyph in ["🇯", "🇯🇵", "界"] {
            let text = format!("A{glyph}B");
            let mut line = Line::plain(&text, Color::Green);
            let wrapped = wrap_words(&line.spans, 3);
            let prefix = format!("A{glyph}");
            let rows: Vec<String> = wrapped
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert_eq!(rows, [prefix.as_str(), "B"]);

            let mut output = Vec::new();
            line.draw(&mut output, 3, ColorMode::Indexed).unwrap();
            let output = String::from_utf8(output).unwrap();
            assert!(output.contains(&prefix));
            assert!(!output.contains('B'));

            line.mark_cursor(2);
            let marked = line.spans.iter().find(|span| span.inverse).unwrap();
            assert_eq!(marked.text, glyph);
            assert_eq!(marked.color, Color::Green);
        }

        let line = Line::plain("e\u{301}·B", Color::Green);
        let mut output = Vec::new();
        line.draw(&mut output, 2, ColorMode::Indexed).unwrap();
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("e\u{301}·"));
        assert!(!output.contains('B'));
    }

    #[test]
    fn wraps_styles_without_splitting_graphemes_or_allowing_escapes() {
        let lines = wrap(&[Span::new("日本👩‍💻\x1b[31m", Color::Green)], 4);
        assert_eq!(lines[0].spans[0].text, "日本");
        assert!(
            lines
                .iter()
                .flat_map(|l| &l.spans)
                .all(|s| !s.text.contains('\x1b'))
        );
    }
    #[test]
    fn markdown_renders_headings_lists_and_highlighted_code() {
        let lines = markdown(
            "# Title\n\n**bold**\n\n- item\n\n```rust\nlet x = 1;\n```",
            &Theme::system(),
            80,
        );
        assert!(
            lines
                .iter()
                .flat_map(|l| &l.spans)
                .any(|s| s.bold && s.text == "Title")
        );
        assert!(lines.iter().flat_map(|l| &l.spans).any(|s| s.text == "- "));
        assert!(
            lines
                .iter()
                .flat_map(|l| &l.spans)
                .any(|s| s.text.contains("let"))
        );
    }
}
