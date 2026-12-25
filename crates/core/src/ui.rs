//! Optional native interaction surface supplied by an embedding application.
use serde::{Deserialize, Serialize};

use crate::{CancellationToken, ExtensionResult};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WidgetPlacement {
    #[default]
    AboveEditor,
    BelowEditor,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UiComponentSpan {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub color: Option<String>,
    #[serde(default)]
    pub bold: bool,
    #[serde(default)]
    pub italic: bool,
    #[serde(default)]
    pub underline: bool,
    #[serde(default)]
    pub inverse: bool,
}

/// The active terminal palette, without theme file paths or session data.
/// Color strings are CSS hex values, decimal ANSI palette indices, terminal
/// color names, or "default".
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UiRenderTheme {
    pub name: String,
    pub colors: std::collections::BTreeMap<String, String>,
    pub dimmed: Vec<String>,
}

/// Read-only layout information for a mounted header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeaderRenderContext {
    pub width: u16,
    pub theme: UiRenderTheme,
}

/// A mounted header. Returning `None` uses the built-in header. Empty rows hide it.
/// The host cancels pending renders and releases this instance when it is unmounted.
#[async_trait::async_trait]
pub trait HeaderRenderer: Send + Sync {
    async fn render(
        &self,
        context: &HeaderRenderContext,
    ) -> ExtensionResult<Option<RenderedExtensionRows>>;

    /// Render until completion or cancellation. Implementations that start
    /// background work must finish its cleanup before returning.
    async fn render_with_cancellation(
        &self,
        context: &HeaderRenderContext,
        cancellation: &CancellationToken,
    ) -> ExtensionResult<Option<RenderedExtensionRows>> {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => Ok(None),
            rows = self.render(context) => rows,
        }
    }
}

/// Read-only layout information for a mounted widget.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WidgetRenderContext {
    pub width: u16,
    pub theme: UiRenderTheme,
}

/// A mounted widget. Returning `None` or empty rows hides it.
/// The host cancels pending renders and releases this instance when it is unmounted.
#[async_trait::async_trait]
pub trait WidgetRenderer: Send + Sync {
    async fn render(
        &self,
        context: &WidgetRenderContext,
    ) -> ExtensionResult<Option<RenderedExtensionRows>>;

    /// Render until completion or cancellation. Implementations that start
    /// background work must finish its cleanup before returning.
    async fn render_with_cancellation(
        &self,
        context: &WidgetRenderContext,
        cancellation: &CancellationToken,
    ) -> ExtensionResult<Option<RenderedExtensionRows>> {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => Ok(None),
            rows = self.render(context) => rows,
        }
    }
}

/// Constructs a widget after the previous renderer for its key has been released.
pub type WidgetRendererFactory<'a> =
    dyn Fn() -> Option<std::sync::Arc<dyn WidgetRenderer>> + Sync + 'a;

/// Presentation data drawn from the current workspace and model snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FooterRenderData {
    /// The local branch, "detached" for detached HEAD, or None outside a repository.
    pub git_branch: Option<String>,
    pub extension_statuses: std::collections::BTreeMap<String, String>,
    /// Number of distinct providers with available models in the current scope.
    pub available_provider_count: usize,
}

/// Read-only layout and presentation information for a mounted footer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FooterRenderContext {
    pub width: u16,
    pub theme: UiRenderTheme,
    #[serde(flatten)]
    pub data: FooterRenderData,
}

/// A mounted footer. Returning `None` restores the default rows. Empty rows hide it.
/// The host rerenders it when the footer data changes and releases it on unmount.
#[async_trait::async_trait]
pub trait FooterRenderer: Send + Sync {
    async fn render(
        &self,
        context: &FooterRenderContext,
    ) -> ExtensionResult<Option<RenderedExtensionRows>>;

    /// Render until completion or cancellation. Implementations that start
    /// background work must finish its cleanup before returning.
    async fn render_with_cancellation(
        &self,
        context: &FooterRenderContext,
        cancellation: &CancellationToken,
    ) -> ExtensionResult<Option<RenderedExtensionRows>> {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => Ok(None),
            rows = self.render(context) => rows,
        }
    }
}

/// Layout options for an extension's custom transcript message.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomMessageRenderOptions {
    pub expanded: bool,
    pub output_pad: usize,
    pub expand_key: Option<String>,
}

/// Presentation context for a custom message rendered by an in-process extension.
#[derive(Clone, Copy, Debug)]
pub struct CustomMessageRenderContext<'a> {
    pub options: &'a CustomMessageRenderOptions,
    /// Timestamp from the displayed journal record, when available.
    pub timestamp: Option<&'a str>,
}

/// The extension supplies semantic theme roles. The host applies its palette
/// and wraps the rows to fit.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RenderedCustomMessage {
    pub lines: Vec<Vec<UiComponentSpan>>,
    #[serde(default)]
    pub padding: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background: Option<String>,
}

/// Styled rows returned by a custom-entry renderer.
pub type RenderedExtensionContent = RenderedCustomMessage;

/// Styled rows shared by the native extension renderers.
pub type RenderedExtensionRows = RenderedCustomMessage;

impl RenderedCustomMessage {
    /// Whether these rows fit the terminal header's limits.
    pub fn within_header_limits(&self) -> bool {
        self.within_chrome_limits()
    }

    /// Whether these rows fit the terminal header and footer limits.
    pub fn within_chrome_limits(&self) -> bool {
        self.lines.len() <= 16 && self.within_limits()
    }

    pub(crate) fn within_limits(&self) -> bool {
        component_lines_within_limits(&self.lines)
            && self
                .background
                .as_ref()
                .is_none_or(|role| role.len() <= 128)
            && self
                .lines
                .iter()
                .flatten()
                .all(|span| span.color.as_ref().is_none_or(|color| color.len() <= 128))
    }
}

fn component_lines_within_limits(lines: &[Vec<UiComponentSpan>]) -> bool {
    lines.len() <= 256
        && lines.iter().map(Vec::len).sum::<usize>() <= 1024
        && lines
            .iter()
            .flatten()
            .map(|span| span.text.len())
            .sum::<usize>()
            <= 64 * 1024
}

/// Resolved custom-message renderers in extension load order. Hosts can use the
/// snapshot while a session runs, independently of its journal and model context.
#[derive(Clone, Default)]
pub struct CustomMessageRenderers {
    pub(crate) renderers: std::collections::BTreeMap<String, std::sync::Arc<dyn crate::Extension>>,
}

impl CustomMessageRenderers {
    pub fn types(&self) -> impl Iterator<Item = &str> {
        self.renderers.keys().map(String::as_str)
    }

    pub fn contains(&self, custom_type: &str) -> bool {
        self.renderers.contains_key(custom_type)
    }

    /// Render a visible message when its journal timestamp is unavailable.
    pub async fn render(
        &self,
        message: &crate::CustomMessage,
        options: &CustomMessageRenderOptions,
        timeout: std::time::Duration,
    ) -> Option<RenderedCustomMessage> {
        self.render_with_context(
            message,
            &CustomMessageRenderContext {
                options,
                timestamp: None,
            },
            timeout,
        )
        .await
    }

    /// Invoke the first registered renderer for a visible message. An absent,
    /// failed, oversized or timed-out response leaves fallback rendering to
    /// the host.
    pub async fn render_with_context(
        &self,
        message: &crate::CustomMessage,
        context: &CustomMessageRenderContext<'_>,
        timeout: std::time::Duration,
    ) -> Option<RenderedCustomMessage> {
        use futures_util::FutureExt;

        if !message.display {
            return None;
        }
        let renderer = self.renderers.get(&message.custom_type)?;
        let callback = std::panic::AssertUnwindSafe(async {
            renderer
                .render_custom_message_with_context(message, context)
                .await
        })
        .catch_unwind();
        crate::runtime::time::timeout(timeout, callback)
            .await
            .ok()?
            .ok()?
            .ok()?
            .filter(RenderedCustomMessage::within_limits)
    }
}

/// Presentation state for a branch-local entry.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomEntryRenderOptions {
    pub expanded: bool,
    pub expand_key: Option<String>,
}

/// First-registered renderers of branch-local entries. They are independent
/// of the active session and request context.
#[derive(Clone, Default)]
pub struct CustomEntryRenderers {
    pub(crate) renderers: std::collections::BTreeMap<String, std::sync::Arc<dyn crate::Extension>>,
}

impl CustomEntryRenderers {
    pub fn types(&self) -> impl Iterator<Item = &str> {
        self.renderers.keys().map(String::as_str)
    }

    pub fn contains(&self, custom_type: &str) -> bool {
        self.renderers.contains_key(custom_type)
    }

    /// Produce presentation rows for an entry. No registered renderer or an
    /// intentionally hidden entry returns `None`. Failures are returned so
    /// the host can decide whether to display a local error row.
    pub async fn render(
        &self,
        entry: &crate::CustomEntryRecord,
        options: &CustomEntryRenderOptions,
        timeout: std::time::Duration,
    ) -> ExtensionResult<Option<RenderedExtensionContent>> {
        use futures_util::FutureExt;
        let Some(renderer) = self.renderers.get(&entry.entry.custom_type) else {
            return Ok(None);
        };
        let callback = std::panic::AssertUnwindSafe(async {
            renderer.render_custom_entry(entry, options).await
        })
        .catch_unwind();
        let rendering = crate::runtime::time::timeout(timeout, callback)
            .await
            .map_err(|_| "custom entry renderer timed out")?
            .map_err(|_| "custom entry renderer panicked")??;
        if rendering
            .as_ref()
            .is_some_and(|content| !content.within_limits())
        {
            return Err("custom entry exceeds rendering limits".into());
        }
        Ok(rendering)
    }
}

/// The normal message content being rendered.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MarkdownMessageType {
    User,
    Assistant,
    AssistantThinking,
}

/// Layout and message identity available to a display-only Markdown hook.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarkdownTransformContext {
    pub message_type: MarkdownMessageType,
    pub is_streaming: bool,
    pub available_width: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
}

/// Layout and journal identity of a custom message's fallback Markdown.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomMarkdownTransformContext {
    pub available_width: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
}

#[derive(Clone, Copy)]
enum MarkdownTransformInput<'a> {
    Normal(&'a MarkdownTransformContext),
    Custom(&'a CustomMarkdownTransformContext),
}

/// Markdown transformers in extension load order.
#[derive(Clone, Default)]
pub struct MarkdownTransformers {
    pub(crate) extensions: Vec<std::sync::Arc<dyn crate::Extension>>,
    pub(crate) custom_extensions: Vec<std::sync::Arc<dyn crate::Extension>>,
}

impl MarkdownTransformers {
    pub const MAX_MARKDOWN_BYTES: usize = 256 * 1024;

    /// Whether the normal transcript Markdown chain is empty.
    pub fn is_empty(&self) -> bool {
        self.extensions.is_empty()
    }

    /// Whether any extension opted in to fallback custom-message Markdown.
    pub fn has_custom(&self) -> bool {
        !self.custom_extensions.is_empty()
    }

    /// Transform Markdown for display. A failed or oversized result leaves the
    /// preceding Markdown available to the next transformer. A missing result
    /// means the host can render the original Markdown.
    pub async fn transform(
        &self,
        markdown: &str,
        context: &MarkdownTransformContext,
        timeout: std::time::Duration,
    ) -> Option<String> {
        self.transform_for(markdown, MarkdownTransformInput::Normal(context), timeout)
            .await
    }

    /// Transform fallback custom-message Markdown for display using the same limits.
    pub async fn transform_custom(
        &self,
        markdown: &str,
        context: &CustomMarkdownTransformContext,
        timeout: std::time::Duration,
    ) -> Option<String> {
        self.transform_for(markdown, MarkdownTransformInput::Custom(context), timeout)
            .await
    }

    async fn transform_for(
        &self,
        markdown: &str,
        input: MarkdownTransformInput<'_>,
        timeout: std::time::Duration,
    ) -> Option<String> {
        use futures_util::FutureExt;

        if markdown.len() > Self::MAX_MARKDOWN_BYTES {
            return None;
        }
        let extensions = match input {
            MarkdownTransformInput::Normal(_) => &self.extensions,
            MarkdownTransformInput::Custom(_) => &self.custom_extensions,
        };
        let mut transformed: Option<String> = None;
        for extension in extensions {
            let current = transformed.as_deref().unwrap_or(markdown);
            let callback = std::panic::AssertUnwindSafe(async {
                match input {
                    MarkdownTransformInput::Normal(context) => {
                        extension.transform_markdown(current, context).await
                    }
                    MarkdownTransformInput::Custom(context) => {
                        extension.transform_custom_markdown(current, context).await
                    }
                }
            })
            .catch_unwind();
            if let Ok(Ok(Ok(Some(next)))) = crate::runtime::time::timeout(timeout, callback).await
                && next.len() <= Self::MAX_MARKDOWN_BYTES
            {
                transformed = Some(next);
            }
        }
        transformed.filter(|text| text != markdown)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UiComponentAction {
    pub key: String,
    pub value: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

/// A theme available from the current frontend. Embedded themes have no file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UiThemeInfo {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<std::path::PathBuf>,
}

/// A color as used by the native terminal renderer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UiThemeColor {
    Rgb { r: u8, g: u8, b: u8 },
    Indexed { index: u8 },
    Reset,
}

/// A resolved palette for a named terminal theme.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UiThemePalette {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<std::path::PathBuf>,
    pub colors: std::collections::BTreeMap<String, UiThemeColor>,
    pub dim: std::collections::BTreeSet<String>,
}

/// A named frontend theme or a session-local resolved palette.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum UiThemeSelection {
    Name(String),
    Palette(UiThemePalette),
}

/// The frontend's result after applying a theme selection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UiThemeChange {
    pub success: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Configure the indicator shown while the interactive agent is working.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkingIndicatorOptions {
    /// A single frame is static. Empty frames hide the indicator glyph.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frames: Option<Vec<String>>,
    /// Omit or set to zero to use the default interval.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_ms: Option<u64>,
}

/// Declarative customization of the native draft editor.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UiEditorComponent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placeholder: Option<String>,
    #[serde(default)]
    pub keybindings: Vec<UiEditorKeybinding>,
}

impl UiEditorComponent {
    fn valid(&self) -> bool {
        self.placeholder
            .as_ref()
            .is_none_or(|text| text.len() <= 256 && !text.chars().any(char::is_control))
            && self.keybindings.len() <= 32
            && self.keybindings.iter().all(|binding| {
                !binding.key.trim().is_empty()
                    && binding.key.len() <= 64
                    && !binding.key.chars().any(char::is_control)
            })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UiEditorKeybinding {
    pub key: String,
    pub action: UiEditorAction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum UiEditorAction {
    CursorLeft,
    CursorRight,
    CursorWordLeft,
    CursorWordRight,
    CursorLineStart,
    CursorLineEnd,
    DeleteCharBackward,
    DeleteCharForward,
    DeleteWordBackward,
    DeleteWordForward,
    Undo,
}

/// A native editor completion. The label defaults to the inserted value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UiAutocompleteItem {
    pub value: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl UiAutocompleteItem {
    pub(crate) fn valid(&self) -> bool {
        fn single_line(text: &str, limit: usize) -> bool {
            !text.is_empty() && text.len() <= limit && !text.chars().any(char::is_control)
        }
        single_line(&self.value, 4096)
            && self
                .label
                .as_ref()
                .is_none_or(|text| single_line(text, 512))
            && self
                .description
                .as_ref()
                .is_none_or(|text| single_line(text, 2048))
    }
}

/// A replaceable catalog for a single trigger character in the main editor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UiAutocompleteProvider {
    pub trigger: char,
    pub items: Vec<UiAutocompleteItem>,
}

impl UiAutocompleteProvider {
    fn valid(&self) -> bool {
        !self.trigger.is_control()
            && !self.trigger.is_whitespace()
            && self.items.len() <= 256
            && self.items.iter().all(UiAutocompleteItem::valid)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    tag = "method",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum UiRequest {
    Select {
        title: String,
        options: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout: Option<u64>,
    },
    Confirm {
        title: String,
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout: Option<u64>,
    },
    Input {
        title: String,
        #[serde(default)]
        placeholder: Option<String>,
        #[serde(default)]
        initial_value: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout: Option<u64>,
    },
    Editor {
        title: String,
        #[serde(default, rename = "prefill", alias = "initialValue")]
        initial_value: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout: Option<u64>,
    },
    /// A modal native component. Return the selected action value, or cancel.
    Custom {
        title: String,
        lines: Vec<Vec<UiComponentSpan>>,
        actions: Vec<UiComponentAction>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout: Option<u64>,
    },
    Notify {
        message: String,
        #[serde(default, rename = "notifyType", alias = "level")]
        level: Option<String>,
    },
    SetStatus {
        #[serde(rename = "statusKey", alias = "key")]
        key: String,
        #[serde(default, rename = "statusText", alias = "text")]
        text: Option<String>,
    },
    SetWidget {
        #[serde(rename = "widgetKey", alias = "key")]
        key: String,
        #[serde(default, rename = "widgetLines", alias = "lines")]
        lines: Option<Vec<String>>,
        #[serde(default, rename = "widgetPlacement")]
        placement: WidgetPlacement,
    },
    /// Mount a renderer for this key, or clear the widget when disabled.
    SetWidgetRenderer {
        #[serde(rename = "widgetKey", alias = "key")]
        key: String,
        enabled: bool,
        #[serde(default, rename = "widgetPlacement")]
        placement: WidgetPlacement,
    },
    /// Request a fresh render of the calling extension's mounted widget.
    InvalidateWidgetRenderer {
        #[serde(rename = "widgetKey", alias = "key")]
        key: String,
    },
    /// Replace the session header with styled rows. Clear it with `None`.
    SetHeader {
        #[serde(default)]
        lines: Option<Vec<Vec<UiComponentSpan>>>,
    },
    /// Mount a new instance of the calling extension's header renderer.
    /// Disable it to restore the built-in header.
    SetHeaderRenderer {
        enabled: bool,
    },
    /// Request another render after the mounted header's data changes.
    InvalidateHeaderRenderer,
    /// Replace the session footer with styled rows. Clear it with `None`.
    SetFooter {
        #[serde(default)]
        lines: Option<Vec<Vec<UiComponentSpan>>>,
    },
    /// Mount a new instance of the calling extension's footer renderer.
    /// Disable it to restore the built-in footer.
    SetFooterRenderer {
        enabled: bool,
    },
    /// Request another render after the mounted footer's own data changes.
    InvalidateFooterRenderer,
    /// Override the working message. Clear it with `None`.
    SetWorkingMessage {
        #[serde(default)]
        message: Option<String>,
    },
    SetWorkingVisible {
        visible: bool,
    },
    /// Override the working animation. Restore the default with `None`.
    SetWorkingIndicator {
        #[serde(default)]
        options: Option<WorkingIndicatorOptions>,
    },
    /// Change the collapsed thinking label. A blank label hides the block.
    /// Omit the label to restore the default.
    SetHiddenThinkingLabel {
        #[serde(default)]
        label: Option<String>,
    },
    SetTitle {
        title: String,
    },
    /// Paste text at the main editor cursor using the frontend's paste behavior.
    PasteToEditor {
        text: String,
    },
    #[serde(rename = "set_editor_text", alias = "setEditorText")]
    SetEditorText {
        text: String,
    },
    GetEditorText,
    /// Start a new session once the running command ends, with `draft` left in
    /// its editor. Only the terminal answers this; other hosts cancel it.
    NewSession {
        draft: String,
    },
    /// Customize the native draft editor. Omit the component to restore defaults.
    SetEditorComponent {
        #[serde(default)]
        component: Option<UiEditorComponent>,
    },
    /// Read the current native editor component descriptor.
    GetEditorComponent,
    /// List the frontend's built-in and loaded file themes.
    GetAllThemes,
    /// Look up an exact theme name without selecting the theme.
    GetTheme {
        name: String,
    },
    /// Read the palette used to render the terminal right now.
    GetActiveTheme,
    /// Select a theme. Named selections can persist, while palettes only affect the session.
    SetTheme {
        theme: UiThemeSelection,
    },
    /// Append or update a native completion catalog. Clear it with `None`.
    SetAutocompleteProvider {
        key: String,
        #[serde(default)]
        provider: Option<UiAutocompleteProvider>,
    },
    /// Mount a dynamic provider or release the provider with this key.
    SetAutocompleteCallback {
        key: String,
        #[serde(default)]
        extension: Option<String>,
        #[serde(default)]
        triggers: Vec<char>,
    },
    /// Read the terminal's current tool output expansion state.
    GetToolsExpanded,
    /// Change tool output expansion for the current terminal session.
    SetToolsExpanded {
        expanded: bool,
    },
}
impl UiRequest {
    pub fn timeout(&self) -> Option<u64> {
        match self {
            Self::Select { timeout, .. }
            | Self::Confirm { timeout, .. }
            | Self::Input { timeout, .. }
            | Self::Editor { timeout, .. }
            | Self::Custom { timeout, .. } => *timeout,
            _ => None,
        }
    }
    pub fn validate(&self) -> ExtensionResult<()> {
        if serde_json::to_vec(self)
            .map_err(|error| error.to_string())?
            .len()
            > 1024 * 1024
        {
            return Err("extension UI request exceeds 1 MiB".into());
        }
        if let Self::SetTheme { theme } = self {
            let name = match theme {
                UiThemeSelection::Name(name) => name,
                UiThemeSelection::Palette(palette) => &palette.name,
            };
            if name.trim().is_empty() || name.len() > 256 || name.chars().any(char::is_control) {
                return Err("extension theme name must contain 1–256 non-control bytes".into());
            }
        }
        if let Self::Select { options, .. } = self
            && (options.is_empty() || options.len() > 128)
        {
            return Err("extension UI selection needs 1–128 options".into());
        }
        if let Self::SetStatus { key, .. }
        | Self::SetWidget { key, .. }
        | Self::SetWidgetRenderer { key, .. }
        | Self::InvalidateWidgetRenderer { key } = self
            && (key.is_empty() || key.len() > 256)
        {
            return Err("extension UI key must contain 1–256 bytes".into());
        }
        if let Self::SetWidget {
            lines: Some(lines), ..
        } = self
            && lines.len() > 128
        {
            return Err("extension widgets support at most 128 lines".into());
        }
        if let Self::SetHeader { lines: Some(lines) } | Self::SetFooter { lines: Some(lines) } =
            self
            && (lines.len() > 16
                || !component_lines_within_limits(lines)
                || lines
                    .iter()
                    .flatten()
                    .any(|span| span.color.as_ref().is_some_and(|color| color.len() > 128)))
        {
            return Err("extension header or footer exceeds its rendering limits".into());
        }
        if let Self::SetWorkingMessage {
            message: Some(message),
        } = self
            && (message.len() > 4096 || message.chars().any(char::is_control))
        {
            return Err(
                "extension working message must be a single line of at most 4096 bytes".into(),
            );
        }
        if let Self::SetWorkingIndicator {
            options: Some(options),
        } = self
            && let Some(frames) = &options.frames
            && (frames.len() > 64
                || frames
                    .iter()
                    .any(|frame| frame.len() > 256 || frame.chars().any(char::is_control)))
        {
            return Err("extension working indicator supports 64 single-line frames of at most 256 bytes each".into());
        }
        if let Self::SetHiddenThinkingLabel { label: Some(label) } = self
            && (label.len() > 4096
                || label
                    .chars()
                    .any(|ch| ch.is_control() && ch != '\n' && ch != '\t'))
        {
            return Err("extension hidden thinking label exceeds its rendering limits".into());
        }
        if let Self::SetEditorComponent {
            component: Some(component),
        } = self
            && !component.valid()
        {
            return Err(
                "extension editor component exceeds its rendering or keybinding limits".into(),
            );
        }
        if let Self::SetAutocompleteCallback {
            key,
            extension,
            triggers,
        } = self
            && !(crate::AutocompleteCallback {
                key: key.clone(),
                extension: extension.as_deref().unwrap_or("-").into(),
                triggers: triggers.clone(),
            })
            .valid()
        {
            return Err("invalid native autocomplete callback".into());
        }
        if let Self::SetAutocompleteProvider { key, provider } = self
            && (key.trim().is_empty()
                || key.len() > 128
                || key.chars().any(char::is_control)
                || provider.as_ref().is_some_and(|provider| !provider.valid()))
        {
            return Err("invalid native autocomplete provider".into());
        }
        if let Self::Custom { lines, actions, .. } = self {
            if !component_lines_within_limits(lines) {
                return Err("extension component exceeds its rendering limits".into());
            }
            let mut keys = std::collections::BTreeSet::new();
            if actions.is_empty()
                || actions.len() > 64
                || actions.iter().any(|action| {
                    action.key.trim().is_empty()
                        || action.key.len() > 64
                        || action.key.chars().any(char::is_control)
                        || action.value.is_empty()
                        || action.value.len() > 1024
                        || !keys.insert(action.key.to_lowercase())
                })
            {
                return Err("extension component needs 1–64 actions with unique keys".into());
            }
        }
        Ok(())
    }
    pub fn accepts_response(&self, response: &UiResponse) -> bool {
        match (self, response) {
            (_, UiResponse::Cancelled) => true,
            (Self::Select { options, .. }, UiResponse::Text(value)) => options.contains(value),
            (
                Self::Confirm { .. }
                | Self::NewSession { .. }
                | Self::GetToolsExpanded
                | Self::SetAutocompleteProvider { .. }
                | Self::SetAutocompleteCallback { .. },
                UiResponse::Confirmed(_),
            ) => true,
            (Self::GetAllThemes, UiResponse::Themes(themes)) => {
                serde_json::to_vec(themes).is_ok_and(|value| value.len() <= 1024 * 1024)
            }
            (Self::GetEditorComponent, UiResponse::EditorComponent(component)) => component.valid(),
            (Self::GetTheme { name }, UiResponse::Theme(theme)) => {
                theme.name == *name
                    && serde_json::to_vec(theme).is_ok_and(|value| value.len() <= 1024 * 1024)
            }
            (Self::GetActiveTheme, UiResponse::Theme(theme)) => {
                serde_json::to_vec(theme).is_ok_and(|value| value.len() <= 1024 * 1024)
            }
            (Self::SetTheme { .. }, UiResponse::ThemeChanged(result)) => {
                if result.success {
                    result.error.is_none()
                } else {
                    result
                        .error
                        .as_ref()
                        .is_some_and(|error| error.len() <= 4096)
                }
            }
            (Self::Custom { actions, .. }, UiResponse::Text(value)) => {
                actions.iter().any(|action| &action.value == value)
            }
            (
                Self::Input { .. } | Self::Editor { .. } | Self::GetEditorText,
                UiResponse::Text(value),
            ) => value.len() <= 1024 * 1024,
            _ => false,
        }
    }
    pub fn needs_response(&self) -> bool {
        matches!(
            self,
            Self::Select { .. }
                | Self::Confirm { .. }
                | Self::Input { .. }
                | Self::Editor { .. }
                | Self::Custom { .. }
                | Self::GetEditorText
                | Self::NewSession { .. }
                | Self::GetEditorComponent
                | Self::GetAllThemes
                | Self::GetTheme { .. }
                | Self::GetActiveTheme
                | Self::SetTheme { .. }
                | Self::GetToolsExpanded
                | Self::SetAutocompleteProvider { .. }
                | Self::SetAutocompleteCallback { .. }
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum UiResponse {
    Text(String),
    Confirmed(bool),
    Themes(Vec<UiThemeInfo>),
    Theme(UiThemePalette),
    ThemeChanged(UiThemeChange),
    EditorComponent(UiEditorComponent),
    Cancelled,
}

#[async_trait::async_trait]
pub trait ExtensionUi: Send + Sync {
    /// Mount or clear the widget on behalf of a scoped extension callback.
    async fn set_widget_renderer(
        &self,
        _owner: &str,
        _key: &str,
        _placement: WidgetPlacement,
        _factory: Option<&WidgetRendererFactory<'_>>,
        _cancellation: &CancellationToken,
    ) -> ExtensionResult<()> {
        Err("dynamic widgets are unavailable in this UI".into())
    }

    /// Invalidate this widget if it belongs to the calling extension.
    fn invalidate_widget_renderer(
        &self,
        _owner: &str,
        _key: &str,
        _cancellation: &CancellationToken,
    ) -> ExtensionResult<()> {
        Err("dynamic widgets are unavailable in this UI".into())
    }

    /// Mount (or clear) a renderer on behalf of an scoped extension callback.
    fn set_header_renderer(
        &self,
        _owner: &str,
        _renderer: Option<std::sync::Arc<dyn HeaderRenderer>>,
        _cancellation: &CancellationToken,
    ) -> ExtensionResult<()> {
        Err("dynamic headers are unavailable in this UI".into())
    }

    /// Invalidate the header only if it belongs to this callback's extension.
    fn invalidate_header_renderer(
        &self,
        _owner: &str,
        _cancellation: &CancellationToken,
    ) -> ExtensionResult<()> {
        Err("dynamic headers are unavailable in this UI".into())
    }

    /// Mount or clear a footer on behalf of a scoped extension callback.
    fn set_footer_renderer(
        &self,
        _owner: &str,
        _renderer: Option<std::sync::Arc<dyn FooterRenderer>>,
        _cancellation: &CancellationToken,
    ) -> ExtensionResult<()> {
        Err("dynamic footers are unavailable in this UI".into())
    }

    /// Invalidate a footer if it belongs to this callback's extension.
    fn invalidate_footer_renderer(
        &self,
        _owner: &str,
        _cancellation: &CancellationToken,
    ) -> ExtensionResult<()> {
        Err("dynamic footers are unavailable in this UI".into())
    }

    async fn request(
        &self,
        request: UiRequest,
        cancellation: CancellationToken,
    ) -> ExtensionResult<UiResponse>;
}

tokio::task_local! {
    static UI_REQUESTER_CANCELLATION: CancellationToken;
}

/// Bind the transport lifetime while forwarding a UI request from an executable extension.
#[doc(hidden)]
pub async fn with_ui_requester_cancellation<F: std::future::Future>(
    cancellation: CancellationToken,
    request: F,
) -> F::Output {
    UI_REQUESTER_CANCELLATION.scope(cancellation, request).await
}

/// Capture the transport lifetime for any deferred UI mutation.
#[doc(hidden)]
pub fn ui_requester_cancellation() -> Option<CancellationToken> {
    UI_REQUESTER_CANCELLATION.try_with(Clone::clone).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_autocomplete_validates_catalogs_from_the_wire() {
        let wire = serde_json::json!({
            "method": "setAutocompleteProvider",
            "key": "example:issues",
            "provider": {
                "trigger": "#",
                "items": [{"value": "#123", "label": "Issue 123"}],
            },
        });
        let request: UiRequest = serde_json::from_value(wire.clone()).unwrap();
        request.validate().unwrap();
        assert!(request.needs_response());
        assert!(request.accepts_response(&UiResponse::Confirmed(false)));

        let mut invalid = wire;
        invalid["provider"]["items"][0]["value"] = serde_json::json!("#1\n#2");
        let request: UiRequest = serde_json::from_value(invalid).unwrap();
        assert!(request.validate().is_err());

        let release: UiRequest = serde_json::from_value(serde_json::json!({
            "method": "setAutocompleteProvider",
            "key": "example:issues",
        }))
        .unwrap();
        assert!(matches!(
            release,
            UiRequest::SetAutocompleteProvider { provider: None, .. }
        ));
    }

    #[test]
    fn editor_component_uses_bounded_native_descriptors() {
        let descriptor = serde_json::json!({
            "placeholder":"Draft", "keybindings":[{"key":"f6","action":"undo"}]
        });
        let wire = serde_json::json!({"method":"setEditorComponent","component":descriptor});
        let request: UiRequest = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap(), wire);
        assert!(request.validate().is_ok());
        assert!(!request.needs_response());
        let response: UiResponse = serde_json::from_value(descriptor.clone()).unwrap();
        assert_eq!(serde_json::to_value(&response).unwrap(), descriptor);
        assert!(UiRequest::GetEditorComponent.accepts_response(&response));
        assert!(!UiRequest::GetEditorText.accepts_response(&response));
        let invalid: UiRequest = serde_json::from_value(serde_json::json!({
            "method":"setEditorComponent","component":{"placeholder":"line\nbreak"}
        }))
        .unwrap();
        assert!(invalid.validate().is_err());
    }
    #[test]
    fn theme_list_uses_typed_responses_without_requiring_file_paths() {
        let wire = serde_json::json!({"method":"getAllThemes"});
        let request: UiRequest = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap(), wire);
        assert!(request.needs_response());

        let wire =
            serde_json::json!([{"name":"system"},{"name":"custom","path":"themes/custom.json"}]);
        let response: UiResponse = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&response).unwrap(), wire);
        assert!(request.accepts_response(&response));
        assert!(!request.accepts_response(&UiResponse::Confirmed(true)));
        assert!(!UiRequest::GetEditorText.accepts_response(&response));
    }

    #[test]
    fn named_theme_lookup_uses_a_palette_or_null() {
        let wire = serde_json::json!({"method":"getTheme","name":"fixture"});
        let request: UiRequest = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap(), wire);
        assert!(request.needs_response());

        let wire = serde_json::json!({
            "name":"fixture",
            "path":"themes/fixture.json",
            "colors":{
                "accent":{"kind":"rgb","r":18,"g":52,"b":86},
                "text":{"kind":"reset"},
                "border":{"kind":"indexed","index":6}
            },
            "dim":["border"]
        });
        let response: UiResponse = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&response).unwrap(), wire);
        assert!(request.accepts_response(&response));
        assert!(request.accepts_response(&UiResponse::Cancelled));
        assert_eq!(
            serde_json::to_value(UiResponse::Cancelled).unwrap(),
            serde_json::Value::Null
        );
        assert!(!UiRequest::GetAllThemes.accepts_response(&response));
        assert!(
            !UiRequest::GetTheme {
                name: "other".into()
            }
            .accepts_response(&response)
        );
        assert!(!request.accepts_response(&UiResponse::Themes(vec![])));
    }

    #[test]
    fn paste_to_editor_uses_the_pi_request_without_opening_a_dialog() {
        let value = serde_json::json!({"method":"pasteToEditor","text":"a\r\nb"});
        let request: UiRequest = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap(), value);
        assert!(request.validate().is_ok());
        assert!(!request.needs_response());
    }

    #[test]
    fn hidden_thinking_label_accepts_blank_and_reset_without_a_response() {
        for label in [
            serde_json::json!({}),
            serde_json::json!({"label":null}),
            serde_json::json!({"label":""}),
            serde_json::json!({"label":"Still thinking\nPlease wait"}),
        ] {
            let mut value = label;
            value["method"] = serde_json::json!("setHiddenThinkingLabel");
            let request: UiRequest = serde_json::from_value(value).unwrap();
            assert!(request.validate().is_ok());
            assert!(!request.needs_response());
        }

        for label in ["a".repeat(4097), "\x1b[31m".into()] {
            let request = UiRequest::SetHiddenThinkingLabel { label: Some(label) };
            assert!(request.validate().is_err());
        }
    }

    #[test]
    fn working_indicator_uses_pi_fields_and_validates_single_line_frames() {
        let value = serde_json::json!({
            "method": "setWorkingIndicator",
            "options": {"frames": ["a", "b"], "intervalMs": 250}
        });
        let request: UiRequest = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap(), value);
        assert!(request.validate().is_ok());
        assert!(!request.needs_response());

        for value in [
            serde_json::json!({"method": "setWorkingIndicator", "options": {"frames": []}}),
            serde_json::json!({"method": "setWorkingIndicator"}),
            serde_json::json!({"method": "setWorkingMessage"}),
            serde_json::json!({"method": "setWorkingVisible", "visible": false}),
        ] {
            let request: UiRequest = serde_json::from_value(value).unwrap();
            assert!(request.validate().is_ok());
            assert!(!request.needs_response());
        }

        for frames in [vec!["x"; 65], vec!["\x1b[31mA"], vec!["a\nb"]] {
            let request = UiRequest::SetWorkingIndicator {
                options: Some(WorkingIndicatorOptions {
                    frames: Some(frames.into_iter().map(str::to_owned).collect()),
                    interval_ms: None,
                }),
            };
            assert!(request.validate().is_err());
        }
    }

    #[test]
    fn header_footer_updates_are_bounded_and_do_not_open_prompts() {
        let rows = vec![vec![UiComponentSpan {
            text: "header".into(),
            ..Default::default()
        }]];
        let request = UiRequest::SetHeader {
            lines: Some(rows.clone()),
        };
        assert!(request.validate().is_ok());
        assert!(!request.needs_response());
        assert!(request.timeout().is_none());
        let json = serde_json::to_value(request).unwrap();
        assert_eq!(json["method"], "setHeader");
        assert_eq!(json["lines"][0][0]["text"], "header");
        let clear: UiRequest =
            serde_json::from_value(serde_json::json!({"method": "setFooter"})).unwrap();
        assert!(matches!(clear, UiRequest::SetFooter { lines: None }));
        assert!(
            UiRequest::SetFooter {
                lines: Some(vec![rows[0].clone(); 17])
            }
            .validate()
            .is_err()
        );
    }

    #[tokio::test]
    async fn markdown_transformers_chain_display_results_in_load_order() {
        struct Transformer(&'static str);

        #[async_trait::async_trait]
        impl crate::Extension for Transformer {
            fn id(&self) -> &str {
                self.0
            }

            fn handles_markdown_transform(&self) -> bool {
                self.0 != "custom"
            }

            fn handles_custom_markdown_transform(&self) -> bool {
                matches!(self.0, "failure" | "large" | "custom")
            }

            async fn transform_markdown(
                &self,
                markdown: &str,
                context: &MarkdownTransformContext,
            ) -> ExtensionResult<Option<String>> {
                match self.0 {
                    "prefix" => Ok(Some(format!("prefix {markdown}"))),
                    "failure" => Err("expected error".into()),
                    "large" => Ok(Some("x".repeat(256 * 1024 + 1))),
                    _ => {
                        assert_eq!(context.message_type, MarkdownMessageType::AssistantThinking);
                        assert!(context.is_streaming);
                        assert_eq!(context.message_id, Some(12));
                        assert_eq!(context.timestamp.as_deref(), Some("2026-11-21T07:00:00Z"));
                        Ok(Some(format!("{markdown} [{}]", context.available_width)))
                    }
                }
            }
            async fn transform_custom_markdown(
                &self,
                markdown: &str,
                context: &CustomMarkdownTransformContext,
            ) -> ExtensionResult<Option<String>> {
                match self.0 {
                    "failure" => Err("expected error".into()),
                    "large" => Ok(Some(
                        "x".repeat(MarkdownTransformers::MAX_MARKDOWN_BYTES + 1),
                    )),
                    "custom" => Ok(Some(format!(
                        "custom {markdown} [{}]",
                        context.available_width
                    ))),
                    _ => Ok(Some("unexpected legacy callback".into())),
                }
            }
        }

        let mut registry = crate::Registry::default();
        assert!(registry.markdown_transformers().is_empty());
        assert!(!registry.markdown_transformers().has_custom());
        for name in ["prefix", "failure", "large", "suffix", "custom"] {
            registry
                .register(std::sync::Arc::new(Transformer(name)))
                .unwrap();
        }
        let context = MarkdownTransformContext {
            message_type: MarkdownMessageType::AssistantThinking,
            is_streaming: true,
            available_width: 42,
            message_id: Some(12),
            timestamp: Some("2026-11-21T07:00:00Z".into()),
        };
        let transformers = registry.markdown_transformers();
        let timeout = std::time::Duration::from_secs(1);
        let rendered = transformers.transform("original", &context, timeout).await;
        assert_eq!(rendered.as_deref(), Some("prefix original [42]"));

        let context = CustomMarkdownTransformContext {
            available_width: context.available_width,
            message_id: context.message_id,
            timestamp: context.timestamp,
        };
        assert!(transformers.has_custom());
        let rendered = transformers
            .transform_custom("original", &context, timeout)
            .await;
        assert_eq!(rendered.as_deref(), Some("custom original [42]"));
    }

    #[tokio::test]
    async fn custom_entry_renderers_select_the_first_registration_and_distinguish_failure() {
        struct Renderer(&'static str);
        #[async_trait::async_trait]
        impl crate::Extension for Renderer {
            fn id(&self) -> &str {
                self.0
            }
            fn custom_entry_renderer_types(&self) -> Vec<&str> {
                vec!["card"]
            }
            async fn render_custom_entry(
                &self,
                entry: &crate::CustomEntryRecord,
                options: &CustomEntryRenderOptions,
            ) -> ExtensionResult<Option<RenderedExtensionContent>> {
                if !options.expanded {
                    return Ok(None);
                }
                let label = entry
                    .entry
                    .data
                    .as_ref()
                    .and_then(serde_json::Value::as_str)
                    .ok_or("card is missing its label")?;
                Ok(Some(RenderedExtensionContent {
                    lines: vec![vec![UiComponentSpan {
                        text: format!("{} {} {label}", self.0, entry.id),
                        ..Default::default()
                    }]],
                    ..Default::default()
                }))
            }
        }

        let mut registry = crate::Registry::default();
        registry
            .register(std::sync::Arc::new(Renderer("first")))
            .unwrap();
        registry
            .register(std::sync::Arc::new(Renderer("second")))
            .unwrap();
        let renderers = registry.custom_entry_renderers();
        let mut entry = crate::CustomEntryRecord {
            id: 19,
            entry: crate::CustomEntry {
                custom_type: "card".into(),
                data: Some(serde_json::json!("label")),
            },
        };
        let deadline = std::time::Duration::from_secs(1);
        let mut options = CustomEntryRenderOptions::default();
        assert!(
            renderers
                .render(&entry, &options, deadline)
                .await
                .unwrap()
                .is_none()
        );
        options.expanded = true;
        assert_eq!(
            renderers
                .render(&entry, &options, deadline)
                .await
                .unwrap()
                .unwrap()
                .lines[0][0]
                .text,
            "first 19 label"
        );
        entry.entry.data = None;
        assert_eq!(
            renderers
                .render(&entry, &options, deadline)
                .await
                .unwrap_err(),
            "card is missing its label"
        );
        entry.entry.custom_type = "unknown".into();
        assert!(
            renderers
                .render(&entry, &options, deadline)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn first_custom_message_renderer_wins_and_hidden_messages_do_not_run() {
        struct Renderer(&'static str);
        #[async_trait::async_trait]
        impl crate::Extension for Renderer {
            fn id(&self) -> &str {
                self.0
            }
            fn custom_message_renderer_types(&self) -> Vec<&str> {
                vec!["card"]
            }
            async fn render_custom_message(
                &self,
                message: &crate::CustomMessage,
                options: &CustomMessageRenderOptions,
            ) -> ExtensionResult<Option<RenderedCustomMessage>> {
                assert!(message.display);
                let label = match message.details.as_ref().and_then(serde_json::Value::as_str) {
                    Some("fail") => return Err("renderer failure".into()),
                    Some("oversize") => "x".repeat(64 * 1024 + 1),
                    Some(value) if options.expanded => format!("{} {value}", self.0),
                    _ => self.0.into(),
                };
                Ok(Some(RenderedCustomMessage {
                    lines: vec![vec![UiComponentSpan {
                        text: label,
                        color: Some("accent".into()),
                        ..Default::default()
                    }]],
                    padding: options.output_pad,
                    background: None,
                }))
            }
        }

        let mut registry = crate::Registry::default();
        registry
            .register(std::sync::Arc::new(Renderer("first")))
            .unwrap();
        registry
            .register(std::sync::Arc::new(Renderer("second")))
            .unwrap();
        let renderers = registry.custom_message_renderers();
        assert!(renderers.contains("card"));
        assert!(!renderers.contains("unregistered"));
        let mut message = crate::CustomMessage {
            custom_type: "card".into(),
            content: crate::ContextContent::Text("model context".into()),
            display: true,
            details: Some(serde_json::json!("details")),
        };
        let options = CustomMessageRenderOptions {
            expanded: true,
            output_pad: 2,
            expand_key: Some("Ctrl+O".into()),
        };
        let timeout = std::time::Duration::from_secs(1);
        let rendered = renderers.render(&message, &options, timeout).await.unwrap();
        assert_eq!(rendered.lines[0][0].text, "first details");
        assert_eq!(rendered.lines[0][0].color.as_deref(), Some("accent"));
        assert_eq!(rendered.padding, 2);
        for details in ["fail", "oversize"] {
            message.details = Some(serde_json::json!(details));
            assert!(
                renderers
                    .render(&message, &options, timeout)
                    .await
                    .is_none()
            );
        }
        message.display = false;
        assert!(
            renderers
                .render(&message, &options, timeout)
                .await
                .is_none()
        );
    }

    #[test]
    fn rpc_fields_and_typed_responses_match_dialog_kinds() {
        let widget: UiRequest = serde_json::from_value(serde_json::json!({
            "method":"setWidget","widgetKey":"summary","widgetLines":["line"],"widgetPlacement":"belowEditor"
        })).unwrap();
        assert!(matches!(
            widget,
            UiRequest::SetWidget {
                placement: WidgetPlacement::BelowEditor,
                ..
            }
        ));
        let editor: UiRequest = serde_json::from_value(
            serde_json::json!({"method":"editor","title":"Edit","prefill":"text","timeout":20}),
        )
        .unwrap();
        assert_eq!(editor.timeout(), Some(20));
        assert!(editor.accepts_response(&UiResponse::Text("changed".into())));
        assert!(!editor.accepts_response(&UiResponse::Confirmed(true)));
        assert_eq!(
            serde_json::to_value(UiRequest::SetEditorText {
                text: "draft".into()
            })
            .unwrap()["method"],
            "set_editor_text"
        );
        let invalid = UiRequest::Select {
            title: "Select".into(),
            options: vec![],
            timeout: None,
        };
        assert!(invalid.validate().is_err());
    }
}
