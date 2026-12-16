//! Terminal presentation over the same journaled CLI used by automation.
mod autocomplete;
mod llama;
mod radius_intro;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, VecDeque};
use std::io::{IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::backend::{TranscriptMarkdownContext, TranscriptMarkdownKind};
use crate::config::NoticeKind;
use crate::ui::{
    color::ColorMode,
    editor::Editor,
    images::{self, Cleanup, InlineAttachment, Renderer},
    keys::Keys,
    mermaid::Mermaid,
    mouse_selection::MouseSelection,
    picker::{
        Input, Item, ModelPickerMetadata, MouseInput, Picker, Selection, ThemeSettingsAction,
        TreeFilter,
    },
    render::{
        CustomEntryPresentation, Entry, Line, StreamingMarkdownCache, SummaryKind, ToolPart,
        TranscriptMarkdown, TranscriptOptions,
    },
    theme::{Theme, ThemeWatcher},
    transcript_search::Search,
    viewport::{Viewport, Wheel},
};
use crossterm::cursor::{Hide, MoveDown, MoveTo, MoveToColumn, MoveUp, Show};
use crossterm::event::{
    DisableBracketedPaste, DisableFocusChange, DisableMouseCapture, EnableBracketedPaste,
    EnableFocusChange, EnableMouseCapture, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers,
    MouseButton, MouseEvent, MouseEventKind,
};
use crossterm::style::{Print, ResetColor};
use crossterm::terminal::{
    self, BeginSynchronizedUpdate, Clear, ClearType, EndSynchronizedUpdate, EnterAlternateScreen,
    LeaveAlternateScreen,
};
use crossterm::{execute, queue};
use pi_rs::{Error, Result, Session};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use unicode_segmentation::UnicodeSegmentation;
#[cfg(test)]
use unicode_width::UnicodeWidthStr;

use super::{Cli, Provider, TuiMode, changelog, process::Worker, radius_auth, sessions};
use crate::ui::cell_width::{grapheme_width, text_width};

mod durable;
pub(super) use durable::run as run_durable;

pub(crate) fn plain_notice_text(text: &str) -> String {
    // Keep U+0085 for transcript search. Span rendering strips it from terminal output.
    text.chars()
        .filter(|character| !character.is_control() || matches!(*character, '\n' | '\t' | '\u{85}'))
        .collect()
}

// Shell output is displayed separately from the model-facing context framing.
fn shell_display_output(execution: &pi_rs::BashExecution) -> String {
    // Finish stripping the untrusted output before adding host-generated
    // status, so an unfinished escape cannot consume the status or path.
    let mut output = crate::ui::render::strip_shell_ansi(&execution.output);
    let status = if execution.cancelled {
        Some("(cancelled)".to_owned())
    } else {
        execution
            .exit_code
            .filter(|code| *code != 0)
            .map(|code| format!("(exit {code})"))
    };
    if let Some(status) = status {
        if !output.is_empty() && !output.ends_with('\n') {
            output.push('\n');
        }
        output.push_str(&status);
    }
    output
}

pub(super) fn new_session_path() -> PathBuf {
    session_path(&std::env::current_dir().unwrap_or_default(), None)
}

pub(super) fn session_path(
    workspace: &std::path::Path,
    directory: Option<&std::path::Path>,
) -> PathBuf {
    let workspace = workspace
        .canonicalize()
        .unwrap_or_else(|_| workspace.into());
    let hash = Sha256::digest(workspace.as_os_str().as_encoded_bytes());
    directory
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            crate::config::agent_dir()
                .join("sessions")
                .join(format!("{hash:x}"))
        })
        .join(format!("{}.jsonl", uuid::Uuid::new_v4()))
}

fn session_workspace_matches(session: &Session, workspace: &Path) -> bool {
    session
        .working_directory()
        .and_then(|cwd| pi_rs_workbench::resolve_session_workspace(cwd).ok())
        .and_then(|cwd| cwd.canonicalize().ok())
        .is_some_and(|cwd| cwd == workspace)
}

pub(super) fn latest_session(
    example: &std::path::Path,
    workspace: &std::path::Path,
) -> Result<PathBuf> {
    let workspace = workspace.canonicalize()?;
    let directory = example
        .parent()
        .ok_or_else(|| Error::Config("session directory unavailable".into()))?;
    let latest = std::fs::read_dir(directory)?
        .filter_map(|entry| entry.ok())
        .filter(|entry| {
            entry
                .path()
                .extension()
                .is_some_and(|value| value == "jsonl")
        })
        .filter(|entry| {
            Session::snapshot(entry.path()).is_ok_and(|session| {
                session.host_binding().is_none() && session_workspace_matches(&session, &workspace)
            })
        })
        .filter_map(|entry| {
            entry
                .metadata()
                .ok()?
                .modified()
                .ok()
                .map(|time| (time, entry.path()))
        })
        .max_by_key(|(time, _)| *time);
    latest
        .map(|(_, path)| path)
        .ok_or_else(|| Error::Config("no saved session in this directory".into()))
}

struct Terminal {
    alternate: bool,
    images: Cleanup,
    progress: Option<Instant>,
    #[cfg(any(unix, windows))]
    colors: ColorQueries,
    #[cfg(any(unix, windows))]
    appearance_notifications: bool,
    #[cfg(unix)]
    keyboard: KeyboardProtocol,
    #[cfg(unix)]
    _suspend_signal: Option<SuspendSignal>,
}

#[cfg(unix)]
static SUSPEND_REQUESTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[cfg(unix)]
static TERMINAL_SIGNAL_WRITER: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(-1);

#[cfg(unix)]
extern "C" fn request_terminal_suspend(_: libc::c_int) {
    use std::sync::atomic::Ordering;
    SUSPEND_REQUESTED.store(true, Ordering::Relaxed);
    let fd = TERMINAL_SIGNAL_WRITER.load(Ordering::Relaxed);
    // The signal registry keeps the nonblocking writer alive for the process.
    if fd >= 0 {
        let wake = [b'S'];
        unsafe { libc::write(fd, wake.as_ptr().cast(), wake.len()) };
    }
}

#[cfg(unix)]
struct SuspendSignal(libc::sigaction);

#[cfg(unix)]
impl SuspendSignal {
    fn install() -> std::io::Result<Self> {
        // Restore the previous disposition when relinquishing the terminal.
        // In particular, the editor and Ctrl+Z must still stop the job.
        unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = request_terminal_suspend as *const () as libc::sighandler_t;
            action.sa_flags = libc::SA_RESTART;
            libc::sigemptyset(&mut action.sa_mask);
            let mut previous = std::mem::MaybeUninit::uninit();
            if libc::sigaction(libc::SIGTSTP, &action, previous.as_mut_ptr()) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(Self(previous.assume_init()))
        }
    }
}

#[cfg(unix)]
impl Drop for SuspendSignal {
    fn drop(&mut self) {
        unsafe { libc::sigaction(libc::SIGTSTP, &self.0, std::ptr::null_mut()) };
        SUSPEND_REQUESTED.store(false, std::sync::atomic::Ordering::Relaxed);
    }
}

#[cfg(unix)]
#[derive(PartialEq, Eq)]
enum KeyboardProtocol {
    Probing,
    Kitty,
    Xterm,
    Disabled,
}

#[cfg(any(unix, windows))]
struct ColorQuery {
    started: Instant,
    replied: u32,
    quarantined: bool,
    batch: crate::ui::terminal_color_batch::ColorBatch,
}

#[cfg(any(unix, windows))]
#[derive(Clone, Copy, PartialEq, Eq)]
enum AppearanceProbe {
    WaitingForColors,
    WaitingForMarker,
}

#[cfg(any(unix, windows))]
#[derive(Default)]
struct ColorQueries {
    initial_started: Option<Instant>,
    color_queries: std::collections::VecDeque<ColorQuery>,
    color_requery: bool,
    disabled: bool,
    last_appearance_report: Option<bool>,
    refresh_after_subscription: bool,
    appearance_probe: Option<AppearanceProbe>,
}

impl Terminal {
    fn enter(
        mode: Option<TuiMode>,
        images: Cleanup,
        #[cfg(any(unix, windows))] previous_colors: Option<ColorQueries>,
        #[cfg(any(unix, windows))] auto_appearance: bool,
    ) -> Result<Self> {
        #[cfg(unix)]
        let suspend_signal = SuspendSignal::install()?;
        terminal::enable_raw_mode()?;
        #[cfg(any(unix, windows))]
        let initial_colors = previous_colors.is_none();
        let mut guard = Self {
            alternate: mode != Some(TuiMode::Regular),
            images,
            progress: None,
            #[cfg(any(unix, windows))]
            colors: previous_colors.unwrap_or_default(),
            #[cfg(any(unix, windows))]
            appearance_notifications: false,
            #[cfg(unix)]
            keyboard: KeyboardProtocol::Probing,
            #[cfg(unix)]
            _suspend_signal: Some(suspend_signal),
        };
        if guard.alternate {
            execute!(
                std::io::stdout(),
                EnterAlternateScreen,
                EnableMouseCapture,
                EnableFocusChange
            )?;
        }
        execute!(std::io::stdout(), EnableBracketedPaste, Hide)?;
        #[cfg(unix)]
        execute!(std::io::stdout(), Print("\x1b[>7u\x1b[?u"))?;
        #[cfg(any(unix, windows))]
        {
            if initial_colors {
                crate::ui::theme::reset_terminal_background();
            }
            guard.set_appearance_notifications(auto_appearance, &mut std::io::stdout())?;
            guard.colors.query_terminal_colors(&mut std::io::stdout())?;
        }
        // Reentry disables color queries, so no DA1 will trigger the usual
        // Xterm keyboard fallback. A later Kitty reply can still upgrade it.
        #[cfg(unix)]
        if guard.colors.disabled {
            guard.keyboard_reply(false)?;
        }
        Ok(guard)
    }

    #[cfg(any(unix, windows))]
    fn set_appearance_notifications(
        &mut self,
        enabled: bool,
        output: &mut dyn Write,
    ) -> Result<bool> {
        if self.appearance_notifications == enabled {
            return Ok(false);
        }
        self.appearance_notifications = enabled;
        self.colors.appearance_probe =
            (enabled && !self.colors.disabled).then_some(AppearanceProbe::WaitingForColors);
        let command = if enabled {
            "\x1b[?2031h\x1b[?996n"
        } else {
            "\x1b[?2031l"
        };
        output.write_all(command.as_bytes())?;
        output.flush()?;
        Ok(true)
    }

    fn switch_mode(&mut self, alternate: bool, view: &mut View, args: &Cli) -> Result<()> {
        if self.alternate == alternate {
            return Ok(());
        }
        if alternate {
            view.finish_regular()?;
            execute!(
                std::io::stdout(),
                EnterAlternateScreen,
                EnableMouseCapture,
                EnableFocusChange
            )?;
            view.live_fullscreen_wheel_lines = None;
            view.wheel = Wheel::default();
        } else {
            execute!(
                std::io::stdout(),
                DisableFocusChange,
                DisableMouseCapture,
                LeaveAlternateScreen
            )?;
            let image_layout_changed = view.regular.layout.as_ref().is_some_and(|layout| {
                layout.output.inline_images != view.inline_image_options(args)
            });
            if !image_layout_changed {
                view.regular.layout = None;
            }
            view.regular.max_rows = 0;
            view.regular.committed_rows = 0;
        }
        self.alternate = alternate;
        view.graphics.reset();
        view.mouse.clear();
        view.scrollbar_dragging = false;
        Ok(())
    }
    fn update_progress(&mut self, active: bool) -> Result<()> {
        if active
            && self
                .progress
                .is_none_or(|last| last.elapsed() >= Duration::from_secs(1))
        {
            execute!(std::io::stdout(), Print("\x1b]9;4;3\x07"))?;
            self.progress = Some(Instant::now());
        } else if !active && self.progress.is_some() {
            execute!(std::io::stdout(), Print("\x1b]9;4;0\x07"))?;
            self.progress = None;
        }
        Ok(())
    }
    #[cfg(unix)]
    fn keyboard_reply(&mut self, supported: bool) -> Result<()> {
        if supported && self.keyboard != KeyboardProtocol::Kitty {
            if self.keyboard == KeyboardProtocol::Xterm {
                execute!(std::io::stdout(), Print("\x1b[>4;0m"))?;
            }
            self.keyboard = KeyboardProtocol::Kitty;
        } else if self.keyboard == KeyboardProtocol::Probing {
            execute!(std::io::stdout(), Print("\x1b[>4;2m"))?;
            self.keyboard = KeyboardProtocol::Xterm;
        }
        Ok(())
    }
    #[cfg(unix)]
    fn disable_keyboard_protocol(&mut self) {
        if self.keyboard == KeyboardProtocol::Disabled {
            return;
        }
        if self.keyboard == KeyboardProtocol::Xterm {
            let _ = execute!(std::io::stdout(), Print("\x1b[>4;0m"));
        }
        let _ = execute!(std::io::stdout(), Print("\x1b[<u"));
        self.keyboard = KeyboardProtocol::Disabled;
    }
    #[cfg(unix)]
    fn suspend(guard: &mut Option<Self>, mode: Option<TuiMode>, images: Cleanup) -> Result<()> {
        let auto_appearance = guard
            .as_ref()
            .is_some_and(|terminal| terminal.appearance_notifications);
        let colors = guard.as_mut().map(|terminal| {
            let mut colors = std::mem::take(&mut terminal.colors);
            colors.disable_after_handoff();
            colors
        });
        drop(guard.take());
        // The foreground job owns this process group, including its frontend worker.
        let result = unsafe {
            let mut previous: libc::sigaction = std::mem::zeroed();
            let mut ignored: libc::sigaction = std::mem::zeroed();
            ignored.sa_sigaction = libc::SIG_IGN;
            libc::sigemptyset(&mut ignored.sa_mask);
            if libc::sigaction(libc::SIGINT, &ignored, &mut previous) != 0 {
                Err(std::io::Error::last_os_error())
            } else {
                let status = libc::kill(0, libc::SIGTSTP);
                let result = if status == 0 {
                    Ok(())
                } else {
                    Err(std::io::Error::last_os_error())
                };
                if libc::sigaction(libc::SIGINT, &previous, std::ptr::null_mut()) != 0 {
                    Err(std::io::Error::last_os_error())
                } else {
                    result
                }
            }
        };
        *guard = Some(Self::enter(mode, images, colors, auto_appearance)?);
        result.map_err(Error::Io)
    }
}
#[cfg(any(unix, windows))]
impl ColorQueries {
    fn query_terminal_colors(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.disabled {
            return Ok(());
        }
        // Only DA1 separates consecutive queries. All color replies alone do not
        // establish whether a late marker belongs to this request or the next.
        if let Some(query) = self.color_queries.front() {
            if !query.quarantined {
                self.color_requery = true;
            }
            return Ok(());
        }
        let started = Instant::now();
        self.initial_started.get_or_insert(started);
        self.color_queries.push_back(ColorQuery {
            started,
            replied: 0,
            quarantined: false,
            batch: crate::ui::terminal_color_batch::ColorBatch::new(started),
        });
        if self.appearance_probe == Some(AppearanceProbe::WaitingForColors) {
            self.appearance_probe = Some(AppearanceProbe::WaitingForMarker);
        }
        let mut query = String::from("\x1b]10;?\x07\x1b]11;?\x07");
        for index in 0..16 {
            query.push_str(&format!("\x1b]4;{index};?\x07"));
        }
        query.push_str("\x1b[c");
        output.write_all(query.as_bytes())?;
        output.flush()?;
        Ok(())
    }

    fn refresh_after_appearance_subscription(&mut self, output: &mut dyn Write) -> Result<()> {
        // When OSC queries are disabled after a handoff, the first report
        // after switching from a fixed theme is the freshest appearance we have.
        self.refresh_after_subscription = self.disabled;
        self.query_terminal_colors(output)
    }

    fn appearance_report(&mut self, dark: bool, output: &mut dyn Write) -> Result<bool> {
        let previous = self.last_appearance_report.replace(dark);
        // The first report before the matching color query's DA1 may answer
        // the explicit appearance probe. That query already refreshes colors.
        if self.appearance_probe.take().is_none() {
            self.query_terminal_colors(output)?;
        }
        Ok(std::mem::take(&mut self.refresh_after_subscription)
            || previous.is_some_and(|value| value != dark))
    }

    fn accepts_color_reply(&mut self, target: u8, _output: &mut dyn Write) -> Result<bool> {
        let Some(query) = self.color_queries.front_mut() else {
            return Ok(false);
        };
        let is_latest = !self.color_requery && !query.quarantined;
        let flag = 1_u32 << target;
        let fresh = query.replied & flag == 0;
        query.replied |= flag;
        Ok(is_latest && fresh)
    }

    fn record_color(
        &mut self,
        target: u8,
        rgb: [u8; 3],
        output: &mut dyn Write,
    ) -> Result<Option<crate::ui::terminal_color_batch::ColorSnapshot>> {
        if !self.accepts_color_reply(target, output)? {
            return Ok(None);
        }
        Ok(self
            .color_queries
            .front_mut()
            .and_then(|query| query.batch.record(target, Some(rgb))))
    }

    fn record_invalid_color(
        &mut self,
        target: u8,
        output: &mut dyn Write,
    ) -> Result<Option<crate::ui::terminal_color_batch::ColorSnapshot>> {
        if !self.accepts_color_reply(target, output)? {
            return Ok(None);
        }
        Ok(self
            .color_queries
            .front_mut()
            .and_then(|query| query.batch.record(target, None)))
    }

    fn timeout_color_batch(
        &mut self,
        now: Instant,
    ) -> Option<crate::ui::terminal_color_batch::ColorSnapshot> {
        let query = self.color_queries.front_mut()?;
        let snapshot = query.batch.timeout(now);
        if self.color_requery || query.quarantined {
            None
        } else {
            snapshot
        }
    }

    fn finish_color_query(&mut self, output: &mut dyn Write) -> Result<()> {
        self.color_queries.pop_front();
        if self.appearance_probe == Some(AppearanceProbe::WaitingForMarker) {
            self.appearance_probe = None;
        }
        if std::mem::take(&mut self.color_requery) {
            self.query_terminal_colors(output)?;
        }
        Ok(())
    }

    fn receive_color_marker(
        &mut self,
        output: &mut dyn Write,
    ) -> Result<Option<crate::ui::terminal_color_batch::ColorSnapshot>> {
        if self.disabled {
            return Ok(None);
        }
        let snapshot = self.color_queries.front_mut().and_then(|query| {
            let snapshot = query.batch.finish();
            if self.color_requery || query.quarantined {
                None
            } else {
                snapshot
            }
        });
        self.finish_color_query(output)?;
        Ok(snapshot)
    }

    fn disable_after_handoff(&mut self) {
        // Another terminal owner may consume our marker or leave its own.
        // Neither can be attributed reliably once ownership has changed.
        self.color_queries.clear();
        self.color_requery = false;
        self.appearance_probe = None;
        self.disabled = true;
    }

    fn poll_color_timeout(&mut self) -> Result<()> {
        if self.color_requery
            && let Some(query) = self.color_queries.front_mut()
            && !query.quarantined
            && query.started.elapsed() >= Duration::from_secs(2)
        {
            // A timeout is not a response boundary. Keep the refresh queued
            // until DA1, and reject stale color replies in the meantime.
            query.quarantined = true;
        }
        Ok(())
    }
}

impl Drop for Terminal {
    fn drop(&mut self) {
        let _ = self.update_progress(false);
        if self.alternate {
            self.images.clear();
        }
        #[cfg(unix)]
        self.disable_keyboard_protocol();
        #[cfg(any(unix, windows))]
        {
            let _ = self.set_appearance_notifications(false, &mut std::io::stdout());
        }
        let _ = execute!(std::io::stdout(), ResetColor, Show, DisableBracketedPaste);
        if self.alternate {
            let _ = execute!(
                std::io::stdout(),
                DisableFocusChange,
                DisableMouseCapture,
                LeaveAlternateScreen
            );
        } else {
            let _ = execute!(std::io::stdout(), Print("\r\n"));
        }
        let _ = terminal::disable_raw_mode();
    }
}

// On Windows, Crossterm may execute commands through the console API instead of
// writing escape sequences. Keep the writer live there so its flush before a
// console API call also flushes all preceding text.
struct FrameWriter<W: Write> {
    output: W,
    buffer: Option<Vec<u8>>,
    armed: bool,
}

fn synchronized_updates_supported() -> bool {
    #[cfg(windows)]
    {
        crossterm::ansi_support::supports_ansi()
    }
    #[cfg(not(windows))]
    {
        true
    }
}

impl<W: Write> FrameWriter<W> {
    fn new(output: W, buffered: bool, synchronized: bool) -> std::io::Result<Self> {
        let mut frame = Self {
            output,
            buffer: buffered.then(Vec::new),
            armed: synchronized,
        };
        if synchronized {
            queue!(frame, BeginSynchronizedUpdate)?;
        }
        Ok(frame)
    }

    fn finish(mut self) -> std::io::Result<()> {
        if self.armed {
            queue!(self, EndSynchronizedUpdate)?;
        }
        if let Some(buffer) = self.buffer.take() {
            self.output.write_all(&buffer)?;
        }
        self.output.flush()?;
        self.armed = false;
        Ok(())
    }
}

impl<W: Write> Write for FrameWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match &mut self.buffer {
            Some(buffer) => buffer.write(bytes),
            None => self.output.write(bytes),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match &mut self.buffer {
            Some(buffer) => buffer.flush(),
            None => self.output.flush(),
        }
    }
}

impl<W: Write> Drop for FrameWriter<W> {
    fn drop(&mut self) {
        if self.armed {
            // A partial write may already have enabled synchronized updates.
            // Preserve the original error and make a best-effort recovery.
            let _ = queue!(self.output, EndSynchronizedUpdate);
            let _ = self.output.flush();
        }
    }
}

#[derive(PartialEq)]
struct RegularLayout {
    color_mode: ColorMode,
    width: usize,
    height: usize,
    cell: (f64, f64),
    theme: Theme,
    expand_tools: bool,
    hide_thinking: bool,
    output: TranscriptOptions<'static>,
    code_block_indent: String,
    link_cwd: PathBuf,
}

struct RegularOverlay {
    widgets: Vec<Line>,
    rows: Vec<Line>,
    cursor: Option<(usize, usize)>,
}

#[derive(Default)]
struct RegularState {
    committed: usize,
    committed_rows: usize,
    // Rows already written above the mutable region, but still subject to
    // streaming Markdown, tool updates, or changes to the layout.
    live_prefix: Vec<Line>,
    live_cache_warm: Option<usize>,
    max_rows: usize,
    cursor_row: usize,
    region_height: usize,
    started: bool,
    redraw: bool,
    layout: Option<RegularLayout>,
}

impl RegularState {
    fn live_prefix_matches(&self, rows: &[Line]) -> bool {
        rows.get(..self.live_prefix.len()).is_some_and(|prefix| {
            prefix.iter().zip(&self.live_prefix).all(|(row, previous)| {
                // A fresh preview needs a flushed frame even when its rows
                // look identical to rows already in scrollback.
                (row.edit_preview_frame.is_none()
                    || row.edit_preview_frame == previous.edit_preview_frame)
                    && row.image == previous.image
                    && row.background == previous.background
                    && row.spans == previous.spans
            })
        })
    }
}

enum LocalEditor {
    LlamaHubInput { search: bool },
    Setting(String),
    BranchSummary(u64),
    ProviderKey(super::Provider),
    VertexLogin(VertexLoginField),
    CloudflareLogin(CloudflareLoginField),
    CopilotEnterpriseDomain,
    BedrockProfile,
    BedrockChain,
    OpenRouterCode(Option<tokio::sync::oneshot::Sender<String>>),
    AnthropicCode(Option<tokio::sync::oneshot::Sender<String>>),
    CodexCode(Option<tokio::sync::oneshot::Sender<String>>),
    RadiusRedirect(Option<radius_auth::ManualRedirect>),
    GoogleAiUltraRedirect(Option<super::google_ai_ultra_auth::ManualRedirect>),
}

enum VertexLoginField {
    Project {
        service_account: bool,
    },
    Location {
        project: String,
        service_account: bool,
    },
    CredentialsPath {
        project: String,
        location: String,
    },
}

enum CloudflareLoginField {
    Key(super::Provider),
    Account {
        provider: super::Provider,
        key: String,
    },
    Gateway {
        provider: super::Provider,
        key: String,
        account: String,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ThemeSettingsStage {
    Single,
    Automatic,
    Light,
    Dark,
}

struct ThemeSettings {
    parent: Picker,
    original: Theme,
    single: String,
    light: String,
    dark: String,
    stage: ThemeSettingsStage,
}

#[derive(Clone)]
enum ModelListIntent {
    Select { query: String },
    Cycle { reverse: bool },
    Scope,
    ThinkingSettings,
}

struct DiscoveredModelNames {
    models: Vec<String>,
    provider_count: Option<usize>,
    llama_chat: Option<std::sync::Arc<super::operation_models::LlamaChatCatalog>>,
}

struct ModelDiscovery {
    receiver: std::sync::mpsc::Receiver<Result<DiscoveredModelNames>>,
    intent: ModelListIntent,
}

struct ThinkingSettings {
    parent: Picker,
    models: Vec<String>,
    // The open picker reflects live choices even when project settings win on reload.
    overrides: serde_json::Map<String, Value>,
    model_picker: Option<Picker>,
    selected: Option<String>,
    levels: Option<std::sync::mpsc::Receiver<(Vec<String>, Option<bool>)>>,
    available_levels: Vec<String>,
    available_reasoning: Option<bool>,
}

struct PendingThinking {
    session: PathBuf,
    provider: Option<String>,
    model: String,
    level: String,
    previous_level: String,
}

enum RemoteEvent {
    Notice(String),
    DeviceCode {
        url: String,
        code: String,
    },
    OpenRouterCode(tokio::sync::oneshot::Sender<String>),
    AnthropicCode(tokio::sync::oneshot::Sender<String>),
    CodexCode(tokio::sync::oneshot::Sender<String>),
    RadiusRedirect(reqwest::Url, radius_auth::ManualRedirect),
    GoogleAiUltraRedirect {
        authorization_url: reqwest::Url,
        input: super::google_ai_ultra_auth::ManualRedirect,
    },
    ForgetModelKey(&'static str),
    RefreshModelKeys,
    Finished(Result<Vec<String>>),
}

struct AuthReload {
    revision: String,
    receiver: std::sync::mpsc::Receiver<Result<super::model_auth::Keys>>,
    _cancel: tokio::sync::oneshot::Sender<()>,
}
impl AuthReload {
    fn start(revision: String) -> Self {
        Self::start_path(revision, crate::config::agent_dir().join("auth.json"))
    }

    fn start_path(revision: String, path: PathBuf) -> Self {
        let (sender, receiver) = std::sync::mpsc::channel();
        let (cancel, cancelled) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let result = (|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(async {
                    tokio::select! {
                        biased;
                        _ = cancelled => Ok(None),
                        result = super::model_auth::Keys::load_path_async(&path) => result.map(Some),
                    }
                })
            })();
            match result {
                Ok(Some(keys)) => {
                    let _ = sender.send(Ok(keys));
                }
                Err(error) => {
                    let _ = sender.send(Err(error));
                }
                Ok(None) => (),
            }
        });
        Self {
            revision,
            receiver,
            _cancel: cancel,
        }
    }
}

static EXTERNAL_EDITOR_ACTIVE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(test)]
static TERMINAL_SIGNAL_DELIVERIES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[cfg(all(test, unix))]
static TERMINAL_SIGNAL_READER_PAUSED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(unix)]
fn install_terminal_signal(notify: std::sync::Arc<tokio::sync::Notify>) -> Result<()> {
    use std::io::Read;
    use std::os::fd::AsRawFd;
    use std::sync::atomic::Ordering;

    let (mut reader, writer) = std::os::unix::net::UnixStream::pair()?;
    writer.set_nonblocking(true)?;
    let signal_fd = writer.as_raw_fd();
    // Capture the editor state in the signal handler, not later on the reader
    // thread. write(2) is async-signal-safe and the stream stays registered
    // for the lifetime of the process.
    let id = unsafe {
        signal_hook_registry::register(libc::SIGINT, move || {
            if !EXTERNAL_EDITOR_ACTIVE.load(Ordering::SeqCst) {
                let byte = [b'I'];
                libc::write(writer.as_raw_fd(), byte.as_ptr().cast(), byte.len());
            }
            #[cfg(test)]
            TERMINAL_SIGNAL_DELIVERIES.fetch_add(1, Ordering::SeqCst);
        })
    }?;
    if let Err(error) = std::thread::Builder::new()
        .name("pi-terminal-signal".into())
        .spawn(move || {
            let mut buffer = [0_u8; 64];
            loop {
                #[cfg(test)]
                while TERMINAL_SIGNAL_READER_PAUSED.load(Ordering::SeqCst) {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                match reader.read(&mut buffer) {
                    Ok(0) => break,
                    Ok(count) => {
                        if buffer[..count].contains(&b'I') {
                            super::process::TERMINAL_INTERRUPTED.store(true, Ordering::SeqCst);
                        }
                        notify.notify_one();
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
        })
    {
        signal_hook_registry::unregister(id);
        return Err(error.into());
    }
    TERMINAL_SIGNAL_WRITER.store(signal_fd, Ordering::Relaxed);
    super::process::TERMINAL_SIGNAL_ENABLED.store(true, Ordering::SeqCst);
    Ok(())
}

#[cfg(windows)]
static WINDOWS_TERMINAL_NOTIFY: std::sync::OnceLock<
    std::sync::Mutex<Option<std::sync::Weak<tokio::sync::Notify>>>,
> = std::sync::OnceLock::new();

#[cfg(windows)]
unsafe extern "system" fn terminal_console_signal(event: u32) -> i32 {
    use std::sync::atomic::Ordering;
    if event != windows_sys::Win32::System::Console::CTRL_C_EVENT {
        return 0;
    }
    if !EXTERNAL_EDITOR_ACTIVE.load(Ordering::SeqCst) {
        super::process::TERMINAL_INTERRUPTED.store(true, Ordering::SeqCst);
        if let Some(notify) = WINDOWS_TERMINAL_NOTIFY
            .get()
            .and_then(|slot| slot.lock().ok())
            .and_then(|slot| slot.as_ref().and_then(std::sync::Weak::upgrade))
        {
            notify.notify_one();
        }
    }
    #[cfg(test)]
    TERMINAL_SIGNAL_DELIVERIES.fetch_add(1, Ordering::SeqCst);
    1
}

#[cfg(windows)]
fn install_terminal_signal(notify: std::sync::Arc<tokio::sync::Notify>) -> Result<()> {
    use std::sync::atomic::Ordering;
    let slot = WINDOWS_TERMINAL_NOTIFY.get_or_init(Default::default);
    *slot.lock().expect("terminal notification lock") = Some(std::sync::Arc::downgrade(&notify));
    // Console control callbacks run on a Windows-created thread, so the state
    // is sampled when the event is delivered rather than by a later Tokio poll.
    if unsafe {
        windows_sys::Win32::System::Console::SetConsoleCtrlHandler(Some(terminal_console_signal), 1)
    } == 0
    {
        return Err(std::io::Error::last_os_error().into());
    }
    super::process::TERMINAL_SIGNAL_ENABLED.store(true, Ordering::SeqCst);
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn install_terminal_signal(notify: std::sync::Arc<tokio::sync::Notify>) -> Result<()> {
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("pi-terminal-signal".into())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    let _ = sender.send(Err(error));
                    return;
                }
            };
            runtime.block_on(async move {
                #[cfg(unix)]
                let signals =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt());
                #[cfg(windows)]
                let signals = tokio::signal::windows::ctrl_c();
                #[cfg(any(unix, windows))]
                {
                    let mut signals = match signals {
                        Ok(signals) => signals,
                        Err(error) => {
                            let _ = sender.send(Err(error));
                            return;
                        }
                    };
                    let _ = sender.send(Ok(()));
                    while signals.recv().await.is_some() {
                        if !EXTERNAL_EDITOR_ACTIVE.load(std::sync::atomic::Ordering::SeqCst) {
                            super::process::TERMINAL_INTERRUPTED
                                .store(true, std::sync::atomic::Ordering::SeqCst);
                            notify.notify_one();
                        }
                        #[cfg(test)]
                        TERMINAL_SIGNAL_DELIVERIES
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                }
                #[cfg(not(any(unix, windows)))]
                {
                    let _ = sender.send(Ok(()));
                    while tokio::signal::ctrl_c().await.is_ok() {
                        if !EXTERNAL_EDITOR_ACTIVE.load(std::sync::atomic::Ordering::SeqCst) {
                            super::process::TERMINAL_INTERRUPTED
                                .store(true, std::sync::atomic::Ordering::SeqCst);
                            notify.notify_one();
                        }
                    }
                }
            });
        })?;
    receiver
        .recv()
        .map_err(|_| Error::Config("terminal signal listener stopped".into()))??;
    super::process::TERMINAL_SIGNAL_ENABLED.store(true, std::sync::atomic::Ordering::SeqCst);
    Ok(())
}

struct RemoteTask {
    status: &'static str,
    cancelled: &'static str,
    started: Instant,
    receiver: std::sync::mpsc::Receiver<RemoteEvent>,
    device_code: Option<(String, String)>,
    device_copy: Option<std::sync::mpsc::Receiver<bool>>,
    device_cancel: pi_rs::CancellationToken,
    _cancel: tokio::sync::oneshot::Sender<()>,
    logout_control: Option<super::chatgpt_auth::LogoutControl>,
    meta_login_control: Option<super::meta_auth::LoginControl>,
}

impl RemoteTask {
    fn start<F, Fut>(status: &'static str, cancelled: &'static str, work: F) -> Self
    where
        F: FnOnce(std::sync::mpsc::Sender<RemoteEvent>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<Vec<String>>>,
    {
        let (sender, receiver) = std::sync::mpsc::channel();
        let (cancel, cancel_rx) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let result = (|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(async {
                    tokio::select! {
                        biased;
                        _ = cancel_rx => Ok(None),
                        result = work(sender.clone()) => result.map(Some),
                    }
                })
            })();
            match result {
                Ok(Some(lines)) => {
                    let _ = sender.send(RemoteEvent::Finished(Ok(lines)));
                }
                Err(error) => {
                    let _ = sender.send(RemoteEvent::Finished(Err(error)));
                }
                Ok(None) => {}
            }
        });
        Self {
            status,
            cancelled,
            started: Instant::now(),
            receiver,
            device_code: None,
            device_copy: None,
            device_cancel: pi_rs::CancellationToken::new(),
            _cancel: cancel,
            logout_control: None,
            meta_login_control: None,
        }
    }

    fn cancel_before_commit(&self) -> bool {
        self.logout_control
            .as_ref()
            .is_none_or(|control| control.cancel_before_commit())
            && self
                .meta_login_control
                .as_ref()
                .is_none_or(|control| control.cancel_before_commit())
    }
}

impl Drop for RemoteTask {
    fn drop(&mut self) {
        self.device_cancel.cancel();
    }
}

async fn run_device_side_effect<T>(
    cancel: pi_rs::CancellationToken,
    action: impl std::future::Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => None,
        result = action => Some(result),
    }
}

struct PendingShare {
    id: uuid::Uuid,
    destination: sessions::ShareDestination,
    path: PathBuf,
    workspace: PathBuf,
    started: Instant,
}

fn start_share_upload(
    view: &mut View,
    pending: PendingShare,
    snapshot: Option<sessions::ShareSnapshot>,
) {
    let PendingShare {
        destination,
        path,
        workspace,
        ..
    } = pending;
    let status = destination.status();
    view.remote_task = Some(RemoteTask::start(
        status,
        "Share cancelled",
        move |_| async move {
            let session = Session::snapshot(path)?;
            let shared = destination.share(session, &workspace, snapshot).await?;
            let mut lines = vec![format!("Share URL: {}", shared.url)];
            if let Some(gist) = shared.gist {
                lines.push(format!("Gist: {gist}"));
            }
            Ok(lines)
        },
    ));
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TranscriptPanel {
    Summary(u64),
    Skill(usize),
    Thinking(usize),
    StreamingThinking,
}

#[derive(Default)]
struct StreamingTool {
    generation: uuid::Uuid,
    id: String,
    revision: u64,
    attempted: Option<u64>,
    rendered: Option<std::sync::Arc<pi_rs::RenderedTool>>,
    name: String,
    arguments: crate::StreamingJson,
    preview: Value,
    has_argument_fragment: bool,
}

type LinkRow = (u16, Vec<(std::ops::Range<usize>, std::sync::Arc<str>)>);

struct TreeNavigationHandoff {
    id: u64,
    summarize: bool,
    instructions: Option<String>,
    clear_id: Option<uuid::Uuid>,
}

struct TranscriptExtensionRenderPending {
    request: uuid::Uuid,
    record: u64,
    options: pi_rs::CustomMessageRenderOptions,
}

struct PendingToolRender {
    request: uuid::Uuid,
    operation: String,
    records: super::backend::ToolRenderRecords,
    retried: bool,
}

enum MarkdownTarget {
    Recorded {
        index: usize,
        record_id: Option<u64>,
    },
    StreamingAssistant,
    StreamingThinking,
}

struct MarkdownPending {
    request: uuid::Uuid,
    target: MarkdownTarget,
    context: TranscriptMarkdownContext,
    original: String,
}

fn markdown_record_id(entry: &Entry, markdown: &TranscriptMarkdown) -> Option<u64> {
    match entry {
        // Live custom messages withhold journal identity from the hook.
        Entry::CustomMessage { id, .. } => Some(*id),
        _ => markdown.record.as_ref().map(|(id, _)| *id),
    }
}

fn markdown_input(text: &str, kind: TranscriptMarkdownKind) -> Option<&str> {
    if text.len() > pi_rs::MarkdownTransformers::MAX_MARKDOWN_BYTES {
        return None;
    }
    let text = match kind {
        TranscriptMarkdownKind::User | TranscriptMarkdownKind::Custom => text,
        _ => text.trim_matches(super::resources::is_prompt_space),
    };
    (kind == TranscriptMarkdownKind::Custom || !text.is_empty()).then_some(text)
}

struct PendingToolPreview {
    request: uuid::Uuid,
    index: u64,
    generation: uuid::Uuid,
    tool_name: String,
    tool_call_id: String,
    options: super::backend::ToolRenderOptions,
}

struct LiveModelChoice {
    id: uuid::Uuid,
    selected: Cli,
    status: String,
    persist: Option<SelectionDefault>,
}

use super::extension_ui::{ChromeRenderContext, ChromeSection};

enum SelectionDefault {
    Model,
    Thinking(String),
}

#[derive(Default)]
struct ExtensionChrome {
    header: Option<Vec<Vec<pi_rs::UiComponentSpan>>>,
    dynamic: [Option<DynamicChrome>; 2],
    footer: Option<Vec<Vec<pi_rs::UiComponentSpan>>>,
    working: ExtensionWorkingStatus,
    hidden_thinking_label: Option<String>,
    editor: Option<crate::ui::editor::ExtensionEditor>,
}

enum WidgetContent {
    Static(Vec<String>),
    Dynamic(Box<DynamicChrome>),
}

struct DynamicChrome {
    renderer: uuid::Uuid,
    rows: Option<pi_rs::RenderedExtensionRows>,
    attempted: Option<(u16, Theme, Option<pi_rs::FooterRenderData>)>,
    pending: Option<uuid::Uuid>,
    widget_refresh: bool,
    widget_rendered_for: Option<(u16, Theme)>,
}

impl DynamicChrome {
    fn new(renderer: uuid::Uuid) -> Self {
        Self {
            renderer,
            rows: None,
            attempted: None,
            pending: None,
            widget_refresh: false,
            widget_rendered_for: None,
        }
    }

    fn request(
        &mut self,
        width: u16,
        theme: &Theme,
        data: Option<&pi_rs::FooterRenderData>,
    ) -> Option<(uuid::Uuid, Value)> {
        self.request_for(width, theme, data, None)
    }

    fn request_for(
        &mut self,
        width: u16,
        theme: &Theme,
        data: Option<&pi_rs::FooterRenderData>,
        widget: Option<&str>,
    ) -> Option<(uuid::Uuid, Value)> {
        if self.pending.is_some()
            || (!self.widget_refresh && self.was_requested(width, theme, data))
        {
            return None;
        }
        let id = uuid::Uuid::new_v4();
        self.pending = Some(id);
        if widget.is_none() {
            self.rows = None;
        }
        self.widget_refresh = false;
        self.attempted = Some((width, theme.clone(), data.cloned()));
        let theme = theme.extension_render_theme();
        let context = match (widget, data) {
            (Some(key), _) => ChromeRenderContext::Widget {
                key: key.into(),
                context: pi_rs::WidgetRenderContext { width, theme },
            },
            (None, None) => {
                ChromeRenderContext::Header(pi_rs::HeaderRenderContext { width, theme })
            }
            (None, Some(data)) => ChromeRenderContext::Footer(pi_rs::FooterRenderContext {
                width,
                theme,
                data: data.clone(),
            }),
        };
        Some((
            id,
            json!({"type":"render_chrome","id":id,"renderer":self.renderer,"context":context}),
        ))
    }

    fn was_requested(
        &self,
        width: u16,
        theme: &Theme,
        data: Option<&pi_rs::FooterRenderData>,
    ) -> bool {
        self.attempted
            .as_ref()
            .is_some_and(|(columns, palette, snapshot)| {
                *columns == width && palette == theme && snapshot.as_ref() == data
            })
    }

    fn invalidate(&mut self) -> bool {
        // The pending request still holds the worker's slot, but this
        // generation can no longer accept its response or display its rows.
        self.attempted = None;
        self.rows.take().is_some()
    }

    fn receive_widget(&mut self, event: &Value, width: u16, theme: &Theme) -> bool {
        let compatible = self.pending.is_some_and(|id| event["id"] == json!(id))
            && self.was_requested(width, theme, None);
        let changed = self.receive(event, width, theme, None);
        if !compatible {
            return changed;
        }
        let layout_changed = self.widget_rendered_for.as_ref() != Some(&(width, theme.clone()));
        self.widget_rendered_for = Some((width, theme.clone()));
        changed || (layout_changed && self.rows.is_some())
    }

    fn receive(
        &mut self,
        event: &Value,
        width: u16,
        theme: &Theme,
        data: Option<&pi_rs::FooterRenderData>,
    ) -> bool {
        if self.pending.is_none_or(|id| event["id"] != json!(id)) {
            return false;
        }
        self.pending = None;
        if !self.was_requested(width, theme, data) {
            self.attempted = None;
            return false;
        }
        let rows =
            serde_json::from_value::<pi_rs::RenderedExtensionRows>(event["rendered"].clone())
                .ok()
                .filter(pi_rs::RenderedExtensionRows::within_chrome_limits);
        if self.rows == rows {
            return false;
        }
        self.rows = rows;
        true
    }
}

#[derive(Default)]
struct ExtensionWorkingStatus {
    message: Option<String>,
    hidden: bool,
    indicator: Option<pi_rs::WorkingIndicatorOptions>,
    animation_started: Option<Instant>,
}

const WORKING_FRAMES: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

impl ExtensionWorkingStatus {
    fn interval(&self) -> Duration {
        Duration::from_millis(
            self.indicator
                .as_ref()
                .and_then(|options| options.interval_ms)
                .filter(|interval| *interval != 0)
                .unwrap_or(80),
        )
    }

    fn frames(&self) -> Option<&[String]> {
        self.indicator
            .as_ref()
            .and_then(|options| options.frames.as_deref())
    }

    fn frame(&self, now: Instant) -> &str {
        let elapsed = now.saturating_duration_since(self.animation_started.unwrap_or(now));
        let tick = elapsed.as_millis() / self.interval().as_millis();
        if let Some(frames) = self.frames() {
            if frames.is_empty() {
                return "";
            }
            return &frames[(tick % frames.len() as u128) as usize];
        }
        WORKING_FRAMES[(tick % WORKING_FRAMES.len() as u128) as usize]
    }

    fn next_frame_wait(&self, now: Instant, last_frame: Instant) -> Option<Duration> {
        let started = self.animation_started?;
        if self.frames().is_some_and(|frames| frames.len() < 2) {
            return None;
        }
        let interval = self.interval().as_millis();
        let elapsed = now.saturating_duration_since(started).as_millis();
        let drawn = last_frame.saturating_duration_since(started).as_millis();
        if last_frame < started || drawn / interval != elapsed / interval {
            return Some(Duration::ZERO);
        }
        Some(Duration::from_millis(
            (interval - elapsed % interval) as u64,
        ))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReasoningDropKind {
    Anthropic,
    OpenAi,
}

struct ReasoningDrop {
    kind: ReasoningDropKind,
    count: usize,
    reasons: Vec<&'static str>,
}

impl ReasoningDrop {
    fn from_diagnostic(diagnostic: &pi_rs::AssistantDiagnostic) -> Option<Self> {
        use pi_rs::AssistantDiagnostic;

        let mut reasons = Vec::new();
        let mut remember = |reason| {
            if !reasons.contains(&reason) {
                reasons.push(reason);
            }
        };
        let (kind, count) = match diagnostic {
            AssistantDiagnostic::AnthropicInputTransformations { details, .. } => {
                details.thinking_drop_reasons().for_each(&mut remember);
                (
                    ReasoningDropKind::Anthropic,
                    diagnostic.dropped_thinking_blocks(),
                )
            }
            AssistantDiagnostic::OpenAiInputTransformations { details, .. } => {
                details.reasons().for_each(&mut remember);
                (ReasoningDropKind::OpenAi, details.removed_reasoning_items())
            }
            AssistantDiagnostic::AnthropicThreadFallback { .. } => return None,
        };
        (count > 0).then_some(Self {
            kind,
            count,
            reasons,
        })
    }

    fn notice(&self) -> String {
        let (provider, noun) = match self.kind {
            ReasoningDropKind::Anthropic => ("Anthropic", "thinking block"),
            ReasoningDropKind::OpenAi => ("OpenAI", "reasoning item"),
        };
        let plural = if self.count == 1 { "" } else { "s" };
        let reasons = if self.reasons.is_empty() {
            String::new()
        } else {
            format!(": {}", self.reasons.join(", "))
        };
        format!(
            "{provider} dropped {} {noun}{plural}{reasons} (details in session)",
            self.count
        )
    }
}

struct RadiusIntro {
    started: Instant,
    exiting: Option<Instant>,
    offer_login: bool,
    pressed: bool,
}

impl RadiusIntro {
    const EXIT: Duration = Duration::from_millis(2400);

    fn timing(&self, now: Instant) -> radius_intro::Timing {
        let Some(exiting) = self.exiting else {
            let elapsed = now.duration_since(self.started);
            return radius_intro::Timing {
                logo: elapsed,
                captions: elapsed,
                caption_alpha: 1.0,
            };
        };
        let progress = now.duration_since(exiting).as_secs_f64() / Self::EXIT.as_secs_f64();
        let smooth = |progress: f64| {
            let progress = progress.clamp(0.0, 1.0);
            progress * progress * (3.0 - 2.0 * progress)
        };
        let captions = exiting.duration_since(self.started);
        radius_intro::Timing {
            logo: captions.mul_f64(1.0 - smooth(progress / 0.75)),
            captions,
            caption_alpha: 1.0 - smooth(progress / 0.2),
        }
    }

    fn input(&mut self, event: &Event, keys: &Keys) -> Option<RadiusIntroAction> {
        match event {
            Event::Key(key) if key.kind != KeyEventKind::Release => {
                if keys.matches("tui.select.cancel", *key) || keys.matches("app.clear", *key) {
                    return Some(RadiusIntroAction::Close);
                }
                if keys.matches("tui.select.confirm", *key) {
                    return Some(self.confirm());
                }
            }
            Event::Mouse(mouse) => match mouse.kind {
                MouseEventKind::Down(MouseButton::Left) => self.pressed = true,
                MouseEventKind::Up(MouseButton::Left) if std::mem::take(&mut self.pressed) => {
                    return Some(self.confirm());
                }
                MouseEventKind::Drag(MouseButton::Left) => self.pressed = false,
                _ => {}
            },
            Event::FocusLost | Event::Resize(..) => self.pressed = false,
            _ => {}
        }
        None
    }

    fn confirm(&self) -> RadiusIntroAction {
        if self.offer_login && self.exiting.is_none() {
            RadiusIntroAction::Login
        } else {
            RadiusIntroAction::Close
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum RadiusIntroAction {
    Close,
    Login,
}

struct RadiusIntroSave {
    _running: std::sync::mpsc::Sender<()>,
    result: std::sync::mpsc::Receiver<Result<()>>,
}

impl RadiusIntroSave {
    fn start() -> Result<Self> {
        let (running, closed) = std::sync::mpsc::channel();
        let (send, result) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("radius-intro-settings".into())
            .spawn(move || {
                loop {
                    match crate::config::try_save_radius_intro() {
                        Ok(false) => {
                            if closed.recv_timeout(Duration::from_millis(200))
                                != Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                            {
                                return;
                            }
                        }
                        outcome => {
                            let _ = send.send(outcome.map(|_| ()));
                            return;
                        }
                    }
                }
            })?;
        Ok(Self {
            _running: running,
            result,
        })
    }
}

#[derive(Default)]
struct DrawOutcome {
    ready_edit_previews: BTreeSet<uuid::Uuid>,
    redraw: bool,
}

#[derive(Default)]
struct View {
    radius_intro: Option<RadiusIntro>,
    live_model_choices: VecDeque<LiveModelChoice>,
    live_model_applied: Option<Cli>,
    async_transitions: bool,
    pending_transition: Option<std::sync::mpsc::Receiver<Result<Cli>>>,
    regular: RegularState,
    active_hotkeys: Option<String>,
    detected_hyperlinks: Cell<Option<bool>>,
    graphics: Renderer,
    dialogs: std::collections::VecDeque<crate::ui::dialog::Dialog>,
    pending_terminal_title: Option<String>,
    local_editor: Option<(LocalEditor, crate::ui::dialog::Dialog)>,
    tree_confirmation: Option<u64>,
    tree_navigation: Option<(u64, bool)>,
    tree_handoff: Option<TreeNavigationHandoff>,
    branch_error: Option<String>,
    ui_status: std::collections::BTreeMap<String, String>,
    widgets: Vec<(String, WidgetContent, pi_rs::WidgetPlacement)>,
    autocomplete_providers: Vec<(String, pi_rs::UiAutocompleteProvider)>,
    dynamic_autocomplete: autocomplete::DynamicAutocomplete,
    extension_chrome: ExtensionChrome,
    footer_data: footer::FooterData,
    lines: Vec<Entry>,
    custom_entry_count: usize,
    custom_render_options: Option<pi_rs::CustomMessageRenderOptions>,
    tool_render_options: Option<super::backend::ToolRenderOptions>,
    tool_render_pending: Option<PendingToolRender>,
    tool_preview_pending: Option<PendingToolPreview>,
    tool_preview_cursor: Option<u64>,
    tool_render_cursor: Option<usize>,
    partial_tool_results: std::collections::BTreeMap<String, pi_rs::ToolRenderResult>,
    tool_render_attempted: std::collections::BTreeMap<String, super::backend::ToolRenderRecords>,
    tool_render_retry: std::collections::BTreeMap<String, super::backend::ToolRenderRecords>,
    custom_render_attempted: BTreeSet<u64>,
    custom_render_pending: Option<TranscriptExtensionRenderPending>,
    custom_render_redraw_at: Option<Instant>,
    markdown_pending: Option<MarkdownPending>,
    markdown_assistant: Option<TranscriptMarkdown>,
    markdown_thinking: Option<TranscriptMarkdown>,
    assistant_markdown_cache: RefCell<StreamingMarkdownCache>,
    thinking_markdown_cache: RefCell<StreamingMarkdownCache>,
    picker: Option<Picker>,
    theme_settings: Option<ThemeSettings>,
    theme_refresh_requested: bool,
    terminal_closed: bool,
    thinking_settings: Option<ThinkingSettings>,
    toggle_settings_parent: Option<Picker>,
    settings_initial_wheel_lines: Option<u64>,
    settings_wheel_selection: Option<Option<u64>>,
    // An explicit live selection may temporarily override the project layer.
    // The inner None is the automatic scrolling mode.
    live_fullscreen_wheel_lines: Option<Option<u64>>,
    anthropic_subscription_warning_shown: bool,
    pending_thinking: Option<PendingThinking>,
    session_name: Option<String>,
    resources: super::resources::Resources,
    model_list: Option<ModelDiscovery>,
    llama: llama::Manager,
    remote_task: Option<RemoteTask>,
    pending_share: Option<PendingShare>,
    available_models: Vec<String>,
    pending_request: Option<Value>,
    pending_session_name: Option<Option<String>>,
    thinking: String,
    thinking_expanded: Option<bool>,
    thinking_items: std::collections::BTreeMap<u64, String>,
    text_items: std::collections::BTreeMap<u64, String>,
    thinking_items_consistent: bool,
    text_items_consistent: bool,
    expand_tools: bool,
    expand_key: Option<crossterm::event::KeyEvent>,
    panel_rows: Vec<(std::ops::Range<usize>, TranscriptPanel)>,
    panel_press: Option<(TranscriptPanel, u16, u16)>,
    link_rows: Vec<LinkRow>,
    link_press: Option<(String, u16, u16)>,
    summarizing: bool,
    hide_thinking: bool,
    streaming: String,
    streaming_tools: std::collections::BTreeMap<u64, StreamingTool>,
    editor: Editor,
    editor_width: usize,
    editor_page: usize,
    draft_images: Vec<pi_rs::ImageContent>,
    clipboard: Option<std::sync::mpsc::Receiver<Result<super::clipboard::Content>>>,
    viewport: Viewport,
    search: Option<Search>,
    mouse: MouseSelection,
    wheel: Wheel,
    fullscreen_width: usize,
    fullscreen_header_rows: usize,
    scrollbar_activity: Option<Instant>,
    scrollbar_dragging: bool,
    flash: Option<(String, Instant)>,
    tokens: u64,
    usage_cost: f64,
    cache_stats: super::cache_stats::Tracker,
    pending_reasoning_drop: Option<(uuid::Uuid, ReasoningDrop)>,
    pending_aborted_turn_partial: Option<(u64, uuid::Uuid)>,
    previous_reasoning_drop: Option<(ReasoningDropKind, usize)>,
    cache_warming_status: Option<super::cache_warming::status::State>,
    model_operations: std::collections::HashSet<String>,
    history: Vec<String>,
    history_index: Option<usize>,
    request_started: Option<Instant>,
    phase: Option<&'static str>,
    durable_retry_deadline_ms: Option<u64>,
    shell_running: bool,
    queue_restores: std::collections::HashMap<uuid::Uuid, bool>,
    durable_queue: durable::InputQueue,
}
fn append_indexed(
    items: &mut std::collections::BTreeMap<u64, String>,
    combined: &mut String,
    consistent: &mut bool,
    index: u64,
    delta: &str,
) -> bool {
    let append = *consistent
        && items
            .last_key_value()
            .is_none_or(|(&last, _)| index >= last);
    items.entry(index).or_default().push_str(delta);
    if append {
        combined.push_str(delta);
    } else {
        *combined = items.values().cloned().collect();
        *consistent = true;
    }
    append
}

impl View {
    fn editor_vertical_action(&mut self, action: &str) -> bool {
        match action {
            "tui.editor.pageUp" | "tui.editor.pageDown" => {
                let step = self.editor_page as isize;
                let delta = if action == "tui.editor.pageUp" {
                    -step
                } else {
                    step
                };
                self.editor.visual_move(self.editor_width, delta);
            }
            "tui.editor.cursorUp" if self.editor.visual_move(self.editor_width, -1) => {}
            "tui.editor.cursorDown" if self.editor.visual_move(self.editor_width, 1) => {}
            "tui.editor.cursorUp"
                if self.history_index.is_none()
                    && self.editor.cursor != self.editor.line_start() =>
            {
                self.editor.action("tui.editor.cursorLineStart");
            }
            "tui.editor.cursorUp" | "tui.editor.historyPrevious" if !self.history.is_empty() => {
                let index = self
                    .history_index
                    .unwrap_or(self.history.len())
                    .saturating_sub(1);
                self.editor.replace(self.history[index].clone());
                self.history_index = Some(index);
            }
            "tui.editor.cursorDown" | "tui.editor.historyNext" if self.history_index.is_some() => {
                let index = self.history_index.unwrap() + 1;
                self.editor
                    .replace(self.history.get(index).cloned().unwrap_or_default());
                self.history_index = (index < self.history.len()).then_some(index);
            }
            "tui.editor.cursorDown" => {
                self.editor.action("tui.editor.cursorLineEnd");
            }
            _ => return false,
        }
        true
    }

    fn supersede_model_selection(&mut self) {
        if self.model_list.as_ref().is_some_and(|discovery| {
            matches!(
                discovery.intent,
                ModelListIntent::Select { .. } | ModelListIntent::Cycle { .. }
            )
        }) {
            self.model_list = None;
        }
    }

    fn invalidate_model_catalog(&mut self) {
        self.available_models.clear();
        self.footer_data.catalog_provider_count = None;
        self.model_list = None;
        if self.thinking_settings.take().is_some()
            || self.picker.as_ref().is_some_and(|picker| {
                matches!(
                    picker.title.as_str(),
                    "Select model"
                        | "Model Configuration"
                        | "Loading thinking models"
                        | "Thinking: select model"
                )
            })
        {
            self.picker = None;
        }
    }
    fn reload_model_profiles(&mut self, args: &mut Cli) -> Result<()> {
        let previous = args.clone();
        args.reload_model_profiles()?;
        if previous.model_profiles.revision() == args.model_profiles.revision() {
            return Ok(());
        }
        let mut models = std::mem::take(&mut self.available_models);
        self.invalidate_model_catalog();
        if models.is_empty() {
            return Ok(());
        }
        models.retain(|reference| {
            let Some((provider, model)) =
                super::model_selection::qualified_model(reference, &previous.model_profiles)
            else {
                return false;
            };
            args.model_profiles.provider(provider.id()).as_ref() == Some(&provider)
                && !previous
                    .model_profiles
                    .has_model_definition(&provider, model)
                && previous.model_profiles.model_adapter(&provider, model)
                    == args.model_profiles.model_adapter(&provider, model)
                && [None, Some(model)].into_iter().all(|model| {
                    let endpoint = previous.model_endpoint_for(&provider, model);
                    endpoint == args.model_endpoint_for(&provider, model)
                        && previous.model_request_authorization(
                            &previous.model_profiles,
                            &provider,
                            endpoint,
                            model,
                        ) == args.model_request_authorization(
                            &args.model_profiles,
                            &provider,
                            endpoint,
                            model,
                        )
                })
        });
        // Configured IDs come from the new profiles. Keep discovery-only IDs
        // on their revalidated routes and include newly configured providers.
        for reference in super::model_selection::configured_model_references(args) {
            if !models.contains(&reference) {
                models.push(reference);
            }
        }
        self.available_models = models;
        Ok(())
    }
    fn streaming_tool_entries(&self) -> impl Iterator<Item = Entry> + '_ {
        self.streaming_tools.values().filter_map(|tool| {
            if tool.name == super::operation_models::TOOL {
                return None;
            }
            Some(Entry::Tool {
                id: String::new(),
                call_id: None,
                name: if tool.name.is_empty() {
                    "tool".into()
                } else {
                    tool.name.clone()
                },
                arguments: if tool.preview.is_object() {
                    tool.preview.to_string()
                } else {
                    "{}".into()
                },
                output: String::new(),
                failed: false,
                finished: false,
                parts: Vec::new(),
                numbered_diff: false,
                render_records: None,
                render_call_id: None,
                rendered: tool.rendered.clone(),
            })
        })
    }

    fn share_blocks_input(&self) -> bool {
        self.pending_share.is_some() && self.dialogs.is_empty() && self.local_editor.is_none()
    }

    fn take_share_response(
        &mut self,
        value: &Value,
    ) -> Option<(PendingShare, Option<sessions::ShareSnapshot>)> {
        if value["type"] != "response"
            || value["command"] != "get_share_context"
            || !self
                .pending_share
                .as_ref()
                .is_some_and(|pending| value["id"] == json!(pending.id))
        {
            return None;
        }
        let snapshot = (value["success"] == true)
            .then(|| serde_json::from_value(value["data"].clone()).ok())
            .flatten();
        Some((self.pending_share.take().expect("matching share"), snapshot))
    }

    fn dialog(&self) -> Option<&crate::ui::dialog::Dialog> {
        self.local_editor
            .as_ref()
            .map(|(_, dialog)| dialog)
            .or_else(|| self.dialogs.front())
    }
    fn dialog_mut(&mut self) -> Option<&mut crate::ui::dialog::Dialog> {
        if let Some((_, dialog)) = &mut self.local_editor {
            Some(dialog)
        } else {
            self.dialogs.front_mut()
        }
    }
    fn cancel_extension_dialog(&mut self, id: &Value) {
        self.dialogs.retain(|dialog| json!(dialog.id) != *id);
    }
    fn apply_extension_theme(
        &mut self,
        selection: super::extension_ui::PreparedTheme,
        args: &mut Cli,
        theme: &mut Theme,
    ) -> pi_rs::UiResponse {
        use super::extension_ui::PreparedTheme;
        let result = match selection {
            PreparedTheme::System => {
                save_extension_theme_name(args, "system".into()).map(|()| Theme::system())
            }
            PreparedTheme::Named { palette, path } => {
                save_extension_theme_name(args, palette.name.clone())
                    .map(|()| Theme::from_named_palette(palette, path.map(PathBuf::from)))
            }
            PreparedTheme::Palette { palette } => Theme::from_extension_palette(palette),
            PreparedTheme::Unavailable { error } => {
                // Pi falls back to the system palette on a named load failure.
                self.replace_extension_theme(theme, Theme::system());
                Err(Error::Config(error))
            }
        };
        pi_rs::UiResponse::ThemeChanged(match result {
            Ok(next) => {
                self.replace_extension_theme(theme, next);
                pi_rs::UiThemeChange {
                    success: true,
                    error: None,
                }
            }
            Err(error) => pi_rs::UiThemeChange {
                success: false,
                error: Some(error.to_string()),
            },
        })
    }

    fn replace_extension_theme(&mut self, theme: &mut Theme, next: Theme) {
        *theme = next;
        self.theme_refresh_requested = true;
        self.regular.redraw = true;
    }

    fn theme_worker_event(
        &mut self,
        active: &mut Worker,
        value: &Value,
        args: &mut Cli,
        theme: &mut Theme,
    ) -> Result<bool> {
        let id = || serde_json::from_value::<uuid::Uuid>(value["id"].clone());
        let (id, response) = match value["type"].as_str() {
            Some("extension_ui_theme_claim") => {
                let id = id()?;
                if !active.pending_theme_requests.remove(&id) || value["theme"].is_null() {
                    return Ok(true);
                }
                let response = if self.terminal_closed {
                    super::extension_ui::theme_unavailable()
                } else {
                    let selection = serde_json::from_value(value["theme"].clone())?;
                    self.apply_extension_theme(selection, args, theme)
                };
                (id, response)
            }
            Some("extension_ui_request") => match value["method"].as_str() {
                Some("setTheme") => {
                    let id = id()?;
                    active.pending_theme_requests.insert(id);
                    active.send(json!({"type":"extension_ui_theme_claim","id":id}))?;
                    return Ok(true);
                }
                Some("getActiveTheme") => (
                    id()?,
                    pi_rs::UiResponse::Theme(theme.clone().extension_palette()),
                ),
                Some("getTheme") if value["name"] == "system" => (
                    id()?,
                    pi_rs::UiResponse::Theme(Theme::system().extension_palette()),
                ),
                _ => return Ok(false),
            },
            Some("extension_ui_cancelled") => {
                return Ok(id().is_ok_and(|id| active.pending_theme_requests.remove(&id)));
            }
            _ => return Ok(false),
        };
        active.send(json!({"type":"extension_ui_response","id":id,"value":response}))?;
        Ok(true)
    }

    fn ui_request(&mut self, value: &Value) -> Result<Option<(uuid::Uuid, pi_rs::UiResponse)>> {
        let id: uuid::Uuid = serde_json::from_value(value["id"].clone())?;
        let request: pi_rs::UiRequest = serde_json::from_value(value.clone())?;
        request.validate().map_err(Error::Config)?;
        crate::ui::dialog::Dialog::validate_keys(&request)?;
        match request {
            pi_rs::UiRequest::Notify { message, .. } => self.append(&message),
            pi_rs::UiRequest::SetStatus { key, text } => {
                if text.is_some()
                    && !self.ui_status.contains_key(&key)
                    && self.ui_status.len() >= 64
                {
                    return Err(Error::Config("too many extension status entries".into()));
                }
                if let Some(text) = text {
                    self.ui_status.insert(key, text);
                } else {
                    self.ui_status.remove(&key);
                }
                self.footer_data.update_statuses(&self.ui_status);
            }
            pi_rs::UiRequest::SetAutocompleteCallback {
                key,
                extension,
                triggers,
            } => {
                let accepted = self.dynamic_autocomplete.register(key, extension, triggers);
                if accepted {
                    self.close_extension_completion();
                }
                return Ok(Some((id, pi_rs::UiResponse::Confirmed(accepted))));
            }
            pi_rs::UiRequest::SetAutocompleteProvider { key, provider } => {
                if let Some(index) = self
                    .autocomplete_providers
                    .iter()
                    .position(|(id, _)| *id == key)
                {
                    if let Some(provider) = provider {
                        self.autocomplete_providers[index].1 = provider;
                    } else {
                        self.autocomplete_providers.remove(index);
                    }
                } else if let Some(provider) = provider {
                    if self.autocomplete_providers.len() >= 32 {
                        return Ok(Some((id, pi_rs::UiResponse::Confirmed(false))));
                    }
                    self.autocomplete_providers.push((key, provider));
                }
                self.close_extension_completion();
                return Ok(Some((id, pi_rs::UiResponse::Cancelled)));
            }
            pi_rs::UiRequest::SetWidget {
                key,
                lines,
                placement,
            } => {
                if lines.is_some()
                    && !self.widgets.iter().any(|(existing, _, _)| existing == &key)
                    && self.widgets.len() >= 64
                {
                    return Err(Error::Config("too many extension widgets".into()));
                }
                self.widgets.retain(|(existing, _, _)| existing != &key);
                if let Some(lines) = lines {
                    self.widgets
                        .push((key, WidgetContent::Static(lines), placement));
                }
            }
            pi_rs::UiRequest::SetHeader { lines } => {
                if self.extension_chrome.dynamic[ChromeSection::Header.index()]
                    .take()
                    .is_some()
                    || self.extension_chrome.header != lines
                {
                    self.extension_chrome.header = lines;
                    self.regular.redraw = true;
                }
            }
            pi_rs::UiRequest::SetFooter { lines } => {
                self.extension_chrome.dynamic[ChromeSection::Footer.index()].take();
                self.footer_data.stop_branch_probe();
                self.extension_chrome.footer = lines;
            }
            pi_rs::UiRequest::SetWorkingMessage { message } => {
                self.extension_chrome.working.message = message;
            }
            pi_rs::UiRequest::SetWorkingVisible { visible } => {
                let working = &mut self.extension_chrome.working;
                let hidden = !visible;
                if working.hidden != hidden {
                    working.animation_started = None;
                    working.hidden = hidden;
                }
            }
            pi_rs::UiRequest::SetWorkingIndicator { options } => {
                self.extension_chrome.working.indicator = options;
                self.extension_chrome.working.animation_started = None;
            }
            pi_rs::UiRequest::SetHiddenThinkingLabel { label } => {
                if self.extension_chrome.hidden_thinking_label != label {
                    self.extension_chrome.hidden_thinking_label = label;
                    self.regular.redraw = true;
                    self.panel_press = None;
                }
            }
            pi_rs::UiRequest::SetTitle { mut title } => {
                title.retain(|character| !character.is_control());
                self.pending_terminal_title = Some(title);
            }
            pi_rs::UiRequest::PasteToEditor { text } => self.paste_editor_text(&text),
            pi_rs::UiRequest::SetEditorText { text } => {
                self.close_extension_completion();
                self.editor.replace(text);
            }
            pi_rs::UiRequest::SetEditorComponent { component } => {
                self.extension_chrome.editor = component
                    .map(crate::ui::editor::ExtensionEditor::new)
                    .transpose()?;
            }
            pi_rs::UiRequest::GetEditorComponent => {
                let response = self
                    .extension_chrome
                    .editor
                    .as_ref()
                    .map_or(pi_rs::UiResponse::Cancelled, |editor| {
                        pi_rs::UiResponse::EditorComponent(editor.component.clone())
                    });
                return Ok(Some((id, response)));
            }
            pi_rs::UiRequest::GetTheme { .. }
            | pi_rs::UiRequest::GetActiveTheme
            | pi_rs::UiRequest::SetTheme { .. } => {
                return Err(Error::Config(
                    "theme selection requires the terminal controller".into(),
                ));
            }
            pi_rs::UiRequest::GetEditorText => {
                return Ok(Some((
                    id,
                    pi_rs::UiResponse::Text(self.editor.text.clone()),
                )));
            }
            pi_rs::UiRequest::GetToolsExpanded => {
                return Ok(Some((id, pi_rs::UiResponse::Confirmed(self.expand_tools))));
            }
            pi_rs::UiRequest::SetToolsExpanded { expanded } => {
                if expanded != self.expand_tools {
                    self.set_expand_tools(expanded);
                    self.regular.redraw = true;
                }
            }
            request => {
                self.search = None;
                self.dialogs
                    .push_back(crate::ui::dialog::Dialog::new(id, request));
            }
        }
        Ok(None)
    }
    fn mount_chrome_renderer(&mut self, section: &ChromeSection, renderer: Option<uuid::Uuid>) {
        match section {
            ChromeSection::Header => self.extension_chrome.header = None,
            ChromeSection::Footer => {
                self.extension_chrome.footer = None;
                if renderer.is_none() {
                    self.footer_data.stop_branch_probe();
                }
            }
            ChromeSection::Widget(_) => unreachable!("widgets have keyed slots"),
        }
        self.extension_chrome.dynamic[section.index()] = renderer.map(DynamicChrome::new);
        self.regular.redraw |= *section == ChromeSection::Header;
    }

    fn prepare_chrome_render(&mut self, worker: &mut Worker, args: &Cli, theme: &Theme) -> bool {
        let footer_mounted = self.extension_chrome.dynamic[ChromeSection::Footer.index()].is_some();
        if footer_mounted {
            self.footer_data.refresh_branch(&args.workspace);
        }
        if self.extension_chrome.dynamic.iter().all(Option::is_none)
            && !self
                .widgets
                .iter()
                .any(|(_, content, _)| matches!(content, WidgetContent::Dynamic(_)))
        {
            return false;
        }
        let Ok((width, _)) = terminal::size() else {
            return false;
        };
        let data = footer_mounted.then(|| self.footer_data.snapshot(args));
        let mut changed = false;
        for section in ChromeSection::ALL {
            let index = section.index();
            // Keep the request slot across mounts until the old render has cancelled.
            if worker.pending_chrome_renders[index].is_some() {
                continue;
            }
            let footer = if section == ChromeSection::Footer {
                data
            } else {
                None
            };
            if let Some(chrome) = &mut self.extension_chrome.dynamic[index] {
                let had_rows = chrome.rows.is_some();
                if let Some((id, request)) = chrome.request(width.max(1), theme, footer) {
                    changed |= had_rows;
                    self.regular.redraw |= had_rows && section == ChromeSection::Header;
                    if worker.send(request).is_ok() {
                        worker.pending_chrome_renders[index] = Some(id);
                    } else {
                        chrome.pending = None;
                        chrome.attempted = None;
                    }
                }
            }
        }
        for (key, content, _) in &mut self.widgets {
            // A removed key can still be waiting for its render to finish cancelling.
            if worker.pending_widget_renders.len() >= 64 {
                break;
            }
            let WidgetContent::Dynamic(widget) = content else {
                continue;
            };
            if worker.pending_widget_renders.contains_key(key) {
                continue;
            }
            if let Some((id, request)) = widget.request_for(width.max(1), theme, None, Some(key)) {
                if worker.send(request).is_ok() {
                    worker.pending_widget_renders.insert(key.clone(), id);
                } else {
                    widget.pending = None;
                    widget.attempted = None;
                }
            }
        }
        changed
    }

    fn receive_chrome_event(
        &mut self,
        worker: &mut Worker,
        event: &Value,
        args: &Cli,
        theme: &Theme,
    ) -> bool {
        let Ok(section) = serde_json::from_value::<ChromeSection>(event["section"].clone()) else {
            return false;
        };
        if let ChromeSection::Widget(key) = section {
            let width = terminal::size().map_or(0, |(width, _)| width.max(1));
            return self.receive_widget_event(
                &mut worker.pending_widget_renders,
                key,
                event,
                width,
                theme,
            );
        }
        let index = section.index();
        let changed = match event["type"].as_str() {
            Some("chrome_renderer_changed") => {
                worker.chrome_renderers[index] =
                    serde_json::from_value(event["renderer"].clone()).ok();
                self.mount_chrome_renderer(&section, worker.chrome_renderers[index]);
                true
            }
            Some("chrome_renderer_invalidated") => self.extension_chrome.dynamic[index]
                .as_mut()
                .is_some_and(|chrome| {
                    event["renderer"] == json!(chrome.renderer) && chrome.invalidate()
                }),
            Some("chrome_rendered") => {
                if worker.pending_chrome_renders[index].is_none_or(|id| event["id"] != json!(id)) {
                    return false;
                }
                worker.pending_chrome_renders[index] = None;
                let Some(chrome) = &mut self.extension_chrome.dynamic[index] else {
                    return false;
                };
                let data = (section == ChromeSection::Footer).then(|| {
                    self.footer_data.refresh_branch(&args.workspace);
                    self.footer_data.snapshot(args)
                });
                let width = terminal::size().map_or(0, |(width, _)| width.max(1));
                chrome.receive(event, width, theme, data)
            }
            _ => false,
        };
        self.regular.redraw |= changed && section == ChromeSection::Header;
        changed
    }

    fn close_extension_completion(&mut self) -> bool {
        self.dynamic_autocomplete.invalidate();
        if self
            .picker
            .as_ref()
            .is_some_and(Picker::is_extension_completion)
        {
            self.picker = None;
            return true;
        }
        false
    }

    fn close_completion_menu(&mut self) {
        if self.picker.as_ref().is_some_and(Picker::is_completion) {
            self.picker = None;
        }
        self.dynamic_autocomplete.invalidate();
    }

    fn receive_widget_event(
        &mut self,
        pending: &mut std::collections::BTreeMap<String, uuid::Uuid>,
        key: String,
        event: &Value,
        width: u16,
        theme: &Theme,
    ) -> bool {
        let kind = event["type"].as_str();
        if kind == Some("chrome_renderer_changed") {
            self.widgets.retain(|(existing, _, _)| existing != &key);
            if let (Ok(renderer), Ok(placement)) = (
                serde_json::from_value(event["renderer"].clone()),
                serde_json::from_value(event["placement"].clone()),
            ) {
                self.widgets.push((
                    key,
                    WidgetContent::Dynamic(Box::new(DynamicChrome::new(renderer))),
                    placement,
                ));
            }
            return true;
        }
        if kind == Some("chrome_rendered") {
            if pending.get(&key).is_none_or(|id| event["id"] != json!(id)) {
                return false;
            }
            pending.remove(&key);
        }
        let Some((_, WidgetContent::Dynamic(widget), _)) = self
            .widgets
            .iter_mut()
            .find(|(existing, _, _)| existing == &key)
        else {
            return false;
        };
        match kind {
            Some("chrome_renderer_invalidated") => {
                if event["renderer"] == json!(widget.renderer) {
                    // Coalesce changes during a render into one follow-up request.
                    widget.widget_refresh = true;
                }
                false
            }
            Some("chrome_rendered") => widget.receive_widget(event, width, theme),
            _ => false,
        }
    }

    fn clear_extension_chrome(&mut self) -> bool {
        let callbacks_changed = self.dynamic_autocomplete.clear();
        let autocomplete_changed = !self.autocomplete_providers.is_empty() || callbacks_changed;
        self.autocomplete_providers.clear();
        self.close_extension_completion();
        let widget_count = self.widgets.len();
        self.widgets
            .retain(|(_, content, _)| matches!(content, WidgetContent::Static(_)));
        let widgets_changed = self.widgets.len() != widget_count;
        let static_header = self.extension_chrome.header.take().is_some();
        let header_changed = self.extension_chrome.dynamic[ChromeSection::Header.index()]
            .take()
            .is_some()
            || static_header;
        let dynamic_footer = self.extension_chrome.dynamic[ChromeSection::Footer.index()]
            .take()
            .is_some();
        self.footer_data.stop_branch_probe();
        let label_changed = self.extension_chrome.hidden_thinking_label.take().is_some();
        let editor_changed = self.extension_chrome.editor.take().is_some();
        self.regular.redraw |= header_changed || label_changed;
        if label_changed {
            self.panel_press = None;
        }
        let working = std::mem::take(&mut self.extension_chrome.working);
        self.extension_chrome.footer.take().is_some()
            || autocomplete_changed
            || dynamic_footer
            || widgets_changed
            || header_changed
            || label_changed
            || editor_changed
            || working.message.is_some()
            || working.hidden
            || working.indicator.is_some()
    }

    fn header_lines(
        &self,
        args: &Cli,
        theme: &Theme,
        width: usize,
        max: usize,
        fullscreen: bool,
    ) -> Vec<Line> {
        if let Some(lines) = &self.extension_chrome.header {
            return crate::ui::render::component_lines_bounded(lines, theme, width, max.min(16));
        }
        if let Some(rows) = self.extension_chrome.dynamic[ChromeSection::Header.index()]
            .as_ref()
            .filter(|header| {
                u16::try_from(width).is_ok_and(|width| header.was_requested(width, theme, None))
            })
            .and_then(|header| header.rows.as_ref())
        {
            return crate::ui::render::extension_rows_bounded(rows, theme, width, max.min(16));
        }
        if !show_startup_header(args) {
            return Vec::new();
        }
        let version = env!("CARGO_PKG_VERSION");
        let title = if fullscreen {
            format!(
                "pi v{version} · {} · /help",
                self.session_name.as_deref().unwrap_or("new session")
            )
        } else {
            format!("pi v{version} · /help")
        };
        vec![Line::themed(&title, theme, "accent")]
    }

    fn footer_lines(
        &self,
        args: &Cli,
        theme: &Theme,
        width: usize,
        max: usize,
        fullscreen: bool,
    ) -> Vec<Line> {
        if let Some(lines) = &self.extension_chrome.footer {
            return crate::ui::render::component_lines_bounded(lines, theme, width, max.min(16));
        }
        if let Some(rows) = self.extension_chrome.dynamic[ChromeSection::Footer.index()]
            .as_ref()
            .filter(|footer| {
                u16::try_from(width).is_ok_and(|width| {
                    footer.was_requested(width, theme, Some(self.footer_data.current()))
                })
            })
            .and_then(|footer| footer.rows.as_ref())
        {
            return crate::ui::render::extension_rows_bounded(rows, theme, width, max.min(16));
        }
        let model = self.model_display(args);
        let mut totals = format!("{} tokens", self.tokens);
        if self.usage_cost > 0.0 {
            let cost = format!(" · ${:.3}", self.usage_cost);
            if fullscreen || text_width(&format!("↑↓ {totals}{cost} · {model}")) <= width {
                totals.push_str(&cost);
            }
        }
        let usage = if fullscreen {
            let model_width = text_width(&model);
            let usage = clip(
                &format!("↑↓ 確定 {totals}"),
                width.saturating_sub(model_width + 1),
            );
            let padding = width.saturating_sub(text_width(&usage) + model_width);
            format!("{usage}{}{model}", " ".repeat(padding))
        } else {
            format!("↑↓ {totals} · {model}")
        };
        vec![
            Line::themed(&args.workspace.display().to_string(), theme, "dim"),
            Line::themed(&usage, theme, "dim"),
        ]
    }

    fn widget_lines(
        &self,
        theme: &Theme,
        width: usize,
        placement: pi_rs::WidgetPlacement,
    ) -> Vec<Line> {
        self.widgets
            .iter()
            .filter(|(_, _, location)| *location == placement)
            .flat_map(|(_, content, _)| match content {
                WidgetContent::Static(lines) => lines
                    .iter()
                    .take(10)
                    .map(String::as_str)
                    .chain((lines.len() > 10).then_some("... (widget truncated)"))
                    .flat_map(|text| {
                        Entry::Notice(text.to_owned()).render(
                            theme,
                            width,
                            false,
                            true,
                            TranscriptOptions::default(),
                        )
                    })
                    .collect(),
                WidgetContent::Dynamic(widget) => widget
                    .rows
                    .as_ref()
                    .filter(|_| {
                        widget
                            .widget_rendered_for
                            .as_ref()
                            .is_some_and(|(columns, palette)| {
                                usize::from(*columns) == width && palette == theme
                            })
                    })
                    .map_or_else(Vec::new, |rows| {
                        crate::ui::render::extension_rows_bounded(rows, theme, width, 16)
                    }),
            })
            .collect()
    }
    fn extension_status(&self) -> String {
        if self.ui_status.is_empty() {
            String::new()
        } else {
            format!(
                "{} · ",
                self.ui_status
                    .values()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(" · ")
            )
        }
    }
    fn working_phase(&self) -> &'static str {
        if self.durable_retry_deadline_ms.is_some() {
            return "再試行待ち";
        }
        match (
            self.tree_navigation.map(|(_, summarize)| summarize),
            self.phase,
        ) {
            (Some(true), Some("再試行待ち")) => "要約の再試行待ち",
            (Some(true), _) => "Summarizing branch",
            (Some(false), _) => "Switching branch",
            (None, Some(phase)) => phase,
            (None, None) if self.shell_running => "コマンド実行中",
            _ => "処理中",
        }
    }

    fn shows_agent_working_status(&self) -> bool {
        !self.shell_running
            && self.tree_navigation.is_none()
            && !self.summarizing
            && self.durable_retry_deadline_ms.is_none()
            && self.phase != Some("再試行待ち")
    }

    fn sync_working_animation(&mut self, busy: bool, now: Instant) {
        let agent = self.shows_agent_working_status();
        let working = &mut self.extension_chrome.working;
        if busy && agent && !working.hidden && working.indicator.is_some() {
            working.animation_started.get_or_insert(now);
        } else {
            working.animation_started = None;
        }
    }

    fn durable_retry_seconds(&self) -> Option<u128> {
        let deadline = self.durable_retry_deadline_ms?;
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        Some(u128::from(deadline).saturating_sub(now_ms).div_ceil(1_000))
    }

    fn working_status(
        &self,
        busy: bool,
        fullscreen: bool,
        now: Instant,
        width: usize,
        interrupt: Option<crossterm::event::KeyEvent>,
    ) -> String {
        if !busy {
            return String::new();
        }
        let started = self.request_started.unwrap_or(now);
        let elapsed = now.saturating_duration_since(started);
        let working = &self.extension_chrome.working;
        let agent = self.shows_agent_working_status();
        if agent && working.hidden {
            return String::new();
        }
        let message = if agent {
            working
                .message
                .as_deref()
                .unwrap_or_else(|| self.working_phase())
        } else {
            self.working_phase()
        };
        let frame = if agent && working.indicator.is_some() {
            working.frame(now)
        } else if fullscreen {
            WORKING_FRAMES[(elapsed.as_millis() / 100 % WORKING_FRAMES.len() as u128) as usize]
        } else {
            ""
        };
        let separator = if frame.is_empty() { "" } else { " " };
        let mut label = format!("{frame}{separator}{message}");
        let mut suffix = if let Some(seconds) = self.durable_retry_seconds() {
            format!("{seconds}s ")
        } else {
            format!("{:.1}s ", elapsed.as_secs_f32())
        };
        if let Some(key) = interrupt {
            use std::fmt::Write;
            let label = crate::ui::keys::binding_hint(Some(key));
            let _ = write!(suffix, "· {label}で取消 ");
        }
        if agent && (working.message.is_some() || working.indicator.is_some()) {
            let suffix_width = text_width(&suffix);
            if suffix_width > width {
                return String::new();
            }
            let mut columns = width.saturating_sub(suffix_width + 1);
            if columns == 0 {
                return suffix;
            }
            if let Some((overflow, _)) = label.grapheme_indices(true).find(|(_, grapheme)| {
                let size = grapheme_width(grapheme);
                if size > columns {
                    return true;
                }
                columns -= size;
                false
            }) {
                label.truncate(overflow);
            }
            if label.is_empty() {
                return suffix;
            }
        }
        format!("{label} {suffix}")
    }

    fn draft_key_action<'a>(
        keys: &'a Keys,
        editor: Option<&crate::ui::editor::ExtensionEditor>,
        empty: bool,
        key: KeyEvent,
    ) -> &'a str {
        let default = keys.action(key, empty).unwrap_or("");
        editor.map_or(default, |editor| editor.action(key, default))
    }

    fn draft_receives_interrupt(&self, args: &Cli, keys: &Keys, key: KeyEvent) -> bool {
        // These states handle input before draft dispatch.
        if self.picker.is_some()
            || self.dialog().is_some()
            || self.share_blocks_input()
            || self.remote_task.is_some()
        {
            return false;
        }
        if args.tui_mode != Some(TuiMode::Regular)
            && (self.search.is_some()
                || keys.matches("tui.altScreen.search", key)
                || keys.viewport_action(key).is_some())
        {
            return false;
        }
        if self.keyboard_selection_text(args, keys, key).is_some() {
            return false;
        }
        Self::draft_key_action(
            keys,
            self.extension_chrome.editor.as_ref(),
            self.editor.text.is_empty() && self.draft_images.is_empty(),
            key,
        ) == "app.interrupt"
    }

    fn border_status(
        &self,
        args: &Cli,
        busy: bool,
        now: Instant,
        width: usize,
        keys: &Keys,
    ) -> String {
        let fullscreen = args.tui_mode != Some(TuiMode::Regular);
        let mut other = self.draft_status();
        other.push_str(&self.extension_status());
        if fullscreen && let Some((message, _)) = &self.flash {
            other.push_str(message);
            other.push(' ');
        }
        let remaining = width.saturating_sub(text_width(&other));
        let working = self.working_status(
            busy,
            fullscreen,
            now,
            remaining,
            keys.interrupt_binding(|key| self.draft_receives_interrupt(args, keys, key)),
        );
        format!("{working}{other}")
    }

    fn input_border(&self, status: &str, width: usize, theme: &Theme) -> Line {
        let rule = "─".repeat(width.saturating_sub(text_width(status)));
        if self.durable_retry_deadline_ms.is_none() {
            return Line::themed(&format!("{status}{rule}"), theme, "border");
        }
        let mut line = Line::themed(status, theme, "warning");
        line.spans
            .extend(Line::themed(&rule, theme, "border").spans);
        line
    }

    fn status_refresh_wait(
        &self,
        now: Instant,
        last_frame: Instant,
        frame_interval: Duration,
    ) -> Duration {
        let elapsed = now.saturating_duration_since(last_frame);
        let normal = Duration::from_millis(100).saturating_sub(elapsed);
        self.extension_chrome
            .working
            .next_frame_wait(now, last_frame)
            .map_or(normal, |wait| {
                normal.min(wait.max(frame_interval.saturating_sub(elapsed)))
            })
    }

    fn draft_status(&self) -> String {
        if let Some(task) = &self.remote_task {
            format!(
                "{} {:.1}s · Esc cancels · ",
                task.status,
                task.started.elapsed().as_secs_f32()
            )
        } else if self.pending_share.is_some() {
            "Preparing share · Esc cancels · ".into()
        } else if self.clipboard.is_some() {
            "Reading clipboard · ".into()
        } else if !self.draft_images.is_empty() {
            format!("{} image(s) attached · ", self.draft_images.len())
        } else {
            String::new()
        }
    }
    fn draft_message(&self, content: &str) -> pi_rs::QueuedMessage {
        pi_rs::QueuedMessage {
            input: pi_rs::QueuedInput {
                id: uuid::Uuid::nil(),
                kind: pi_rs::InputKind::FollowUp,
                content: content.into(),
            },
            images: self.draft_images.clone(),
        }
    }
    fn prepare_editor_paste(&mut self) {
        if self.picker.as_ref().is_some_and(Picker::is_completion) {
            self.picker = None;
        }
        self.history_index = None;
    }

    fn paste_editor_text(&mut self, text: &str) {
        self.prepare_editor_paste();
        self.editor.paste(text);
    }

    fn paste_clipboard(&mut self, args: &Cli) {
        if self.clipboard.is_some() {
            return;
        }
        let (sender, receiver) = std::sync::mpsc::channel();
        self.clipboard = Some(receiver);
        let auto_resize = args.settings.resize_model_images();
        let profile = self.accepted_model(args).model_image_resize();
        std::thread::spawn(move || {
            let _ = sender.send(super::clipboard::read(auto_resize, profile));
        });
    }
    fn poll_clipboard(&mut self) -> bool {
        let Some(receiver) = self.clipboard.take() else {
            return false;
        };
        let result = match receiver.try_recv() {
            Ok(result) => result,
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                self.clipboard = Some(receiver);
                return false;
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                Err(Error::Config("clipboard reader stopped".into()))
            }
        };
        match result {
            Ok(super::clipboard::Content::Text(text)) => self.paste_editor_text(&text),
            Ok(super::clipboard::Content::Files(paths)) => {
                match super::clipboard::file_text(
                    &paths,
                    self.editor.text.trim_start().starts_with('!'),
                ) {
                    Ok(text) => {
                        let (before, after) = self.editor.visible_neighbors();
                        let leading = if before.is_some_and(|value| !value.is_whitespace()) {
                            " "
                        } else {
                            ""
                        };
                        let trailing = if after.is_some_and(|value| !value.is_whitespace()) {
                            " "
                        } else {
                            ""
                        };
                        self.prepare_editor_paste();
                        self.editor.insert(&format!("{leading}{text}{trailing}"));
                    }
                    Err(error) => self.append(&error.to_string()),
                }
            }
            Ok(super::clipboard::Content::Image(image)) => {
                self.draft_images.push(image);
                if let Err(error) = self.draft_message(&self.editor.text).validate() {
                    self.draft_images.pop();
                    self.append(&error.to_string());
                }
            }
            Err(error) => self.append(&error.to_string()),
        }
        true
    }
    fn append(&mut self, text: &str) {
        self.append_entry(Entry::Notice(plain_notice_text(text)));
    }
    fn show_status(&mut self, mode: Option<TuiMode>, status: String) {
        if (mode != Some(TuiMode::Regular) || self.regular.committed < self.lines.len())
            && let Some(Entry::Status(previous)) = self.lines.last_mut()
        {
            *previous = status;
        } else {
            self.append_entry(Entry::Status(status));
        }
    }

    fn append_entry(&mut self, entry: Entry) {
        self.lines.push(entry);
        let ordinary = self.lines.len() - self.custom_entry_count;
        let excess = ordinary.saturating_sub(4000);
        if excess == 0 {
            return;
        }
        let removed = if self.custom_entry_count == 0 {
            excess
        } else {
            self.lines
                .iter()
                .enumerate()
                .filter(|(_, entry)| !matches!(entry, Entry::CustomRecord { .. }))
                .nth(excess - 1)
                .expect("ordinary transcript entries")
                .0
                + 1
        };
        for entry in self.lines.drain(..removed) {
            match entry {
                Entry::CustomRecord { id, .. } => {
                    self.custom_entry_count -= 1;
                    self.custom_render_attempted.remove(&id);
                }
                Entry::CustomMessage { id, .. } => {
                    self.custom_render_attempted.remove(&id);
                }
                _ => {}
            }
        }
        self.regular.committed = self.regular.committed.saturating_sub(removed);
        self.regular.live_cache_warm = self.regular.live_cache_warm.and_then(|index| index.checked_sub(removed));
    }

    fn show_custom_entry(&mut self, id: u64, entry: &pi_rs::CustomEntry) {
        // Keep metadata-only placeholders out of the ordinary transcript limit
        // while waiting for extensions to finish their startup discovery.
        if self.custom_entry_count == 4000 {
            let oldest = self
                .lines
                .iter()
                .position(|line| {
                    matches!(line, Entry::CustomRecord { presentation, .. }
                        if *presentation != CustomEntryPresentation::Included)
                })
                .or_else(|| {
                    self.lines
                        .iter()
                        .position(|line| matches!(line, Entry::CustomRecord { .. }))
                })
                .expect("retained custom entry");
            let Entry::CustomRecord { id, rendered, .. } = self.lines.remove(oldest) else {
                unreachable!("custom entry position")
            };
            self.custom_render_attempted.remove(&id);
            if oldest < self.regular.committed {
                self.regular.committed -= 1;
                self.regular.redraw |= rendered.is_some();
            }
        } else {
            self.custom_entry_count += 1;
        }
        self.lines.push(Entry::CustomRecord {
            id,
            custom_type: entry.custom_type.clone(),
            presentation: CustomEntryPresentation::Pending,
            rendered: None,
        });
    }

    fn maybe_warn_about_anthropic_subscription(&mut self, args: &Cli) {
        if self.anthropic_subscription_warning_shown
            || !args.settings.warn_anthropic_extra_usage()
            || args.provider != Provider::Anthropic
            || args
                .model_profiles
                .model_adapter(&args.provider, &args.model)
                != super::providers::Adapter::Anthropic
        {
            return;
        }
        let endpoint = args.model_endpoint_for(&args.provider, Some(&args.model));
        if endpoint != Provider::Anthropic.default_endpoint() {
            return;
        }
        let credential = args.model_credential_for(&args.provider, endpoint);
        let uses_subscription = match credential {
            Some(super::model_auth::Credential::AnthropicOAuth) => true,
            Some(credential) => credential
                .literal()
                .is_some_and(|token| token.starts_with("sk-ant-oat")),
            None => false,
        };
        if uses_subscription {
            self.anthropic_subscription_warning_shown = true;
            self.append_entry(Entry::Warning(
                "Anthropic subscription auth is active. Requests may use paid extra usage. Manage extra usage at https://claude.ai/settings/usage. Disable this warning in /settings.".into(),
            ));
        }
    }

    fn show_custom_message(
        &mut self,
        id: u64,
        restored: Option<&pi_rs::Record>,
        message: &pi_rs::CustomMessage,
    ) {
        if !message.display {
            return;
        }
        let mut text = Vec::new();
        let mut images = Vec::new();
        match &message.content {
            pi_rs::ContextContent::Text(value) => text.push(value.as_str()),
            pi_rs::ContextContent::Blocks(blocks) => {
                for block in blocks {
                    match block {
                        pi_rs::ContentBlock::Text { text: value, .. } => text.push(value.as_str()),
                        pi_rs::ContentBlock::Image { data, mime_type } if !data.is_empty() => {
                            images.push(InlineAttachment::new(pi_rs::ImageContent {
                                data: data.clone(),
                                mime_type: mime_type.clone(),
                            }))
                        }
                        _ => {}
                    }
                }
            }
        }
        let text = text.join("\n");
        self.append_entry(Entry::CustomMessage {
            id,
            rendered: None,
            custom_type: message.custom_type.clone(),
            text: match restored {
                Some(record) => TranscriptMarkdown::from_record(text, record),
                None => text.into(),
            },
            images,
        });
    }
    fn refresh_transcript_extension_renderers(&mut self) -> bool {
        self.custom_render_pending = None;
        for line in &mut self.lines {
            if let Entry::CustomRecord { presentation, .. } = line {
                *presentation = CustomEntryPresentation::Pending;
            }
        }
        self.invalidate_custom_message_renderings()
    }

    fn invalidate_tool_renderings(&mut self) -> bool {
        self.tool_render_cursor = None;
        self.tool_preview_cursor = None;
        self.tool_render_attempted.clear();
        self.tool_render_retry.clear();
        let mut changed = false;
        for (index, entry) in self.lines.iter_mut().enumerate() {
            if let Entry::Tool { rendered, .. } = entry
                && rendered.take().is_some()
            {
                self.regular.redraw |= index < self.regular.committed;
                changed = true;
            }
        }
        for tool in self.streaming_tools.values_mut() {
            tool.attempted = None;
            changed |= tool.rendered.take().is_some();
        }
        changed
    }

    fn prepare_tool_render(&mut self, worker: &mut Worker, args: &Cli) -> bool {
        if !worker.tool_rendering {
            return false;
        }
        let options = super::backend::ToolRenderOptions {
            expanded: self.expand_tools,
            show_images: self.graphics.enabled() && args.settings.show_terminal_images(),
            output_pad: args.settings.output_padding(),
            expand_key: self
                .expand_key
                .map(|key| crate::ui::keys::binding_hint(Some(key))),
            width: crossterm::terminal::size()
                .ok()
                .map(|(width, _)| usize::from(width)),
        };
        let changed = if self.tool_render_options.as_ref() == Some(&options) {
            false
        } else {
            self.tool_render_options = Some(options.clone());
            self.invalidate_tool_renderings()
        };
        if self.tool_render_pending.is_some() || self.tool_preview_pending.is_some() {
            return changed;
        }
        let preview = self
            .streaming_tools
            .iter()
            .filter(|(_, tool)| {
                !tool.id.is_empty()
                    && !tool.name.is_empty()
                    && tool.name != super::operation_models::TOOL
                    && tool.has_argument_fragment
                    && tool.attempted != Some(tool.revision)
            })
            .min_by_key(|&(&index, _)| {
                (
                    self.tool_preview_cursor
                        .is_some_and(|cursor| index >= cursor),
                    std::cmp::Reverse(index),
                )
            })
            .map(|(&index, _)| index);
        if let Some(index) = preview {
            self.tool_preview_cursor = Some(index);
            let tool = self
                .streaming_tools
                .get_mut(&index)
                .expect("selected tool preview");
            tool.attempted = Some(tool.revision);
            let request = uuid::Uuid::new_v4();
            if worker
                .send(json!({
                    "type":"render_tool_preview","id":request,"tool_name":tool.name,
                    "tool_call_id":tool.id,"args":tool.preview,"options":options,
                }))
                .is_ok()
            {
                self.tool_preview_pending = Some(PendingToolPreview {
                    request,
                    index,
                    generation: tool.generation,
                    tool_name: tool.name.clone(),
                    tool_call_id: tool.id.clone(),
                    options,
                });
            }
            return changed;
        }
        if let Some((index, operation, records)) = self.next_journal_tool_render() {
            self.tool_render_cursor = Some(index);
            self.tool_render_attempted
                .insert(operation.clone(), records);
            let retried = self.tool_render_retry.remove(&operation) == Some(records);
            let request = uuid::Uuid::new_v4();
            if worker
                .send(json!({
                    "type":"render_tool","id":request,"operation":operation,
                    "records":records,"options":options,
                    "partial":self.partial_tool_results.get(&operation),
                }))
                .is_ok()
            {
                self.tool_render_pending = Some(PendingToolRender {
                    request,
                    operation,
                    records,
                    retried,
                });
            }
        }
        changed
    }

    fn next_journal_tool_render(
        &self,
    ) -> Option<(usize, String, super::backend::ToolRenderRecords)> {
        let len = self.lines.len();
        let cursor = self.tool_render_cursor.unwrap_or(len).min(len);
        self.lines
            .iter()
            .enumerate()
            .filter_map(|(index, entry)| match entry {
                Entry::Tool {
                    id,
                    render_records: Some(records),
                    ..
                } if self.tool_render_attempted.get(id) != Some(records) => {
                    Some((index, id, *records))
                }
                _ => None,
            })
            .min_by_key(|&(index, _, records)| {
                let distance = if index < cursor {
                    cursor - index - 1
                } else {
                    len - (index - cursor) - 1
                };
                (records.result.is_some(), distance)
            })
            .map(|(index, id, records)| (index, id.clone(), records))
    }

    fn receive_tool_render(&mut self, event: Value) -> bool {
        if self.tool_preview_pending.as_ref().is_some_and(|pending| {
            event["id"].as_str().and_then(|id| id.parse().ok()) == Some(pending.request)
        }) {
            let pending = self
                .tool_preview_pending
                .take()
                .expect("matching tool preview");
            let Some(tool) = self.streaming_tools.get_mut(&pending.index) else {
                return false;
            };
            if tool.generation != pending.generation
                || tool.name != pending.tool_name
                || tool.id != pending.tool_call_id
                || self.tool_render_options.as_ref() != Some(&pending.options)
            {
                return false;
            }
            if event["available"] == false {
                return tool.rendered.take().is_some();
            }
            let Ok(rendering) =
                serde_json::from_value::<pi_rs::RenderedTool>(event["rendered"].clone())
            else {
                return false;
            };
            tool.rendered = Some(std::sync::Arc::new(rendering));
            return true;
        }
        if !self.tool_render_pending.as_ref().is_some_and(|pending| {
            event["id"].as_str().and_then(|id| id.parse().ok()) == Some(pending.request)
        }) {
            return false;
        }
        let pending = self
            .tool_render_pending
            .take()
            .expect("matching tool render");
        if self.tool_render_attempted.get(&pending.operation) != Some(&pending.records) {
            return false;
        }
        let Some((index, current_records, rendered)) = self
            .lines
            .iter_mut()
            .enumerate()
            .rev()
            .find_map(|(index, entry)| match entry {
                Entry::Tool {
                    id,
                    render_records: Some(records),
                    rendered,
                    ..
                } if id == &pending.operation
                    && (records == &pending.records
                        || (pending.records.progress != 0
                            && records.result.is_none()
                            && records.progress > pending.records.progress
                            && records.started == pending.records.started
                            && records.invocation == pending.records.invocation
                            && records.authorized_edit == pending.records.authorized_edit)) =>
                {
                    Some((index, *records, rendered))
                }
                _ => None,
            })
        else {
            return false;
        };
        if event["rendered"].is_null() {
            if event["available"] == false && rendered.take().is_some() {
                if index < self.regular.committed {
                    self.regular.redraw = true;
                }
                return true;
            }
            if event["available"].is_null()
                && !pending.retried
                && current_records == pending.records
            {
                self.tool_render_attempted.remove(&pending.operation);
                self.tool_render_retry
                    .insert(pending.operation, pending.records);
            }
            return false;
        }
        let Ok(rendering) =
            serde_json::from_value::<pi_rs::RenderedTool>(event["rendered"].clone())
        else {
            return false;
        };
        *rendered = Some(std::sync::Arc::new(rendering));
        if index < self.regular.committed {
            self.custom_render_redraw_at
                .get_or_insert_with(|| Instant::now() + Duration::from_millis(40));
        }
        true
    }

    fn track_tool_render(&mut self, operation: &str, record: u64, started: bool) {
        if !started {
            self.partial_tool_results.remove(operation);
        }
        for (index, entry) in self.lines.iter_mut().enumerate().rev() {
            let Entry::Tool {
                id,
                render_records: Some(records),
                rendered,
                ..
            } = entry
            else {
                continue;
            };
            if id != operation {
                continue;
            }
            if started {
                records.started = Some(record);
            } else {
                records.result = Some(record);
            }
            if rendered.take().is_some() && index < self.regular.committed {
                self.regular.redraw = true;
            }
            break;
        }
    }

    fn clear_streaming_markdown_cache(&mut self) {
        self.assistant_markdown_cache.get_mut().clear();
        self.thinking_markdown_cache.get_mut().clear();
    }

    fn clear_markdown_renderings(&mut self) -> bool {
        self.clear_streaming_markdown_cache();
        self.markdown_pending = None;
        let assistant = self.markdown_assistant.take();
        let thinking = self.markdown_thinking.take();
        let mut changed = assistant.is_some() || thinking.is_some();
        for (index, entry) in self.lines.iter_mut().enumerate() {
            if let Some(markdown) = entry.markdown_mut()
                && let Some((_, Some(_))) = markdown.rendering.take()
            {
                self.regular.redraw |= index < self.regular.committed;
                changed = true;
            }
        }
        changed
    }

    fn prepare_markdown_transform(&mut self, worker: &mut Worker, args: &Cli) {
        if !(worker.markdown_transformers || worker.custom_markdown_transformers)
            || self.markdown_pending.is_some()
        {
            return;
        }
        let Ok((columns, _)) = terminal::size() else {
            return;
        };
        let columns = usize::from(columns.max(1));
        let body_width = columns.saturating_sub(usize::from(
            args.tui_mode != Some(TuiMode::Regular)
                && args.settings.string("fullscreenScrollbar") == Some("always")
                && columns > 1,
        ));
        let width = body_width - 2 * args.settings.output_padding().min((body_width - 1) / 2);
        let custom_message_renderers = worker
            .custom_markdown_transformers
            .then_some(&worker.message_renderer_types);
        let Some((target, context, original)) = self.markdown_candidate(
            width,
            worker.markdown_transformers,
            custom_message_renderers,
        ) else {
            return;
        };
        let markdown = markdown_input(&original, context.message_type).expect("Markdown candidate");
        let request = uuid::Uuid::new_v4();
        if worker
            .send(json!({
                "type": "transform_transcript_markdown",
                "id": request,
                "markdown": markdown,
                "context": context,
            }))
            .is_ok()
        {
            self.markdown_pending = Some(MarkdownPending {
                request,
                target,
                context,
                original,
            });
        }
    }

    fn markdown_candidate(
        &self,
        width: usize,
        normal: bool,
        custom_message_renderers: Option<&BTreeSet<String>>,
    ) -> Option<(MarkdownTarget, TranscriptMarkdownContext, String)> {
        use TranscriptMarkdownKind::{Assistant, AssistantThinking};

        for (target, kind, original, cached, visible) in [
            (
                MarkdownTarget::StreamingAssistant,
                Assistant,
                &self.streaming,
                &self.markdown_assistant,
                true,
            ),
            (
                MarkdownTarget::StreamingThinking,
                AssistantThinking,
                &self.thinking,
                &self.markdown_thinking,
                self.thinking_expanded.unwrap_or(!self.hide_thinking),
            ),
        ] {
            if normal
                && visible
                && markdown_input(original, kind).is_some()
                && !cached
                    .as_ref()
                    .is_some_and(|cached| cached.original == *original && cached.attempted(width))
            {
                return Some((
                    target,
                    TranscriptMarkdownContext {
                        message_type: kind,
                        available_width: width,
                        is_streaming: true,
                        message_id: None,
                        timestamp: None,
                    },
                    original.clone(),
                ));
            }
        }

        self.lines
            .iter()
            .enumerate()
            .rev()
            .find_map(|(index, entry)| {
                let (kind, markdown) = entry.markdown(!self.hide_thinking)?;
                if let Entry::CustomMessage {
                    id, custom_type, ..
                } = entry
                {
                    // A typed renderer gets the first chance to present this message.
                    if custom_message_renderers?.contains(custom_type)
                        && (!self.custom_render_attempted.contains(id)
                            || self
                                .custom_render_pending
                                .as_ref()
                                .is_some_and(|p| p.record == *id))
                    {
                        return None;
                    }
                } else if !normal {
                    return None;
                }
                if markdown.attempted(width) {
                    return None;
                }
                markdown_input(&markdown.original, kind)?;
                Some((
                    MarkdownTarget::Recorded {
                        index,
                        record_id: markdown_record_id(entry, markdown),
                    },
                    TranscriptMarkdownContext {
                        message_type: kind,
                        available_width: width,
                        is_streaming: false,
                        message_id: markdown.record.as_ref().map(|(id, _)| *id),
                        timestamp: markdown
                            .record
                            .as_ref()
                            .and_then(|(_, timestamp)| timestamp.clone()),
                    },
                    markdown.original.clone(),
                ))
            })
    }

    fn receive_markdown_transform(&mut self, event: &Value) -> bool {
        if self
            .markdown_pending
            .as_ref()
            .is_none_or(|pending| event["id"] != json!(pending.request))
        {
            return false;
        }
        let pending = self
            .markdown_pending
            .take()
            .expect("matching Markdown request");
        if event["retry"] == true {
            return false;
        }
        let replacement = event["transformed"].as_str().map(str::to_owned);
        let changed = replacement.is_some();
        let rendering = Some((pending.context.available_width, replacement));
        match pending.target {
            MarkdownTarget::Recorded { index, record_id } => {
                let Some(entry) = self.lines.get_mut(index) else {
                    return false;
                };
                if entry
                    .markdown(!self.hide_thinking)
                    .is_none_or(|(role, markdown)| {
                        role != pending.context.message_type
                            || markdown.original != pending.original
                            || markdown_record_id(entry, markdown) != record_id
                    })
                {
                    return false;
                }
                entry
                    .markdown_mut()
                    .expect("matching Markdown entry")
                    .rendering = rendering;
                if changed && index < self.regular.committed {
                    self.custom_render_redraw_at
                        .get_or_insert_with(|| Instant::now() + Duration::from_millis(150));
                }
            }
            MarkdownTarget::StreamingAssistant if self.streaming == pending.original => {
                self.markdown_assistant = Some(TranscriptMarkdown {
                    rendering,
                    ..pending.original.into()
                });
            }
            MarkdownTarget::StreamingThinking if self.thinking == pending.original => {
                self.markdown_thinking = Some(TranscriptMarkdown {
                    rendering,
                    ..pending.original.into()
                });
            }
            _ => return false,
        }
        changed
    }

    fn streaming_markdown(&self, thinking: bool) -> TranscriptMarkdown {
        let (text, cached) = if thinking {
            (&self.thinking, &self.markdown_thinking)
        } else {
            (&self.streaming, &self.markdown_assistant)
        };
        cached
            .as_ref()
            .filter(|cached| cached.original == *text)
            .cloned()
            .unwrap_or_else(|| text.clone().into())
    }

    fn render_live_markdown(
        &self,
        args: &Cli,
        theme: &Theme,
        width: usize,
        thinking: bool,
    ) -> Vec<Line> {
        let text = self.streaming_markdown(thinking);
        let (entry, cache) = if thinking {
            (
                Entry::Thinking {
                    text,
                    expanded: self.thinking_expanded,
                },
                &self.thinking_markdown_cache,
            )
        } else {
            (Entry::Assistant(text), &self.assistant_markdown_cache)
        };
        entry.render_streaming(
            theme,
            width,
            !self.hide_thinking,
            self.transcript_options(args, true),
            &mut cache.borrow_mut(),
        )
    }

    fn set_shell_progress_notice(tool_name: &str, update: &Value, parts: &mut Vec<ToolPart>) {
        if !matches!(tool_name, "bash" | "powershell") {
            return;
        }
        parts.retain(|part| !matches!(part, ToolPart::TruncationNotice(_)));
        if let Some(notice) = pi_rs_workbench::shell_progress_notice(&update["details"]) {
            parts.push(ToolPart::TruncationNotice(
                crate::ui::render::strip_shell_ansi(&notice),
            ));
        }
    }

    fn render_tool_progress(&mut self, event: &Value) -> bool {
        let (Some(call_id), Some(name)) =
            (event["toolCallId"].as_str(), event["toolName"].as_str())
        else {
            return false;
        };
        let mut matches = self.lines.iter_mut().rev().filter(|entry| {
            matches!(entry, Entry::Tool {
                name: tool_name, render_call_id: Some(id), render_records: Some(records), ..
            } if tool_name == name && id == call_id && records.started.is_some() && records.result.is_none())
        });
        let Some(Entry::Tool {
            id,
            render_records: Some(records),
            output,
            parts,
            ..
        }) = matches.next()
        else {
            return false;
        };
        if matches.next().is_some() {
            return true;
        }
        let update = &event["partialResult"];
        let Some(blocks) = update["content"].as_array() else {
            return true;
        };
        *output = crate::ui::render::strip_shell_ansi(&display_tool_blocks(blocks, false));
        *parts = tool_result_parts(blocks, false);
        Self::set_shell_progress_notice(name, update, parts);
        if name == "codemode"
            && let Some(text) = codemode_progress_text(&update["details"])
        {
            output.clone_from(&text);
            parts.push(ToolPart::Text(text));
        }
        records.progress = records.progress.wrapping_add(1);
        self.partial_tool_results.insert(
            id.clone(),
            pi_rs::ToolRenderResult {
                content: update["content"].clone(),
                details: update.get("details").cloned(),
                is_partial: true,
                is_error: false,
                duration_ms: None,
            },
        );
        true
    }

    fn invalidate_custom_message_renderings(&mut self) -> bool {
        self.custom_render_attempted.clear();
        self.custom_render_redraw_at = None;
        let mut redrawn = false;
        for (index, entry) in self.lines.iter_mut().enumerate() {
            if let Entry::CustomMessage { rendered, .. } | Entry::CustomRecord { rendered, .. } =
                entry
                && rendered.take().is_some()
            {
                self.regular.redraw |= index < self.regular.committed;
                redrawn = true;
            }
        }
        redrawn
    }

    fn prepare_transcript_extension_render(&mut self, worker: &mut Worker, args: &Cli) -> bool {
        if worker.message_renderer_types.is_empty() && worker.entry_renderer_types.is_empty() {
            return false;
        }
        let options = pi_rs::CustomMessageRenderOptions {
            expanded: self.expand_tools,
            output_pad: args.settings.output_padding(),
            expand_key: self
                .expand_key
                .map(|key| crate::ui::keys::binding_hint(Some(key))),
        };
        let mut changed = false;
        if self.custom_render_options.as_ref() != Some(&options) {
            self.custom_render_options = Some(options.clone());
            changed = self.invalidate_custom_message_renderings();
        }
        if self.custom_render_pending.is_some() {
            return changed;
        }
        let candidate = self.lines.iter().rev().find_map(|entry| match entry {
            Entry::CustomMessage {
                id, custom_type, ..
            } if worker.message_renderer_types.contains(custom_type)
                && !self.custom_render_attempted.contains(id) =>
            {
                Some(*id)
            }
            Entry::CustomRecord {
                id,
                custom_type,
                presentation,
                ..
            } if *presentation != CustomEntryPresentation::Omitted
                && worker.entry_renderer_types.contains(custom_type)
                && !self.custom_render_attempted.contains(id) =>
            {
                Some(*id)
            }
            _ => None,
        });
        if let Some(record) = candidate {
            self.custom_render_attempted.insert(record);
            let request = uuid::Uuid::new_v4();
            if worker.send(json!({
                "type":"render_transcript_extension","id":request,"record_id":record,"options":options,
            })).is_ok() {
                self.custom_render_pending = Some(TranscriptExtensionRenderPending {
                    request,
                    record,
                    options,
                });
            }
        }
        changed
    }

    fn receive_transcript_extension_render(&mut self, event: Value) -> bool {
        let Some(pending) = self.custom_render_pending.as_ref() else {
            return false;
        };
        if event["id"] != json!(pending.request) {
            return false;
        }
        let pending = self
            .custom_render_pending
            .take()
            .expect("matching render request");
        if self.custom_render_options.as_ref() != Some(&pending.options)
            || !self.custom_render_attempted.contains(&pending.record)
        {
            return false;
        }
        let Ok(rendering) = serde_json::from_value::<Option<pi_rs::RenderedExtensionContent>>(
            event["rendered"].clone(),
        ) else {
            return false;
        };
        for (index, entry) in self.lines.iter_mut().enumerate().rev() {
            let target = match entry {
                Entry::CustomMessage { id, rendered, .. } if *id == pending.record => rendered,
                Entry::CustomRecord {
                    id,
                    presentation,
                    rendered,
                    ..
                } if *id == pending.record => {
                    if *presentation == CustomEntryPresentation::Pending {
                        *presentation = if rendering.is_some() {
                            CustomEntryPresentation::Included
                        } else {
                            CustomEntryPresentation::Omitted
                        };
                    }
                    rendered
                }
                _ => continue,
            };
            if rendering.is_none() {
                return false;
            }
            *target = rendering;
            if index < self.regular.committed {
                self.custom_render_redraw_at
                    .get_or_insert_with(|| Instant::now() + Duration::from_millis(150));
            }
            return true;
        }
        false
    }

    fn observe_cache(&mut self, record: &pi_rs::Record, args: &Cli) {
        use super::cache_stats::Notice;

        match self.cache_stats.observe(record, &args.model_profiles) {
            Some(Notice::Warm { cost, note }) => {
                let tail = self.lines.len().checked_sub(1);
                let tail_is_mutable = (self.lines.len() > self.regular.committed
                    && tail != self.regular.live_cache_warm)
                    || !args.settings.notices().shows(NoticeKind::CacheWarming);
                if let Some(Entry::CacheWarm { cost: previous_cost, note: previous_note }) =
                    self.lines.last_mut()
                    && previous_note.as_deref() == note
                    && previous_cost.is_some() == cost.is_some()
                    && tail_is_mutable
                {
                    if let (Some(previous), Some(cost)) = (previous_cost.as_mut(), cost) {
                        *previous = pi_rs::add_reported_cost(*previous, cost);
                    }
                } else {
                    self.append_entry(Entry::CacheWarm { cost, note: note.map(str::to_owned) });
                }
            }
            Some(Notice::Miss(text)) => self.lines.push(Entry::TranscriptNotice {
                kind: NoticeKind::CacheMisses,
                text,
            }),
            None => {}
        }
    }

    fn observe_reasoning_drop(&mut self, record: &pi_rs::Record) -> Option<ReasoningDrop> {
        let pending_aborted = self.pending_aborted_turn_partial.take();
        self.pending_aborted_turn_partial =
            pi_rs::aborted_turn_partial_request(&record.event).map(|id| (record.id, id));
        match &record.event {
            pi_rs::Event::ModelFinished {
                request_id,
                failure: Some(pi_rs::ModelFailure::Cancelled),
                partial,
                ..
            } if !partial.is_empty()
                && pending_aborted.is_some_and(|(marker_id, pending_id)| {
                    record.parent == Some(marker_id) && *request_id == pending_id
                }) =>
            {
                self.pending_reasoning_drop = None;
                self.previous_reasoning_drop = None;
            }
            pi_rs::Event::ModelFinished {
                request_id,
                metadata,
                failure: None,
                ..
            } => {
                self.pending_reasoning_drop = metadata
                    .diagnostics
                    .iter()
                    .find_map(ReasoningDrop::from_diagnostic)
                    .map(|drop| (*request_id, drop));
            }
            pi_rs::Event::Assistant { request_id, .. } => {
                let drop = self
                    .pending_reasoning_drop
                    .take()
                    .filter(|(id, _)| Some(id) == request_id.as_ref())
                    .map(|(_, drop)| drop);
                let previous = std::mem::replace(
                    &mut self.previous_reasoning_drop,
                    drop.as_ref().map(|drop| (drop.kind, drop.count)),
                );
                return drop.filter(|drop| {
                    !previous.is_some_and(|(kind, count)| kind == drop.kind && count >= drop.count)
                });
            }
            _ => {}
        }
        None
    }

    fn add_summary(&mut self, record: &pi_rs::Record, session: Option<&Session>) {
        let (kind, text) = match &record.event {
            pi_rs::Event::Compacted {
                summary,
                tokens_before,
                ..
            } => (
                SummaryKind::Compaction {
                    tokens_before: tokens_before.unwrap_or_else(|| {
                        session.map_or(0, |session| {
                            super::rpc_messages::compaction_tokens(session, record)
                        })
                    }),
                },
                summary,
            ),
            pi_rs::Event::BranchSummary { summary, .. } => (SummaryKind::Branch, summary),
            pi_rs::Event::CompactionSummaryMessage {
                summary,
                tokens_before,
            } => (
                SummaryKind::Compaction {
                    tokens_before: *tokens_before,
                },
                summary,
            ),
            _ => return,
        };
        self.lines.push(Entry::Summary {
            id: record.id,
            kind,
            text: text.clone(),
            expanded: None,
        });
    }

    fn set_expand_tools(&mut self, expanded: bool) {
        self.expand_tools = expanded;
        for entry in &mut self.lines {
            if let Entry::Summary { expanded, .. } | Entry::Skill { expanded, .. } = entry {
                *expanded = None;
            }
        }
    }

    fn set_hide_thinking(&mut self, hidden: bool) {
        self.hide_thinking = hidden;
        self.thinking_markdown_cache.get_mut().clear();
        self.thinking_expanded = None;
        for entry in &mut self.lines {
            if let Entry::Thinking { expanded, .. } = entry {
                *expanded = None;
            }
        }
    }

    fn panel_at(&self, row: u16) -> Option<TranscriptPanel> {
        self.panel_rows
            .iter()
            .find_map(|(rows, id)| rows.contains(&usize::from(row)).then_some(*id))
    }

    fn panel_expansion(&mut self, panel: TranscriptPanel) -> Option<&mut Option<bool>> {
        if panel == TranscriptPanel::StreamingThinking {
            return (!self.thinking.trim().is_empty()).then_some(&mut self.thinking_expanded);
        }
        let entry = match panel {
            TranscriptPanel::Summary(id) => self.lines.iter_mut().find(
                |entry| matches!(entry, Entry::Summary { id: candidate, .. } if *candidate == id),
            ),
            TranscriptPanel::Skill(index) => self.lines.get_mut(index),
            TranscriptPanel::Thinking(index) => self.lines.get_mut(index),
            TranscriptPanel::StreamingThinking => unreachable!(),
        }?;
        match (panel, entry) {
            (TranscriptPanel::Summary(_), Entry::Summary { expanded, .. })
            | (TranscriptPanel::Skill(_), Entry::Skill { expanded, .. })
            | (TranscriptPanel::Thinking(_), Entry::Thinking { expanded, .. }) => Some(expanded),
            _ => None,
        }
    }

    fn show_summary_billing(&mut self, record: &pi_rs::Record, records: &[pi_rs::Record]) {
        let Some((usage, metadata)) = record.summary_usage(records) else {
            return;
        };
        let label = if matches!(record.event, pi_rs::Event::BranchSummary { .. }) {
            "Branch summary"
        } else {
            "Compaction"
        };
        let tokens = super::cache_stats::format_tokens(
            usage.input_tokens.saturating_add(usage.output_tokens),
        );
        let cost = metadata
            .and_then(|details| details.metadata.cost_usd)
            .and_then(|number| number.as_f64())
            .filter(|cost| *cost >= 0.01)
            .map_or_else(String::new, |cost| format!(" (~${cost:.2})"));
        self.lines.push(Entry::TranscriptNotice {
            kind: NoticeKind::CompactionCosts,
            text: format!("{label}: {tokens} tokens billed{cost}"),
        });
    }

    fn request_queue_restore(&mut self, worker: &mut Option<Worker>, args: &Cli, report: bool) {
        let id = uuid::Uuid::new_v4();
        match Worker::control(worker, args, json!({"type":"clear_queue","id":id})) {
            Ok(()) => {
                self.queue_restores.insert(id, report);
            }
            Err(error) => self.append(&error.to_string()),
        }
    }

    fn complete_queue_restore(&mut self, mut value: Value, mode: Option<TuiMode>) {
        let Some(report) = value["id"]
            .as_str()
            .and_then(|id| uuid::Uuid::parse_str(id).ok())
            .and_then(|id| self.queue_restores.remove(&id))
        else {
            return;
        };
        if value["success"] != true {
            self.append(value["error"].as_str().unwrap_or("Queue restore failed"));
            return;
        }

        let mut messages: Vec<pi_rs::QueuedMessage> =
            match serde_json::from_value(value["data"]["messages"].take()) {
                Ok(messages) => messages,
                Err(_) => {
                    self.append("Queue restore failed");
                    return;
                }
            };
        let count = messages.len();
        if count > 0 {
            messages.sort_by_key(|message| message.input.kind == pi_rs::InputKind::FollowUp);
            let mut text: Vec<_> = messages
                .iter()
                .map(|message| message.input.content.as_str())
                .filter(|text| !text.trim().is_empty())
                .collect();
            if !text.is_empty() {
                if !self.editor.text.trim().is_empty() {
                    text.push(&self.editor.text);
                }
                self.editor.replace(text.join("\n\n"));
            }

            let mut images: Vec<_> = messages
                .into_iter()
                .flat_map(|message| message.images)
                .collect();
            images.append(&mut self.draft_images);
            self.draft_images = images;
        }
        if report {
            let status = match count {
                0 => "No queued messages to restore".to_owned(),
                1 => "Restored 1 queued message to editor".to_owned(),
                _ => format!("Restored {count} queued messages to editor"),
            };
            self.show_status(mode, status);
        }
    }

    fn accepted_model<'a>(&'a self, args: &'a Cli) -> &'a Cli {
        self.live_model_applied.as_ref().unwrap_or(args)
    }

    fn model_display(&self, args: &Cli) -> String {
        let selected = self.accepted_model(args);
        format!(
            "{} · {}",
            selected.configured_model_name(&selected.model),
            selected.thinking.as_deref().unwrap_or("default")
        )
    }

    fn model_choice<'a>(&'a self, args: &'a Cli) -> &'a Cli {
        self.live_model_choices
            .back()
            .map(|choice| &choice.selected)
            .unwrap_or_else(|| self.accepted_model(args))
    }

    fn prepare_live_choice(&self, args: &Cli) -> Cli {
        let mut selected = self.model_choice(args).clone();
        selected.settings = args.settings.clone();
        selected.model_scope.clone_from(&args.model_scope);
        selected
            .llama_chat_catalog
            .clone_from(&args.llama_chat_catalog);
        selected.selection_events.clear();
        selected
    }

    fn stage_model_choice(
        &mut self,
        worker: &mut Worker,
        selected: Cli,
        status: String,
        persist: Option<SelectionDefault>,
    ) -> Result<()> {
        if self.live_model_choices.len() >= 32 {
            return Err(Error::Config("Model selection is still pending".into()));
        }
        let id = uuid::Uuid::new_v4();
        worker.send(json!({
            "type": "select_live_model",
            "id": id,
            "provider": selected.provider.id(),
            "model": selected.model,
            "thinking": selected.thinking,
            "reported_thinking": super::thinking::reported(&selected).is_some(),
            "reported_reasoning": super::thinking::adopted_reasoning(&selected),
        }))?;
        self.live_model_choices.push_back(LiveModelChoice {
            id,
            selected,
            status,
            persist,
        });
        Ok(())
    }

    fn accept_model_choice(&mut self, value: &Value, args: &mut Cli) {
        let Some(index) = self
            .live_model_choices
            .iter()
            .position(|choice| value["id"] == json!(choice.id))
        else {
            return;
        };
        let Some(mut choice) = self.live_model_choices.remove(index) else {
            return;
        };
        if value["success"] == true {
            if let Some(thinking) = value["data"].get("thinking") {
                let previous_level = self
                    .accepted_model(args)
                    .thinking
                    .as_deref()
                    .unwrap_or("off");
                let level = thinking.as_str().unwrap_or("off");
                let events = &mut choice.selected.selection_events;
                events.retain(|event| {
                    !matches!(event, pi_rs::LifecycleEvent::ThinkingLevelSelect { .. })
                });
                if level != previous_level {
                    events.insert(
                        0,
                        pi_rs::LifecycleEvent::ThinkingLevelSelect {
                            level: level.to_owned(),
                            previous_level: previous_level.to_owned(),
                        },
                    );
                }
                let cycled = events.iter().any(|event| {
                    matches!(
                        event,
                        pi_rs::LifecycleEvent::ModelSelect {
                            source: pi_rs::ModelSelectSource::Cycle,
                            ..
                        }
                    )
                });
                choice.selected.thinking = thinking.as_str().map(str::to_owned);
                if cycled {
                    choice.status =
                        model_cycle_status(&choice.selected, value["data"]["reasoning"].as_bool());
                }
            }
            if let Some(previous) = self.live_model_applied.take() {
                choice
                    .selected
                    .selection_events
                    .splice(0..0, previous.selection_events);
            }
            let saved = match choice.persist {
                Some(SelectionDefault::Model) => {
                    save_default_model(args, &choice.selected.provider, &choice.selected.model)
                }
                Some(SelectionDefault::Thinking(level)) => {
                    args.settings.set_user("defaultThinkingLevel", json!(level))
                }
                None => Ok(()),
            };
            match saved {
                Ok(()) => self.show_status(args.tui_mode, choice.status),
                Err(error) => self.append(&error.to_string()),
            }
            self.live_model_applied = Some(choice.selected);
        } else {
            self.append(value["error"].as_str().unwrap_or("Could not switch models"));
        }
    }

    fn finish_model_choice(&mut self, args: &mut Cli) -> bool {
        let Some(mut selected) = self.live_model_applied.take() else {
            return false;
        };

        args.provider = selected.provider;
        args.model = selected.model;
        args.endpoint = selected.endpoint;
        args.thinking = selected.thinking;
        args.thinking_profile = selected.thinking_profile;
        args.selection_events.append(&mut selected.selection_events);
        true
    }

    fn receive_worker(&mut self, mut value: Value, args: &mut Cli) {
        if value["type"] == "response" && value["command"] == "select_live_model" {
            self.accept_model_choice(&value, args);
            return;
        }
        if value["type"] == "live_model_reverted" {
            self.live_model_applied = None;
            self.append(
                value["error"]
                    .as_str()
                    .unwrap_or("Could not save model selection"),
            );
            return;
        }
        if value["type"] == "response" && value["command"] == "set_session_label" {
            if let Ok(request) = serde_json::from_value(value["id"].take())
                && let Some(picker) = &mut self.picker
                && let Some(target) = picker.take_tree_label(request)
            {
                if value["success"] == true {
                    let focus = match picker.selected() {
                        Some(Selection::Checkout(record)) => record,
                        _ => target,
                    };
                    match Session::snapshot(&args.session) {
                        Ok(session) => picker.refresh_tree(
                            session_tree::picker(&session, TreeFilter::Default),
                            focus,
                        ),
                        Err(error) => picker.show_feedback(Err(error.to_string())),
                    }
                } else {
                    let message = value["error"]
                        .as_str()
                        .unwrap_or("Could not save the label");
                    picker.show_feedback(Err(message.into()));
                }
            }
            return;
        }
        if value["type"] == "resources_discovered" {
            match serde_json::from_value::<pi_rs::DiscoveredResources>(value["resources"].take())
                .map_err(Error::from)
                .and_then(|discovered| {
                    super::resources::Resources::load_with_discovered(args, &discovered)
                }) {
                Ok(resources) => {
                    args.theme_paths = resources.themes.clone();
                    self.resources = resources;
                }
                Err(error) => self.append(&format!("Resource discovery: {error}")),
            }
            return;
        }
        if value["type"] == "cache_warming_status" {
            if value["session"] == json!(args.session) {
                self.cache_warming_status = serde_json::from_value(value["status"].take()).ok();
            }
            return;
        }
        if value["type"] == "response" && value["command"] == "clear_queue" {
            self.complete_queue_restore(value, args.tui_mode);
            return;
        }
        let parent_totals = value.get("review_child_session").map(|_| (self.tokens, self.usage_cost));
        self.receive(&value);
        if let Some((tokens, cost)) = parent_totals {
            self.tokens = tokens;
            self.usage_cost = cost;
        }
        if value["type"] == "record"
            && (matches!(
                value["record"]["event"]["type"].as_str(),
                Some(
                    "model_selected"
                        | "model_requested"
                        | "model_finished"
                        | "cache_warm"
                        | "usage_recorded"
                        | "assistant"
                        | "compacted"
                        | "branch_summary"
                        | "custom_message"
                        | "custom_message_delivered"
                        | "custom_entry"
                )
            ) || value["record"]["event"]["format"] == "pi-rs:aborted-turn-partial"
                || (value["record"]["event"]["format"] == "pi"
                    && value["record"]["event"]["entry"]["type"] == "usage"))
            && let Ok(record) = serde_json::from_value::<pi_rs::Record>(value["record"].take())
        {
            if parent_totals.is_none() {
                match &record.event {
                    pi_rs::Event::UsageRecorded { record } => {
                        self.tokens = self
                            .tokens
                            .saturating_add(record.usage.input_with_cache())
                            .saturating_add(record.usage.output);
                        self.usage_cost = pi_rs::add_reported_cost(
                            self.usage_cost, record.usage.cost.reported_total().unwrap_or_default());

                    }
                    pi_rs::Event::CacheWarm { metadata, .. }
                    | pi_rs::Event::ModelFinished {
                        metadata,
                        usage: pi_rs::UsageReport::Measured { .. },
                        ..
                    } => {
                        let cost = metadata.cost_usd.as_ref()
                            .and_then(serde_json::Number::as_f64).unwrap_or_default();
                        self.usage_cost = pi_rs::add_reported_cost(self.usage_cost, cost);
                    }
                    _ => {}
                }
                if let Some((usage, None)) = record.summary_usage(&[]) {
                    // Model-backed summaries carry the already-accounted request's metadata.
                    self.tokens = self.tokens.saturating_add(usage.input_tokens).saturating_add(usage.output_tokens);
                }
            }
            if let pi_rs::Event::CustomMessage { message }
            | pi_rs::Event::CustomMessageDelivered { message, .. } = &record.event
            {
                self.show_custom_message(record.id, None, message);
            }
            if let pi_rs::Event::CustomEntry { entry } = &record.event {
                self.show_custom_entry(record.id, entry);
            }
            if matches!(record.event, pi_rs::Event::ModelRequested { .. }) {
                self.cache_stats.select_provider(args.provider.id());
            }
            self.add_summary(&record, None);
            self.show_summary_billing(&record, &[]);
            self.observe_cache(&record, args);
            if let Some(drop) = self.observe_reasoning_drop(&record)
                && args.settings.notices().shows(NoticeKind::ReasoningDrops)
            {
                self.lines.push(Entry::TranscriptNotice {
                    kind: NoticeKind::ReasoningDrops,
                    text: drop.notice(),
                });
            }
        }
    }

    fn remember_prompt(&mut self, prompt: &str) {
        const LIMIT: usize = 100;
        let prompt = prompt
            .trim_matches(|ch: char| ch == '\u{feff}' || (ch.is_whitespace() && ch != '\u{0085}'));
        if prompt.is_empty() {
            return;
        }
        if let Some(index) = self.history.iter().position(|entry| entry == prompt) {
            self.history.remove(index);
        } else if self.history.len() == LIMIT {
            self.history.remove(0);
        }
        self.history.push(prompt.to_owned());
    }

    fn restore(&mut self, args: &Cli) -> Result<()> {
        let session = args.open_session()?;
        self.restore_session(args, &session)
    }
    fn restore_session(&mut self, args: &Cli, session: &Session) -> Result<()> {
        if session.host_binding().is_some() {
            return Err(Error::Session(
                "a managed session must be opened by its host".into(),
            ));
        }
        self.graphics.reset();
        self.session_name = session.name().map(str::to_owned);
        self.regular.committed = 0;
        self.regular.live_cache_warm = None;
        self.regular.redraw = true;
        self.lines.clear();
        self.clear_markdown_renderings();
        self.custom_entry_count = 0;
        self.custom_render_redraw_at = None;
        // Keep an in-flight request as the only one until its response. The
        // cleared attempted set prevents it from updating the restored rows.
        self.tool_render_cursor = None;
        self.tool_preview_cursor = None;
        self.tool_render_attempted.clear();
        self.tool_render_retry.clear();
        self.partial_tool_results.clear();
        self.custom_render_attempted.clear();
        self.viewport.follow();
        self.search = None;
        self.mouse.clear();
        self.panel_rows.clear();
        self.panel_press = None;
        self.link_rows.clear();
        self.link_press = None;
        self.summarizing = false;
        self.scrollbar_dragging = false;
        self.scrollbar_activity = None;
        self.flash = None;
        self.streaming.clear();
        self.text_items.clear();
        self.streaming_tools.clear();
        self.thinking.clear();
        self.thinking_expanded = None;
        self.thinking_items.clear();
        self.draft_images.clear();
        self.clipboard = None;
        self.dialogs.clear();
        self.local_editor = None;
        self.tree_confirmation = None;
        self.queue_restores.clear();
        self.ui_status.clear();
        self.footer_data.update_statuses(&self.ui_status);
        self.widgets.clear();
        self.history_index = None;
        self.cache_stats = super::cache_stats::Tracker::default();
        self.pending_reasoning_drop = None;
        self.pending_aborted_turn_partial = None;
        self.previous_reasoning_drop = None;
        self.cache_warming_status = None;
        self.model_operations.clear();
        let records = session.records();
        let summary_requests: std::collections::HashSet<_> = records
            .windows(2)
            .filter_map(|pair| {
                if matches!(
                    pair[1].event,
                    pi_rs::Event::Compacted { .. } | pi_rs::Event::BranchSummary { .. }
                ) && let pi_rs::Event::ModelFinished {
                    request_id,
                    reply: None,
                    failure: None,
                    ..
                } = pair[0].event
                {
                    Some(request_id)
                } else {
                    None
                }
            })
            .collect();
        let branch = session.branch();
        let mut empty_pi_summary_sources = branch
            .iter()
            .filter_map(|record| match &record.event {
                pi_rs::Event::SourceEntry { format, entry }
                    if format == "pi"
                        && entry["type"] == "branch_summary"
                        && entry["summary"] == "" =>
                {
                    Some(record.id)
                }
                _ => None,
            })
            .peekable();
        let hidden_summaries: std::collections::HashSet<_> =
            if empty_pi_summary_sources.peek().is_some() {
                let conversions = session.validated_pi_conversion_counts().unwrap_or_default();
                // Imported summary usage can precede the summary in its conversion.
                empty_pi_summary_sources
                    .filter_map(|id| {
                        conversions
                            .get(&id)
                            .filter(|&&count| count > 0)
                            .map(|count| id + count)
                    })
                    .collect()
            } else {
                Default::default()
            };
        let assistant_records: std::collections::HashMap<_, _> = branch
            .iter()
            .filter_map(|&record| match record.event {
                pi_rs::Event::Assistant {
                    request_id: Some(request_id),
                    ..
                } => Some((request_id, record)),
                _ => None,
            })
            .collect();
        for record in branch {
            match &record.event {
                pi_rs::Event::CustomEntry { entry } => self.show_custom_entry(record.id, entry),
                pi_rs::Event::CustomMessage { message }
                | pi_rs::Event::CustomMessageDelivered { message, .. } => {
                    self.show_custom_message(record.id, Some(record), message)
                }
                pi_rs::Event::User { content, .. }
                | pi_rs::Event::UserWithImages { content, .. } => {
                    self.remember_prompt(content);
                    self.lines
                        .push(Entry::user_markdown(TranscriptMarkdown::from_record(
                            content.clone(),
                            record,
                        )));
                    if let pi_rs::Event::UserWithImages { images, .. } = &record.event {
                        self.append(&format!("{} attached image(s)", images.len()));
                        self.add_images(images);
                    }
                }
                pi_rs::Event::ImportedUnattributedToolResult {
                    call_id,
                    tool_name,
                    content,
                    is_error,
                    details,
                    ..
                } => {
                    let outcome = sessions::unattributed_outcome(content, *is_error, details);
                    let id = format!("unattributed-{}", record.id);
                    self.lines.push(Entry::Tool {
                        id: id.clone(),
                        call_id: None,
                        name: format!("{tool_name} (unattributed, call {call_id})"),
                        arguments: String::new(),
                        output: String::new(),
                        failed: false,
                        finished: false,
                        parts: Vec::new(),
                        numbered_diff: false,
                        render_records: None,
                        render_call_id: None,
                        rendered: None,
                    });
                    self.finish_tool(&id, &outcome, None);
                }
                pi_rs::Event::BashExecution { execution } => {
                    self.lines.push(Entry::Tool {
                        id: format!("shell-{}", record.id),
                        call_id: None,
                        name: if execution.exclude_from_context {
                            "bash (excluded)"
                        } else {
                            "bash"
                        }
                        .into(),
                        arguments: json!({"command":execution.command}).to_string(),
                        output: shell_display_output(execution),
                        failed: execution.cancelled
                            || execution.exit_code.is_some_and(|code| code != 0),
                        finished: true,
                        parts: execution
                            .truncation_note()
                            .map(ToolPart::TruncationNotice)
                            .into_iter()
                            .collect(),
                        numbered_diff: false,
                        render_records: None,
                        render_call_id: None,
                        rendered: None,
                    });
                }
                pi_rs::Event::UserImages { images } => {
                    self.append(&format!("{} attached image(s)", images.len()));
                    self.add_images(images);
                }
                pi_rs::Event::ModelFinished {
                    metadata,
                    request_id,
                    ..
                } => {
                    if metadata.finish_reason.as_deref() == Some("length") {
                        self.append("Response reached the output token limit.");
                    }
                    if !summary_requests.contains(request_id)
                        && let Some(reasoning) = &metadata.reasoning
                    {
                        self.lines.push(Entry::Thinking {
                            text: TranscriptMarkdown::from_record(
                                reasoning.clone(),
                                assistant_records.get(request_id).copied().unwrap_or(record),
                            ),
                            expanded: None,
                        });
                    }
                }
                pi_rs::Event::Assistant {
                    content,
                    invocations,
                    ..
                } => {
                    if !content.is_empty() {
                        self.lines
                            .push(Entry::Assistant(TranscriptMarkdown::from_record(
                                content.clone(),
                                record,
                            )));
                    }
                    for invocation in invocations {
                        self.add_tool(invocation, Some(record.id));
                    }
                }
                pi_rs::Event::ToolPlanned { invocation, .. } => {
                    self.add_tool(invocation, Some(record.id))
                }
                pi_rs::Event::ToolStarted { operation_id, .. } => {
                    self.track_tool_render(&operation_id.to_string(), record.id, true);
                }
                pi_rs::Event::ToolFinished {
                    operation_id,
                    outcome,
                    ..
                }
                | pi_rs::Event::ToolReconciled {
                    operation_id,
                    outcome,
                } => {
                    self.track_tool_render(&operation_id.to_string(), record.id, false);
                    self.finish_tool(&operation_id.to_string(), outcome, None);
                }
                _ => {}
            }
            if !hidden_summaries.contains(&record.id) {
                self.add_summary(record, Some(session));
                self.show_summary_billing(record, records);
            }
            self.observe_cache(record, args);
            self.observe_reasoning_drop(record);
        }
        let usage = sessions::summary(&args.session, session);
        self.tokens = usage.total_tokens;
        self.usage_cost = usage.cost;
        if show_startup_header(args) {
            self.append(if crate::ui::keys::windows_keybindings() {
                "Enter to send · Ctrl+Q to queue · Ctrl+O tools · Ctrl+T thinking · /help"
            } else {
                "Enter to send · Alt+Enter to queue · Ctrl+O tools · Ctrl+T thinking · /help"
            });
        }
        if (args.verbose
            || args.settings.value()["quietStartup"].as_str() != Some("header")
                && show_startup_header(args))
            && !args.model_scope.is_empty()
        {
            let scope = args
                .model_scope
                .iter()
                .map(super::model_selection::ScopedChoice::pattern)
                .collect::<Vec<_>>()
                .join(", ");
            self.append(&format!("Models in scope · {scope}"));
        }
        Ok(())
    }
    fn add_images(&mut self, images: &[pi_rs::ImageContent]) {
        self.lines.extend(
            images
                .iter()
                .cloned()
                .map(InlineAttachment::new)
                .map(Entry::Image),
        );
    }
    fn add_tool(&mut self, invocation: &pi_rs::Invocation, record: Option<u64>) {
        if invocation.call.name == super::operation_models::TOOL {
            self.model_operations
                .insert(invocation.operation_id.to_string());
            return;
        }
        self.lines.push(Entry::Tool {
            id: invocation.operation_id.to_string(),
            call_id: Some(invocation.call.id.clone()),
            name: invocation.call.name.clone(),
            arguments: invocation.call.arguments.clone(),
            output: String::new(),
            failed: false,
            finished: false,
            parts: Vec::new(),
            numbered_diff: false,
            render_records: record.map(|invocation| super::backend::ToolRenderRecords {
                invocation,
                started: None,
                result: None,
                progress: 0,
                authorized_edit: false,
            }),
            render_call_id: Some(invocation.call.id.clone()),
            rendered: None,
        });
    }
    fn finish_tool(
        &mut self,
        operation: &str,
        outcome: &pi_rs::Outcome,
        truncation_notice: Option<String>,
    ) {
        if self.model_operations.remove(operation) {
            if let Some(usage) = pi_rs_extensions::codemode::ModelUsage::from_outcome(outcome) {
                self.tokens = self.tokens.saturating_add(usage.total_tokens);
                self.usage_cost = pi_rs::add_reported_cost(self.usage_cost, usage.cost.total);
            }
            return;
        }
        let nested_progress = self
            .partial_tool_results
            .get(operation)
            .and_then(|partial| partial.details.as_ref())
            .and_then(codemode_progress_text);
        let structured_blocks = match outcome {
            pi_rs::Outcome::Structured { data, .. }
            | pi_rs::Outcome::StructuredWithDetails { data, .. } => data["content"].as_array(),
            _ => None,
        };
        if let Some(Entry::Tool {
            output,
            failed,
            finished,
            parts,
            name,
            numbered_diff,
            ..
        }) = self
            .lines
            .iter_mut()
            .rev()
            .find(|entry| matches!(entry, Entry::Tool { id, .. } if id == operation))
        {
            let edit_details = if name == "edit" {
                edit_result_details(outcome)
            } else {
                None
            };
            let diff = edit_details.and_then(|details| details["diff"].as_str());
            let execution = parts.iter().find_map(|part| match part {
                ToolPart::EditExecution {
                    diff_sha256,
                    equivalent_patch_sha256,
                } => Some((diff_sha256.as_str(), equivalent_patch_sha256.as_deref())),
                _ => None,
            });
            let keep_matching_preview = diff.is_none()
                && execution.is_some_and(|(executed, _)| {
                    parts.iter().any(|part| {
                        matches!(part, ToolPart::EditPreview {
                            diff_sha256: Some(preview),
                            is_error: false,
                            omitted: false,
                            ..
                        } if preview == executed)
                    })
                });
            let diff = diff.filter(|diff| !diff.is_empty());
            let patch = edit_details
                .and_then(|details| details["patch"].as_str())
                .filter(|patch| !patch.is_empty())
                .filter(|patch| {
                    !execution.is_some_and(|(executed, equivalent_patch)| {
                        equivalent_patch.is_some_and(|verified| {
                            (keep_matching_preview
                                || diff.is_some_and(|diff| {
                                    format!("{:x}", Sha256::digest(diff)) == executed
                                }))
                                && format!("{:x}", Sha256::digest(patch.as_bytes())) == verified
                        })
                    })
                });
            *numbered_diff = diff.is_some();
            *failed = !matches!(
                outcome,
                pi_rs::Outcome::Succeeded(_)
                    | pi_rs::Outcome::SucceededWithDetails { .. }
                    | pi_rs::Outcome::TextResult {
                        is_error: false,
                        ..
                    }
                    | pi_rs::Outcome::TextResultWithStructuredContent {
                        is_error: false,
                        ..
                    }
            ) && !matches!(outcome, pi_rs::Outcome::Structured { data, .. } | pi_rs::Outcome::StructuredWithDetails { data, .. } if data["isError"] != true);
            let omit_result_text = name == "edit"
                && *failed
                && structured_blocks.is_some_and(|blocks| {
                    parts.iter().any(|part| {
                        let ToolPart::EditPreview {
                            text,
                            is_error: true,
                            ..
                        } = part
                        else {
                            return false;
                        };
                        let diagnostic = blocks
                            .iter()
                            .filter(|block| block["type"] == "text")
                            .filter_map(|block| block["text"].as_str())
                            .collect::<Vec<_>>()
                            .join("\n");
                        *text == diagnostic
                    })
                });
            *output = diff.map_or_else(
                || match structured_blocks {
                    Some(blocks) => display_tool_blocks(blocks, omit_result_text),
                    None if name == "edit" => outcome.tool_content(),
                    None => display_tool_result(outcome),
                },
                str::to_owned,
            );
            let mut rendered_parts = structured_blocks.map_or_else(Vec::new, |blocks| {
                tool_result_parts(blocks, omit_result_text)
            });
            if name == "read"
                && let pi_rs::Outcome::StructuredWithDetails { details, .. } = outcome
                && let Some(model) = details["imageUnsupportedByModel"].as_str()
            {
                rendered_parts.push(ToolPart::Warning(format!(
                    "[{model} does not support images; it saw a placeholder instead]"
                )));
            }
            rendered_parts.extend(truncation_notice.map(ToolPart::TruncationNotice));
            if let Some(patch) = patch {
                rendered_parts.push(ToolPart::EditPatch(patch.to_owned()));
            }
            if name == "edit" {
                for part in std::mem::take(parts) {
                    if matches!(&part, ToolPart::AuthorizedEdit { .. }) {
                        rendered_parts.push(part);
                        continue;
                    }
                    if let ToolPart::EditPreview {
                        text,
                        is_error,
                        omitted,
                        ..
                    } = &part
                        && (*omitted || *failed || (keep_matching_preview && !*is_error))
                    {
                        let diagnostic = match outcome {
                            pi_rs::Outcome::Failed(reason) => reason.as_str(),
                            _ => output.as_str(),
                        };
                        if structured_blocks.is_none() && *is_error && text == diagnostic {
                            output.clear();
                        }
                        rendered_parts.push(part);
                    }
                }
            }
            *parts = rendered_parts;
            if name == "codemode"
                && let Some(text) = nested_progress
            {
                if parts.is_empty() {
                    parts.push(ToolPart::Text(output.clone()));
                }
                output.insert_str(0, &format!("{text}\n"));
                parts.insert(0, ToolPart::Text(text));
            }
            *finished = true;
        }
    }
    fn update_tool_progress(&mut self, event: &Value) {
        let (Some(call_id), Some(tool_name), Some(content)) = (
            event["toolCallId"].as_str(),
            event["toolName"].as_str(),
            event["partialResult"]["content"].as_array(),
        ) else {
            return;
        };
        if let Some(Entry::Tool { output, parts, .. }) = self.lines.iter_mut().rev().find(|entry| {
            matches!(entry,
                Entry::Tool { call_id: Some(id), name, finished: false, .. }
                if id == call_id && name == tool_name
            )
        }) {
            let text = content
                .iter()
                .filter(|block| block["type"] == "text")
                .filter_map(|block| block["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n");
            *output = crate::ui::render::strip_shell_ansi(&text);
            Self::set_shell_progress_notice(tool_name, &event["partialResult"], parts);
        }
    }

    fn restore_queue(&mut self, response: &Value) -> Result<()> {
        if response["success"] != true {
            return Err(Error::Config(
                response["error"]
                    .as_str()
                    .unwrap_or("Queue restore failed")
                    .into(),
            ));
        }
        let messages: Vec<pi_rs::QueuedMessage> =
            serde_json::from_value(response["data"]["messages"].clone())?;
        if messages.is_empty() {
            return Ok(());
        }
        let mut text: Vec<_> = messages
            .iter()
            .map(|message| message.input.content.as_str())
            .filter(|text| !text.is_empty())
            .collect();
        if !self.editor.text.is_empty() {
            text.push(&self.editor.text);
        }
        self.editor.replace(text.join("\n\n"));
        let mut images: Vec<_> = messages
            .into_iter()
            .flat_map(|message| message.images)
            .collect();
        images.append(&mut self.draft_images);
        self.draft_images = images;
        Ok(())
    }

    fn receive(&mut self, value: &Value) {
        match value["type"].as_str() {
            Some("bash_execution_start") => {
                self.shell_running = true;
                self.lines.push(Entry::Tool {
                    id: value["executionId"].as_str().unwrap_or_default().into(),
                    call_id: None,
                    name: if value["excludeFromContext"] == true { "bash (excluded)" } else { "bash" }.into(),
                    arguments: json!({"command":value["command"]}).to_string(),
                    output: String::new(),
                    failed: false,
                    finished: false,
                    parts: Vec::new(),
                    numbered_diff: false,
                    render_records: None,
render_call_id: None,
                    rendered: None,
                });
            }
            Some("bash_execution_update") => {
                if let Some(Entry::Tool { output, .. }) = self.lines.iter_mut().rev().find(|entry| matches!(entry, Entry::Tool { id, .. } if id == value["executionId"].as_str().unwrap_or_default())) {
                    output.push_str(value["output"].as_str().unwrap_or_default());
                    if output.len() > 50 * 1024 {
                        let mut start = output.len() - 50 * 1024;
                        while !output.is_char_boundary(start) { start += 1; }
                        output.drain(..start);
                    }
                }
            }
            Some("bash_execution_end") => {
                self.shell_running = false;
                let (outcome, note) = match serde_json::from_value::<pi_rs::BashExecution>(value["data"].clone()) {
                    Ok(execution) => (
                        pi_rs::Outcome::TextResult {
                            output: shell_display_output(&execution),
                            details: None,
                            is_error: execution.cancelled || execution.exit_code.is_some_and(|code| code != 0),
                        },
                        execution.truncation_note(),
                    ),
                    Err(_) => (
                        pi_rs::Outcome::Failed(value["error"].as_str().unwrap_or("Shell execution failed").into()),
                        None,
                    ),
                };
                self.finish_tool(value["executionId"].as_str().unwrap_or_default(), &outcome, note);
            }
            Some("auto_retry_start") => {
                self.phase = Some("再試行待ち");
                self.append(&format!("Retry {}/{} · {} ms · {}", value["attempt"], value["maxAttempts"], value["delayMs"], value["errorMessage"].as_str().unwrap_or_default()));
            }
            Some("auto_retry_end") => { self.phase = None; }
            Some("model_progress") => {
                self.phase = Some(match value["stage"].as_str() {
                    Some("resolving_credentials") => "認証情報を取得中",
                    Some("loading_model") => "モデル読込待ち",
                    Some("thinking") => "思考中",
                    Some("generating") => "回答生成中",
                    Some("preparing_tool") => "ツール呼出し準備中",
                    _ => "モデル応答待ち",
                });
            }
            Some("summary_request_start") => {
                self.summarizing = true;
                self.clear_streaming_markdown_cache();
                self.thinking.clear();
                self.thinking_expanded = None;
                self.thinking_items.clear();
                self.streaming.clear();
                self.text_items.clear();
                self.streaming_tools.clear();
            }
            Some("compaction_end") => self.summarizing = false,
            Some("internal_edit_preview") => {
                if let Some(operation) = value["operationId"].as_str()
                    && let Some(Entry::Tool { parts, render_records, rendered, .. }) =
                        self.lines.iter_mut().rev().find(|entry| {
                            matches!(entry, Entry::Tool { id, name, finished: false, .. }
                                if id == operation && name == "edit")
                        })
                {
                    if value["authorizedArgs"] == true {
                        if let Some(records) = render_records {
                            records.authorized_edit = true;
                        }
                        // Drop any renderer output produced from the original call.
                        *rendered = None;
                        parts.retain(|part| !matches!(part, ToolPart::AuthorizedEdit { .. }));
                        parts.push(ToolPart::AuthorizedEdit {
                            path: value["path"].as_str().unwrap_or_default().to_owned(),
                            shell: serde_json::from_value(value["shell"].clone()).unwrap_or_default(),
                        });
                    }
                    if let Some(text) = value["text"].as_str() {
                        parts.retain(|part| !matches!(part, ToolPart::EditPreview { .. }));
                        parts.push(ToolPart::EditPreview {
                            text: text.to_owned(),
                            is_error: value["isError"] == true,
                            omitted: value["omitted"] == true,
                            awaiting_frame: (value["awaitFrame"] == true)
                                .then(|| operation.parse().ok())
                                .flatten(),
                            diff_sha256: value["diffSha256"].as_str().map(str::to_owned),
                        });
                    }
                }
            }
            Some("internal_edit_execution_diff") => {
                if let (Some(operation), Some(digest)) =
                    (value["operationId"].as_str(), value["diffSha256"].as_str())
                    && let Some(Entry::Tool { parts, .. }) =
                        self.lines.iter_mut().rev().find(|entry| {
                            matches!(entry, Entry::Tool { id, name, finished: false, .. }
                                if id == operation && name == "edit")
                        })
                    && parts.iter().any(|part| matches!(part, ToolPart::AuthorizedEdit { .. }))
                {
                    parts.retain(|part| !matches!(part, ToolPart::EditExecution { .. }));
                    parts.push(ToolPart::EditExecution {
                        diff_sha256: digest.to_owned(),
                        equivalent_patch_sha256: value["equivalentPatchSha256"]
                            .as_str()
                            .map(str::to_owned),
                    });
                }
            }
            Some("tool_execution_update") => {
                if !self.render_tool_progress(value) {
                    self.update_tool_progress(value);
                }
            }
            Some("tool_call_delta") if !self.summarizing => {
                if let Ok(delta) = serde_json::from_value::<pi_rs::ToolCallDelta>(value["toolCallDelta"].clone()) {
                    let tool = self.streaming_tools.entry(delta.index).or_insert_with(|| StreamingTool {
                        generation: uuid::Uuid::new_v4(),
                        ..Default::default()
                    });
                    if !delta.id.is_empty() || !delta.name.is_empty() {
                        tool.id.push_str(&delta.id);
                        tool.name.push_str(&delta.name);
                        tool.rendered = None;
                    }
                    tool.revision = tool.revision.wrapping_add(1);
                    if !delta.arguments.is_empty() {
                        tool.has_argument_fragment = true;
                        tool.preview = tool.arguments.append(&delta.arguments);
                    }
                    self.phase = Some("ツール呼出し準備中");
                }
            }
            Some("reasoning_delta") if !self.summarizing => {
                let delta = value["delta"].as_str().unwrap_or_default();
                if let Some(index) = value["reasoningIndex"].as_u64() {
                    if !append_indexed(&mut self.thinking_items, &mut self.thinking, &mut self.thinking_items_consistent, index, delta) {
                        self.thinking_markdown_cache.get_mut().clear();
                    }
                } else { self.thinking.push_str(delta); self.thinking_items_consistent = false; }
            }
            Some("reasoning_item_start") if !self.summarizing => {
                if let Some(index) = value["index"].as_u64() { self.thinking_items.entry(index).or_default(); }
            }
            Some("reasoning_item_end") if !self.summarizing => {
                if let (Some(index), Some(content)) = (value["index"].as_u64(), value["content"].as_str()) {
                    self.thinking_items.insert(index, content.to_owned());
                    let thinking = self.thinking_items.values().cloned().collect();
                    if self.thinking != thinking {
                        self.thinking_markdown_cache.get_mut().clear();
                        self.thinking = thinking;
                    }
                    self.thinking_items_consistent = true;
                }
            }
            Some("text_item_start") if !self.summarizing => {
                if let Some(index) = value["index"].as_u64() { self.text_items.entry(index).or_default(); }
            }
            Some("text_item_delta") if !self.summarizing => {
                if let (Some(index), Some(delta)) = (value["index"].as_u64(), value["delta"].as_str())
                    && !append_indexed(&mut self.text_items, &mut self.streaming, &mut self.text_items_consistent, index, delta)
                {
                    self.assistant_markdown_cache.get_mut().clear();
                }
            }
            Some("text_item_end") if !self.summarizing => {
                if let (Some(index), Some(content)) = (value["index"].as_u64(), value["content"].as_str()) {
                    self.text_items.insert(index, content.to_owned());
                    let streaming = self.text_items.values().cloned().collect();
                    if self.streaming != streaming {
                        self.assistant_markdown_cache.get_mut().clear();
                        self.streaming = streaming;
                    }
                    self.text_items_consistent = true;
                }
            }
            Some("text_delta") if !self.summarizing => {
                let delta = value["delta"].as_str().unwrap_or_default();
                if let Some(index) = value["textIndex"].as_u64() {
                    if !append_indexed(&mut self.text_items, &mut self.streaming, &mut self.text_items_consistent, index, delta) {
                        self.assistant_markdown_cache.get_mut().clear();
                    }
                } else { self.streaming.push_str(delta); self.text_items_consistent = false; }
            }
            Some("mcp_server") => self.append(&format!(
                "MCP {} · {} · {}",
                value["name"].as_str().unwrap_or(""),
                value["status"].as_str().unwrap_or(""),
                value["error"].as_str().unwrap_or("")
            )),
            Some("error") => self.append(&format!(
                "Error › {}",
                value["message"].as_str().unwrap_or_default()
            )),
            Some("warning") => self.append(value["message"].as_str().unwrap_or_default()),
            Some("extension_error") => self.append(&format!(
                "Extension {} ({}) · {}",
                value["extension"].as_str().unwrap_or_default(),
                value["event"].as_str().unwrap_or_default(),
                value["message"].as_str().unwrap_or_default()
            )),
            Some("record") => {
                let event = &value["record"]["event"];
                match event["type"].as_str() {
                    Some("user_with_images" | "user_images") => {
                        if let Ok(images) = serde_json::from_value::<Vec<pi_rs::ImageContent>>(
                            event["images"].clone(),
                        ) {
                            self.add_images(&images);
                        }
                    }
                    Some("model_requested") => {
                        self.clear_streaming_markdown_cache();
                        self.streaming_tools.clear();
                        self.markdown_assistant = None;
                        self.markdown_thinking = None;
                        if self.markdown_pending.as_ref().is_some_and(|pending| pending.context.is_streaming) {
                            self.markdown_pending = None;
                        }
                        self.request_started = Some(Instant::now());
                        self.phase = Some("モデル応答待ち");
                    }
                    Some("assistant") => {
                        self.clear_streaming_markdown_cache();
                        self.streaming_tools.clear();
                        self.streaming.clear();
                        self.text_items.clear();
                        let thinking = std::mem::take(&mut self.thinking);
                        self.thinking_items.clear();
                        if !thinking.is_empty() {
                            self.lines.push(Entry::Thinking { text: thinking.into(), expanded: self.thinking_expanded.take() });
                        } else {
                            self.thinking_expanded = None;
                        }
                        let content = event["content"].as_str().unwrap_or_default();
                        if !content.is_empty() {
                            self.lines.push(Entry::Assistant(content.into()));
                        }
                        if let Some(calls) = event["invocations"].as_array() {
                            if !calls.is_empty() {
                                self.phase = Some("ツール実行中");
                            }
                            for call in calls {
                                self.lines.push(Entry::Tool {
                                    id: call["operation_id"].as_str().unwrap_or_default().into(),
                                    call_id: call["call"]["id"].as_str().map(str::to_owned),
                                    name: call["call"]["name"].as_str().unwrap_or("tool").into(),
                                    arguments: call["call"]["arguments"]
                                        .as_str()
                                        .unwrap_or_default()
                                        .into(),
                                    output: String::new(),
                                    failed: false,
                                    finished: false,
                                    parts: Vec::new(),
                                    numbered_diff: false,
                                    render_records: value["record"]["id"].as_u64().map(|invocation| {
                                        super::backend::ToolRenderRecords { invocation, started: None, result: None, progress: 0, authorized_edit: false }
                                    }),
                                    render_call_id: call["call"]["id"].as_str().map(str::to_owned),
                                    rendered: None,
                                });
                            }
                        }
                    }
                    Some("tool_planned") => {
                        self.phase = Some("ツール実行中");
                        if let Ok(invocation) = serde_json::from_value(event["invocation"].clone())
                        {
                            self.add_tool(&invocation, value["record"]["id"].as_u64());
                        }
                    }
                    Some("tool_started") => {
                        if let Some(record) = value["record"]["id"].as_u64() {
                            self.track_tool_render(event["operation_id"].as_str().unwrap_or_default(), record, true);
                        }
                    }
                    Some("tool_finished" | "tool_reconciled") => {
                        self.phase = Some("処理を継続中");
                        let operation = event["operation_id"].as_str().unwrap_or_default();
                        if let Ok(outcome) = serde_json::from_value(event["outcome"].clone()) {
                            self.finish_tool(operation, &outcome, None);
                        }
                        if let Some(record) = value["record"]["id"].as_u64() {
                            self.track_tool_render(operation, record, false);
                        }
                    }
                    Some("compacted" | "branch_summary") => self.summarizing = false,
                    Some("model_finished") => {
                        if !event["failure"].is_null() {
                            self.summarizing = false;
                        }
                        if event["metadata"]["finish_reason"] == "length" {
                            self.append("Response reached the output token limit.");
                        }
                        self.phase = Some("結果を保存中");
                        let usage = &event["usage"]["usage"];
                        self.tokens = self
                            .tokens
                            .saturating_add(usage["input_tokens"].as_u64().unwrap_or(0))
                            .saturating_add(usage["output_tokens"].as_u64().unwrap_or(0));
                    }
                    Some("cache_warm") => {
                        let usage = &event["usage"];
                        self.tokens = self
                            .tokens
                            .saturating_add(usage["input_tokens"].as_u64().unwrap_or(0))
                            .saturating_add(usage["output_tokens"].as_u64().unwrap_or(0));
                    }
                    Some("input_queued") => self.append("Input queued"),
                    _ => {}
                }
            }
            _ => {}
        }
    }
    fn settle(&mut self) {
        self.clear_streaming_markdown_cache();
        self.summarizing = false;
        self.thinking_items.clear();
        self.text_items.clear();
        self.streaming_tools.clear();
        self.partial_tool_results.clear();
        if !self.thinking.is_empty() {
            self.lines.push(Entry::Thinking {
                text: std::mem::take(&mut self.thinking).into(),
                expanded: self.thinking_expanded.take(),
            });
        } else {
            self.thinking_expanded = None;
        }
        if !self.streaming.is_empty() {
            self.lines
                .push(Entry::Assistant(std::mem::take(&mut self.streaming).into()));
        }
        self.request_started = None;
        self.phase = None;
    }
    fn expire_flash(&mut self) -> bool {
        self.flash
            .take_if(|(_, at)| at.elapsed() >= Duration::from_secs(2))
            .is_some()
    }

    fn copy_selected_text(&mut self, text: &str) {
        let message = match sessions::copy_text(text) {
            Ok(()) => "Copied!".to_owned(),
            Err(error) => format!("Copy failed: {error}"),
        };
        self.flash = Some((message, Instant::now()));
    }

    fn keyboard_selection_text(&self, args: &Cli, keys: &Keys, key: KeyEvent) -> Option<String> {
        if args.tui_mode != Some(TuiMode::Regular)
            && (keys.matches("tui.input.copy", key)
                || (keys.matches("app.message.copy", key)
                    && args.settings.boolean("fullscreenCopyOnSelect") == Some(false)))
        {
            // A highlighted range can trim to empty. A real copy attempt,
            // including one that reports an error, consumes the shortcut.
            self.mouse.text()
        } else {
            None
        }
    }

    fn fullscreen_wheel_lines(&self, args: &Cli) -> Option<u64> {
        self.live_fullscreen_wheel_lines.unwrap_or_else(|| {
            settings_wheel_lines(&args.settings.value()["fullscreenWheelScrollLines"])
        })
    }

    fn fullscreen_mouse(&mut self, event: MouseEvent, args: &Cli) -> bool {
        self.fullscreen_mouse_with_copy(event, args, Self::copy_selected_text)
    }

    fn fullscreen_mouse_with_copy(
        &mut self,
        event: MouseEvent,
        args: &Cli,
        copy: impl FnOnce(&mut Self, &str),
    ) -> bool {
        if self.picker.is_some() || self.dialog().is_some() {
            return false;
        }
        let now = Instant::now();
        let scrollbar = args.settings.string("fullscreenScrollbar") != Some("hidden")
            && self.viewport.scrollbar().is_some();
        let on_scrollbar = scrollbar
            && self.fullscreen_width > 1
            && usize::from(event.column) + 1 >= self.fullscreen_width
            && self.mouse.contains_row(event.row);
        match event.kind {
            MouseEventKind::ScrollUp | MouseEventKind::ScrollDown
                if self.mouse.contains_row(event.row) =>
            {
                self.link_press = None;
                let direction = if event.kind == MouseEventKind::ScrollUp {
                    -1
                } else {
                    1
                };
                let fixed_lines = self.fullscreen_wheel_lines(args).map(|lines| lines as f64);
                let lines = self.wheel.lines(direction, fixed_lines, now);
                let multiplier = if event.modifiers.contains(KeyModifiers::ALT) {
                    5
                } else {
                    1
                };
                self.viewport.scroll_by(direction * lines * multiplier);
                self.scrollbar_activity = Some(now);
            }
            MouseEventKind::Down(MouseButton::Left) if on_scrollbar => {
                self.link_press = None;
                self.mouse.clear();
                self.scrollbar_dragging = true;
                self.viewport
                    .seek_scrollbar(self.mouse.relative_row(event.row));
                self.scrollbar_activity = Some(now);
            }
            MouseEventKind::Drag(MouseButton::Left) if self.scrollbar_dragging => {
                self.viewport
                    .seek_scrollbar(self.mouse.relative_row(event.row));
                self.scrollbar_activity = Some(now);
            }
            MouseEventKind::Up(MouseButton::Left) if self.scrollbar_dragging => {
                self.scrollbar_dragging = false;
                self.scrollbar_activity = Some(now);
            }
            MouseEventKind::Moved if on_scrollbar => {
                self.scrollbar_activity = Some(now);
            }
            MouseEventKind::Down(MouseButton::Right) if self.search.is_none() => {
                self.link_press = None;
                self.paste_clipboard(args);
            }
            MouseEventKind::Down(MouseButton::Left) if self.search.is_none() => {
                self.panel_press = event
                    .modifiers
                    .is_empty()
                    .then(|| self.panel_at(event.row))
                    .flatten()
                    .map(|id| (id, event.column, event.row));
                let single = self.mouse.press(event.column, event.row, now);
                if self.hyperlink_at(event.column, event.row).is_some() {
                    self.panel_press = None;
                }
                self.link_press = (single && event.modifiers.is_empty())
                    .then(|| self.hyperlink_at(event.column, event.row))
                    .flatten()
                    .map(|url| (url.to_owned(), event.column, event.row));
            }
            MouseEventKind::Drag(MouseButton::Left) if self.search.is_none() => {
                self.panel_press = None;
                self.link_press = None;
                self.mouse.drag(event.column, event.row);
            }
            MouseEventKind::Up(MouseButton::Left) if self.search.is_none() => {
                let tools_expanded = self.expand_tools;
                let thinking_expanded = !self.hide_thinking;
                if let Some(url) = self.released_link(event.column, event.row) {
                    self.panel_press = None;
                    self.mouse.clear_gesture();
                    tokio::spawn(async move {
                        let _ = pi_rs_workbench::oauth_callback::open_browser(&url).await;
                    });
                } else if let Some((panel, column, row)) = self.panel_press.take()
                    && (column, row) == (event.column, event.row)
                    && self.panel_at(row) == Some(panel)
                    && let Some(expanded) = self.panel_expansion(panel)
                {
                    let default_expanded = match panel {
                        TranscriptPanel::Thinking(_) | TranscriptPanel::StreamingThinking => {
                            thinking_expanded
                        }
                        _ => tools_expanded,
                    };
                    *expanded = Some(!expanded.unwrap_or(default_expanded));
                    self.mouse.clear();
                } else if self.mouse.release(event.column, event.row)
                    && args.settings.boolean("fullscreenCopyOnSelect") != Some(false)
                    && let Some(text) = self.mouse.text()
                {
                    copy(self, &text);
                }
            }
            _ => return false,
        }
        true
    }

    fn hyperlink_at(&self, column: u16, row: u16) -> Option<&str> {
        self.link_rows
            .iter()
            .find(|(y, _)| *y == row)?
            .1
            .iter()
            .find(|(columns, _)| columns.contains(&usize::from(column)))
            .map(|(_, url)| url.as_ref())
    }

    fn released_link(&mut self, column: u16, row: u16) -> Option<String> {
        let (url, pressed_column, pressed_row) = self.link_press.take()?;
        ((column, row) == (pressed_column, pressed_row)
            && self.hyperlink_at(column, row) == Some(url.as_str()))
        .then_some(url)
    }

    fn cache_links(&mut self, lines: &[Line], start_row: usize, width: usize) {
        self.link_rows.clear();
        for (row, line) in lines.iter().enumerate() {
            let links = line.link_ranges(width);
            if !links.is_empty() {
                self.link_rows.push(((row + start_row) as u16, links));
            }
        }
    }

    fn prompt_rows(
        &mut self,
        args: &Cli,
        width: usize,
        height: usize,
    ) -> (Vec<String>, usize, usize) {
        let padding = args
            .settings
            .editor_padding()
            .min(width.saturating_sub(1) / 2);
        self.editor_width = width - 2 * padding;
        self.editor_page = (height * 3 / 10)
            .max(5)
            .min(height.saturating_sub(5).max(1));
        let (mut rows, cursor, column) = self
            .editor
            .visible_rows(self.editor_width, self.editor_page);
        if self.editor.text.is_empty()
            && self.draft_images.is_empty()
            && self.dialog().is_none()
            && self.picker.is_none()
            && let Some(placeholder) = self
                .extension_chrome
                .editor
                .as_ref()
                .and_then(|editor| editor.component.placeholder.as_ref())
            && let Some(row) = rows.first_mut()
        {
            *row = clip(placeholder, self.editor_width);
        }
        if padding > 0 {
            let left = " ".repeat(padding);
            for row in &mut rows {
                row.insert_str(0, &left);
            }
        }
        (rows, cursor, column + padding)
    }

    fn radius_intro_blocked(&self) -> bool {
        self.dialog().is_some() || self.picker.is_some() || self.search.is_some()
    }

    fn start_radius_intro(&mut self, args: &Cli) -> bool {
        if args.tui_mode == Some(TuiMode::Regular)
            || self.radius_intro.is_some()
            || self.radius_intro_blocked()
        {
            return false;
        }
        let configured = radius_auth::Gateway::configured_origin().is_ok_and(|origin| {
            args.model_credential_for(
                &Provider::Radius,
                radius_auth::model_endpoint(&origin).as_str(),
            )
            .is_some_and(|credential| {
                !matches!(credential, super::model_auth::Credential::Invalid)
                    && credential
                        .literal()
                        .is_none_or(super::model_auth::valid_key)
            }) || radius_auth::Gateway::configured()
                .and_then(|gateway| gateway.has_credential())
                .unwrap_or(false)
        });
        self.radius_intro = Some(RadiusIntro {
            started: Instant::now(),
            exiting: None,
            offer_login: !configured,
            pressed: false,
        });
        true
    }

    fn write_radius_url_copy(&mut self, out: &mut impl Write) -> Result<()> {
        if let Some(sequence) = self
            .dialog_mut()
            .and_then(crate::ui::dialog::Dialog::take_authorization_url_osc52)
        {
            out.write_all(sequence.as_bytes())?;
        }
        Ok(())
    }

    fn apply_regular_overlay(active: &mut Vec<Line>, overlay: Vec<Line>, width: usize) {
        if !overlay.is_empty() {
            // Composite only the mutable body. Popup rows must never become history.
            let covered = 0..overlay.len();
            let columns = 0..width;
            for (row, line) in active.iter_mut().enumerate() {
                if line
                    .image
                    .as_ref()
                    .is_some_and(|image| image.intersects(row, &covered, &columns))
                {
                    line.image = None;
                }
            }
            active.splice(..covered.end.min(active.len()), overlay);
        }
    }

    fn take_ready_edit_previews<'a>(
        entries: &mut [Entry],
        lines: impl IntoIterator<Item = &'a Line>,
        covered: bool,
    ) -> BTreeSet<uuid::Uuid> {
        let presented: BTreeSet<_> = lines
            .into_iter()
            .filter_map(|line| line.edit_preview_frame)
            .collect();
        let mut ready = BTreeSet::new();
        // A picker, dialog or search may keep the preview out of view indefinitely.
        if covered || !presented.is_empty() {
            for entry in entries {
                if let Entry::Tool { parts, .. } = entry {
                    for part in parts {
                        if let ToolPart::EditPreview { awaiting_frame, .. } = part
                            && let Some(operation) = *awaiting_frame
                            && (covered || presented.contains(&operation))
                        {
                            *awaiting_frame = None;
                            ready.insert(operation);
                        }
                    }
                }
            }
        }
        ready
    }

    fn fullscreen_edit_preview_top(lines: &[Line], top: usize, height: usize) -> usize {
        let Some(first) = lines
            .iter()
            .position(|line| line.edit_preview_frame.is_some())
        else {
            return top;
        };
        let operation = lines[first].edit_preview_frame;
        let preview_rows = lines[first..]
            .iter()
            .take(height)
            .rposition(|line| line.edit_preview_frame == operation)
            .map_or(0, |last| last + 1);
        if preview_rows == 0 || (first >= top && first + preview_rows <= top + height) {
            return top;
        }
        // Planned calls can fill the viewport below the edit being previewed.
        // Leave up to two rows of context without changing the stored scroll position.
        first
            .saturating_sub((height - preview_rows).min(2))
            .min(lines.len().saturating_sub(height))
    }

    fn draw(
        &mut self,
        args: &Cli,
        theme: &Theme,
        busy: bool,
        keys: &Keys,
    ) -> Result<DrawOutcome> {
        let _strike_budget = crate::ui::strike::frame_budget();
        self.expand_key = keys.first_binding("app.tools.expand");
        if args.tui_mode == Some(TuiMode::Regular) {
            let ready_edit_previews =
                self.draw_regular(args, theme, busy, keys, terminal::size()?, || {
                    std::io::stdout().lock()
                })?;
            return Ok(DrawOutcome {
                ready_edit_previews,
                ..Default::default()
            });
        }
        self.draw_fullscreen(args, theme, busy, keys, terminal::size, || {
            std::io::stdout().lock()
        })
    }

    fn draw_fullscreen<W: Write>(
        &mut self,
        args: &Cli,
        theme: &Theme,
        busy: bool,
        keys: &Keys,
        mut terminal_size: impl FnMut() -> std::io::Result<(u16, u16)>,
        open_output: impl FnOnce() -> W,
    ) -> Result<DrawOutcome> {
        let color_mode = ColorMode::resolve(args.settings.terminal_true_color());
        let size = terminal_size()?;
        let (width, height) = size;
        let width = usize::from(width.max(1));
        if let Some(intro) = &self.radius_intro {
            let hint = |action| crate::ui::keys::binding_hint(keys.first_binding(action));
            let lines = radius_intro::frame(
                width,
                usize::from(height),
                intro.timing(Instant::now()),
                intro.offer_login,
                &hint("tui.select.confirm"),
                &hint("tui.select.cancel"),
                theme,
            );
            let mut output = FrameWriter::new(
                open_output(),
                !cfg!(windows),
                synchronized_updates_supported(),
            )?;
            queue!(output, Hide)?;
            self.graphics.clear_fullscreen_frame(&mut output)?;
            for row in 0..height {
                queue!(output, MoveTo(0, row))?;
                if let Some(line) = lines.get(usize::from(row)) {
                    line.draw(&mut output, width, color_mode)?;
                } else {
                    queue!(output, Clear(ClearType::UntilNewLine))?;
                }
            }
            output.finish()?;
            return Ok(Default::default());
        }
        self.fullscreen_width = width;
        let scrollbar_mode = args
            .settings
            .string("fullscreenScrollbar")
            .unwrap_or("auto");
        let height = usize::from(height.max(1));
        let hardware_cursor = args.settings.show_hardware_cursor();
        let dialog = self.dialog().is_some();
        let modal = self.picker.is_some() || dialog;
        let searching = !modal && self.search.is_some();
        // Errors and omission notices also need visible rows before acknowledgement.
        let awaiting_edit_preview = self.lines.iter().rev().any(|entry| {
            matches!(entry, Entry::Tool { finished: false, parts, .. }
                if parts.iter().any(|part| matches!(part, ToolPart::EditPreview {
                    awaiting_frame: Some(_), ..
                })))
        });
        let previewing = awaiting_edit_preview && !modal && !searching;
        // Auto scrollbars normally overlay the last cell. A live edit
        // preview must keep its authorized filename readable until the
        // frame is acknowledged, even with zero output padding.
        let reserve_scrollbar =
            scrollbar_mode == "always" || (previewing && scrollbar_mode == "auto");
        let body_width = width - usize::from(reserve_scrollbar && width > 1);
        let min_body = if searching {
            Search::OVERLAY_HEIGHT
        } else if modal {
            3
        } else if previewing {
            // Fit the authorized heading and both sides of a replacement.
            3
        } else {
            1
        };
        // Give focused controls their rows before fitting the inactive editor
        // and its borders. In the transcript, keep the editor on screen.
        let dock_space = if modal || searching {
            height.saturating_sub(min_body)
        } else {
            height
        };
        let (mut prompt, cursor_row, column) = self.prompt_rows(args, width, height);
        prompt.truncate(dock_space);
        let prompt_height = prompt.len();
        let top_border = usize::from(height > 1 && dock_space > prompt_height);
        let bottom_border = usize::from(height > 3 && dock_space > prompt_height + top_border);
        let dock_height = prompt_height + top_border + bottom_border;
        let chrome_space = height.saturating_sub(dock_height + min_body);
        let limit_chrome = height < 7 || modal || searching || previewing;
        let footer_limit = chrome_space.saturating_sub(usize::from(!modal));
        let mut footer = self.footer_lines(args, theme, width, footer_limit, true);
        if limit_chrome {
            footer.truncate(footer_limit);
        }
        let header_limit = chrome_space.saturating_sub(footer.len());
        let mut header = self.header_lines(args, theme, width, header_limit, true);
        if limit_chrome {
            header.truncate(header_limit);
        }
        let header_rows = header.len();
        if self.fullscreen_header_rows != header_rows
            && let Some(picker) = &mut self.picker
        {
            picker.clear_mouse_press();
        }
        self.fullscreen_header_rows = header_rows;
        let available = height.saturating_sub(dock_height + header_rows + footer.len());
        // Lay out the focused picker before the dock takes any of its rows.
        let picker = self.picker.as_ref().filter(|_| !dialog);
        let picker_lines =
            picker.map(|picker| picker.render_in_terminal(theme, width, available, height, keys));
        let widget_space =
            available.saturating_sub(min_body.max(picker_lines.as_ref().map_or(0, Vec::len)));
        let (above, below) = if dialog {
            (Vec::new(), Vec::new())
        } else {
            let mut below = self.widget_lines(theme, width, pi_rs::WidgetPlacement::BelowEditor);
            below.truncate(
                height
                    .saturating_sub(dock_height + 2 + footer.len())
                    .min(widget_space),
            );
            let mut above = self.widget_lines(theme, width, pi_rs::WidgetPlacement::AboveEditor);
            above.truncate(widget_space - below.len());
            if !modal && !searching {
                self.durable_queue.append(
                    &mut above,
                    theme,
                    self.durable_queue.dequeue_binding(self, args, keys),
                    width,
                    widget_space - below.len(),
                );
            }
            (above, below)
        };
        let body_height = available.saturating_sub(above.len() + below.len());
        let output = TranscriptOptions {
            edit_preview_height: previewing.then_some(body_height),
            ..self.transcript_options(args, false)
        };
        if let Some(picker) = picker {
            picker.limit_mouse_height(body_height);
        }
        let mut lines = Vec::new();
        let mut prompts = Vec::new();
        let mut panels = Vec::new();
        for (index, entry) in self.lines.iter().enumerate() {
            if matches!(entry, Entry::User(_) | Entry::Skill { .. }) {
                prompts.push(lines.len());
            }
            let start = lines.len();
            lines.extend(entry.render(
                theme,
                body_width,
                self.expand_tools,
                !self.hide_thinking,
                output,
            ));
            match entry {
                Entry::Summary { id, .. } => panels.push((
                    start..lines.len().saturating_sub(1),
                    TranscriptPanel::Summary(*id),
                )),
                Entry::Skill { .. } => {
                    let panel_height = lines[start..]
                        .iter()
                        .take_while(|line| line.background == Some(theme.color("customMessageBg")))
                        .count();
                    panels.push((start..start + panel_height, TranscriptPanel::Skill(index)));
                }
                Entry::Thinking { .. } if lines.len() > start => panels.push((
                    start..lines.len().saturating_sub(1),
                    TranscriptPanel::Thinking(index),
                )),
                _ => {}
            }
        }
        if !self.thinking.is_empty() {
            let start = lines.len();
            lines.extend(self.render_live_markdown(args, theme, body_width, true));
            if lines.len() > start {
                panels.push((
                    start..lines.len().saturating_sub(1),
                    TranscriptPanel::StreamingThinking,
                ));
            }
        }
        if !self.streaming.is_empty() {
            lines.extend(self.render_live_markdown(args, theme, body_width, false));
        }
        for entry in self.streaming_tool_entries() {
            lines.extend(entry.render(
                theme,
                body_width,
                self.expand_tools,
                !self.hide_thinking,
                output,
            ));
        }
        if let Some(picker_lines) = picker_lines {
            lines = picker_lines;
        }
        let modal_cursor = if let Some(dialog) = self.dialog() {
            lines = dialog.render(theme, width, body_height, keys);
            dialog.cursor(width, body_height)
        } else {
            self.picker
                .as_ref()
                .and_then(|picker| picker.input_cursor(width, available))
        }
        .filter(|(row, _)| *row < body_height);
        if !hardware_cursor
            && let Some((row, column)) = modal_cursor
            && let Some(line) = lines.get_mut(row)
        {
            line.mark_cursor(column);
        }
        let start = if modal {
            0
        } else {
            self.viewport.update(lines.len(), body_height, prompts);
            if let Some(search) = &mut self.search
                && let Some(rows) = search.update(&lines, self.viewport.top())
            {
                self.viewport.reveal(rows);
            }
            let top = self.viewport.top();
            if searching {
                top
            } else {
                Self::fullscreen_edit_preview_top(&lines, top, body_height)
            }
        };
        let end = (start + body_height).min(lines.len());
        self.panel_rows.clear();
        self.link_rows.clear();
        if modal {
            self.panel_press = None;
            self.link_press = None;
            self.mouse.clear();
        } else {
            self.panel_rows
                .extend(panels.into_iter().filter_map(|(rows, id)| {
                    let first = rows.start.max(start);
                    let last = rows.end.min(end);
                    (first < last)
                        .then(|| (header_rows + first - start..header_rows + last - start, id))
                }));
            self.mouse
                .update(&lines, start, header_rows..header_rows + body_height);
            self.cache_links(&lines[start..end], header_rows, body_width);
            if let Some(search) = &self.search {
                search.highlight(&mut lines, start..end, theme);
            } else {
                self.mouse.highlight(&mut lines, start..end);
            }
        }
        let search_overlay = self.search.as_ref().filter(|_| !modal).map(|search| {
            let search_width = (width * 2 / 5).max(32).min(width.saturating_sub(2).max(1));
            let left = width.saturating_sub(search_width + 1);
            let top = usize::from(body_height > Search::OVERLAY_HEIGHT);
            let (mut lines, cursor_row, cursor_column) = search.overlay(theme, keys, search_width);
            if !hardware_cursor && let Some(line) = lines.get_mut(cursor_row) {
                line.mark_cursor(cursor_column);
            }
            lines.truncate(body_height);
            (
                top..top + lines.len(),
                left..left + search_width,
                lines,
                cursor_row,
                cursor_column,
            )
        });
        let mut out = FrameWriter::new(
            open_output(),
            !cfg!(windows),
            synchronized_updates_supported(),
        )?;
        let status = self.border_status(args, busy, Instant::now(), width, keys);
        queue!(out, Hide)?;
        self.graphics.clear_fullscreen_frame(&mut out)?;
        for (row, line) in header.iter().enumerate() {
            queue!(out, MoveTo(0, row as u16))?;
            line.draw(&mut out, width, color_mode)?;
        }
        for (row, line) in lines[start..end].iter().enumerate() {
            queue!(out, MoveTo(0, (row + header_rows) as u16))?;
            line.draw(&mut out, if modal { width } else { body_width }, color_mode)?;
            let covered = search_overlay.as_ref().is_some_and(|(rows, columns, ..)| {
                line.image
                    .as_ref()
                    .is_some_and(|image| image.intersects(row, rows, columns))
            });
            if !covered {
                self.graphics.paint(
                    line,
                    &mut out,
                    row,
                    images::visible_rows(&lines[start + row..end]),
                )?;
            }
        }
        if !modal
            && width > 1
            && (scrollbar_mode == "always"
                || (scrollbar_mode == "auto"
                    && (self.scrollbar_activity.is_some() || self.scrollbar_dragging)))
            && let Some(thumb) = self.viewport.scrollbar_at(start)
        {
            for row in 0..body_height {
                let (glyph, role) = if thumb.contains(&row) {
                    (
                        if self.scrollbar_dragging {
                            "█"
                        } else {
                            "┃"
                        },
                        "scrollbarThumb",
                    )
                } else {
                    ("│", "scrollbarTrack")
                };
                queue!(out, MoveTo((width - 1) as u16, (row + header_rows) as u16))?;
                Line::themed(glyph, theme, role).draw(&mut out, 1, color_mode)?;
            }
        }
        // Widget rows belong to the input dock, outside transcript navigation and clipping.
        for (row, line) in above.iter().enumerate() {
            queue!(out, MoveTo(0, (header_rows + body_height + row) as u16))?;
            line.draw(&mut out, width, color_mode)?;
        }
        let footer_row = height - footer.len();
        let prompt_start = footer_row - bottom_border - below.len() - prompt_height;
        if top_border > 0 {
            queue!(out, MoveTo(0, (prompt_start - 1) as u16))?;
            self.input_border(&status, width, theme)
                .draw(&mut out, width, color_mode)?;
        }
        for (row, line) in prompt.iter().enumerate() {
            queue!(out, MoveTo(0, (prompt_start + row) as u16))?;
            let mut line = Line::themed(line, theme, "text");
            if row == cursor_row && !hardware_cursor && !modal && self.search.is_none() {
                line.mark_cursor(column);
            }
            line.draw(&mut out, width, color_mode)?;
        }
        for (row, line) in below.iter().enumerate() {
            queue!(
                out,
                MoveTo(0, (prompt_start + prompt_height + row) as u16)
            )?;
            line.draw(&mut out, width, color_mode)?;
        }
        if bottom_border > 0 {
            queue!(out, MoveTo(0, (footer_row - 1) as u16))?;
            Line::themed(&"─".repeat(width), theme, "border").draw(&mut out, width, color_mode)?;
        }
        for (row, line) in footer.iter().enumerate() {
            queue!(out, MoveTo(0, (footer_row + row) as u16))?;
            line.draw(&mut out, width, color_mode)?;
        }
        if let Some((rows, columns, overlay, cursor_row, cursor_column)) = search_overlay {
            let left = columns.start;
            let top = header_rows + rows.start;
            for (row, line) in overlay.iter().enumerate() {
                queue!(out, MoveTo(left as u16, (top + row) as u16))?;
                line.draw(&mut out, columns.len(), color_mode)?;
            }
            if cursor_row < body_height {
                queue!(
                    out,
                    MoveTo((left + cursor_column) as u16, (top + cursor_row) as u16)
                )?;
                if hardware_cursor {
                    queue!(out, Show)?;
                }
            }
        } else if let Some((row, column)) = modal_cursor {
            queue!(out, MoveTo(column as u16, (row + header_rows) as u16))?;
            if hardware_cursor {
                queue!(out, Show)?;
            }
        } else if !modal {
            queue!(
                out,
                MoveTo(column as u16, (prompt_start + cursor_row) as u16)
            )?;
            if hardware_cursor {
                queue!(out, Show)?;
            }
        }
        self.write_radius_url_copy(&mut out)?;
        out.finish()?;
        if !awaiting_edit_preview {
            return Ok(DrawOutcome::default());
        }
        // A resize can make the flushed rows land outside the visible transcript.
        // Keep the acknowledgement pending until a frame at the new size is drawn.
        if terminal_size().ok() != Some(size) {
            return Ok(DrawOutcome {
                redraw: true,
                ..Default::default()
            });
        }
        Ok(DrawOutcome {
            ready_edit_previews: Self::take_ready_edit_previews(
                &mut self.lines,
                &lines[start..end],
                body_height > 0 && (modal || searching),
            ),
            redraw: false,
        })
    }
    fn finish_regular(&mut self) -> Result<()> {
        if self.regular.started {
            execute!(
                std::io::stdout(),
                MoveDown(
                    self.regular
                        .region_height
                        .saturating_sub(self.regular.cursor_row + 1) as u16
                ),
                MoveToColumn(0),
                Print("\r\n")
            )?;
            self.regular.started = false;
        }
        Ok(())
    }

    #[cfg(unix)]
    fn suspend_terminal(
        &mut self,
        terminal: &mut Option<Terminal>,
        args: &Cli,
        resume: Option<&mut super::program_resume::Reporter>,
    ) -> Result<()> {
        if args.tui_mode == Some(TuiMode::Regular) {
            self.finish_regular()?;
        }
        if let Err(error) = Terminal::suspend(terminal, args.tui_mode, self.graphics.cleanup()) {
            self.append(&error.to_string());
        }
        if let Some(reporter) = resume {
            reporter.report(args, true)?;
        }
        if self.graphics.enabled() {
            images::query_cell_size()?;
        }
        self.graphics.reset();
        self.regular.redraw = true;
        self.regular.started = false;
        Ok(())
    }

    fn transcript_options<'a>(&'a self, args: &'a Cli, streaming: bool) -> TranscriptOptions<'a> {
        TranscriptOptions {
            hidden_thinking_label: self.extension_chrome.hidden_thinking_label.as_deref(),
            code_block_indent: Some(args.settings.code_block_indent()),
            link_cwd: Some(&args.workspace),
            ..self.base_transcript_options(args, streaming)
        }
    }

    fn base_transcript_options(&self, args: &Cli, streaming: bool) -> TranscriptOptions<'static> {
        let hyperlinks = if let Some(enabled) = args.settings.terminal_hyperlinks() {
            self.detected_hyperlinks.set(None);
            enabled
        } else if let Some(detected) = self.detected_hyperlinks.get() {
            detected
        } else {
            let detected = crate::ui::render::detect_terminal_hyperlinks();
            self.detected_hyperlinks.set(Some(detected));
            detected
        };
        TranscriptOptions {
            hidden_thinking_label: None,
            code_block_indent: None,
            hyperlinks,
            link_cwd: None,
            show_link_urls: args.settings.show_link_urls(),
            notices: args.settings.notices(),
            inline_images: self.inline_image_options(args),
            padding: args.settings.output_padding(),
            expand_key: self.expand_key,
            edit_preview_height: None,
            mermaid: match (args.settings.mermaid_mode(), streaming) {
                ("off", _) | ("final", true) => Mermaid::Off,
                (_, true) => Mermaid::Streaming,
                (_, false) => Mermaid::Final,
            },
        }
    }

    fn inline_image_options(&self, args: &Cli) -> Option<(images::Protocol, usize)> {
        self.graphics
            .protocol()
            .filter(|_| args.settings.show_terminal_images())
            .map(|protocol| (protocol, args.settings.terminal_image_width()))
    }

    fn update_image_protocol(&mut self, args: &Cli, terminal: Option<&Terminal>) -> Result<bool> {
        let previous = self.graphics.protocol();
        let protocol = self
            .graphics
            .resolve_protocol(args.settings.terminal_image_override());
        if protocol == previous {
            return Ok(false);
        }
        let fullscreen = terminal.map_or(args.tui_mode != Some(TuiMode::Regular), |terminal| {
            terminal.alternate
        });
        self.graphics
            .set_protocol(protocol, fullscreen, &mut std::io::stdout().lock())?;
        if previous.is_none() && protocol.is_some() {
            images::query_cell_size()?;
        }
        Ok(true)
    }

    fn debug_log(&self, args: &Cli, theme: &Theme, width: usize, height: usize) -> Result<String> {
        let width = width.max(1);
        let options = self.transcript_options(args, false);
        let mut lines: Vec<Line> = self
            .lines
            .iter()
            .flat_map(|entry| {
                entry.render(
                    theme,
                    width,
                    self.expand_tools,
                    !self.hide_thinking,
                    options,
                )
            })
            .collect();
        if !self.thinking.is_empty() {
            lines.extend(
                Entry::Thinking {
                    text: self.streaming_markdown(true),
                    expanded: self.thinking_expanded,
                }
                .render(
                    theme,
                    width,
                    false,
                    !self.hide_thinking,
                    self.transcript_options(args, true),
                ),
            );
        }
        if !self.streaming.is_empty() {
            lines.extend(Entry::Assistant(self.streaming_markdown(false)).render(
                theme,
                width,
                false,
                true,
                self.transcript_options(args, true),
            ));
        }
        for entry in self.streaming_tool_entries() {
            lines.extend(entry.render(
                theme,
                width,
                self.expand_tools,
                !self.hide_thinking,
                options,
            ));
        }
        lines.extend(self.widget_lines(theme, width, pi_rs::WidgetPlacement::AboveEditor));
        for row in wrap(&self.editor.text, width) {
            lines.push(Line::themed(&row, theme, "text"));
        }
        lines.extend(self.widget_lines(theme, width, pi_rs::WidgetPlacement::BelowEditor));
        lines.push(Line::themed(
            &args.workspace.display().to_string(),
            theme,
            "dim",
        ));
        lines.push(Line::themed(&self.model_display(args), theme, "dim"));
        let session = Session::snapshot(&args.session)?;
        let (messages, _) = super::rpc_messages::snapshot(&session);
        let color_mode = ColorMode::resolve(args.settings.terminal_true_color());
        let mut output = format!(
            "Debug output at {}\nTerminal: {}x{}\nTotal lines: {}\n\n=== All rendered lines with visible widths ===\n",
            chrono::Utc::now().to_rfc3339(),
            width,
            height,
            lines.len()
        );
        for (index, line) in lines.iter().enumerate() {
            let mut rendered = Vec::new();
            line.draw(&mut rendered, width, color_mode)?;
            let rendered = String::from_utf8_lossy(&rendered);
            output.push_str(&format!(
                "[{index}] (w={width}) {}\n",
                serde_json::to_string(&*rendered)?
            ));
        }
        output.push_str("\n=== Agent messages (JSONL) ===\n");
        for message in messages {
            output.push_str(&serde_json::to_string(&message)?);
            output.push('\n');
        }
        Ok(output)
    }

    fn write_debug_log(&self, args: &Cli, theme: &Theme) -> Result<PathBuf> {
        let (width, height) = terminal::size()?;
        let content = self.debug_log(args, theme, usize::from(width), usize::from(height))?;
        let directory = crate::config::agent_dir();
        std::fs::create_dir_all(&directory)?;
        let path = directory.join("pi-debug.log");
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&path)?;
        file.write_all(content.as_bytes())?;
        Ok(path)
    }

    fn show_debug_log(&mut self, args: &Cli, theme: &Theme) {
        match self.write_debug_log(args, theme) {
            Ok(path) => self.append(&format!("Debug log written\n{}", path.display())),
            Err(error) => self.append(&format!("Debug log: {error}")),
        }
    }

    fn replay_transcript(&mut self, args: &Cli, theme: &Theme) -> Result<()> {
        let color_mode = ColorMode::resolve(args.settings.terminal_true_color());
        self.graphics.reset();
        let output = TranscriptOptions {
            hidden_thinking_label: self.extension_chrome.hidden_thinking_label.as_deref(),
            code_block_indent: Some(args.settings.code_block_indent()),
            link_cwd: Some(&args.workspace),
            ..self.base_transcript_options(args, false)
        };
        let (width, height) = terminal::size()?;
        let width = usize::from(width.max(1));
        let mut out = std::io::stdout().lock();
        queue!(out, MoveToColumn(0), Print("\r\n"))?;
        for entry in &self.lines {
            for line in entry.render(theme, width, self.expand_tools, !self.hide_thinking, output) {
                line.draw(&mut out, width, color_mode)?;
                self.graphics
                    .paint_history(&line, &mut out, usize::from(height))?;
                queue!(out, Print("\r\n"))?;
            }
        }
        out.flush()?;
        Ok(())
    }

    fn regular_overlay(
        &self,
        args: &Cli,
        theme: &Theme,
        width: usize,
        dialog_height: usize,
        terminal_height: usize,
        keys: &Keys,
    ) -> RegularOverlay {
        if let Some(dialog) = self.dialog() {
            return RegularOverlay {
                widgets: Vec::new(),
                rows: dialog.render(theme, width, dialog_height, keys),
                cursor: dialog.cursor(width, dialog_height),
            };
        }

        let mut widgets = self.widget_lines(theme, width, pi_rs::WidgetPlacement::AboveEditor);
        let minimum_rows = self.picker.as_ref().map_or(0, Picker::minimum_visible_rows);
        widgets.truncate(dialog_height.saturating_sub(minimum_rows));
        if self.picker.is_none() {
            self.durable_queue.append(
                &mut widgets,
                theme,
                self.durable_queue.dequeue_binding(self, args, keys),
                width,
                dialog_height.saturating_sub(1),
            );
        }
        let keep = dialog_height - widgets.len();
        let (rows, cursor) = if let Some(picker) = &self.picker {
            let picker_height = if minimum_rows > 0 {
                keep
            } else {
                dialog_height
            };
            let mut rows =
                picker.render_in_terminal(theme, width, picker_height, terminal_height, keys);
            let clipped = rows.len().saturating_sub(keep);
            rows.drain(..clipped);
            let cursor = picker
                .input_cursor(width, picker_height)
                .and_then(|(row, column)| row.checked_sub(clipped).map(|row| (row, column)))
                .filter(|(row, _)| *row < keep);
            (rows, cursor)
        } else {
            (Vec::new(), None)
        };
        RegularOverlay {
            widgets,
            rows,
            cursor,
        }
    }

    fn draw_regular<W: Write>(
        &mut self,
        args: &Cli,
        theme: &Theme,
        busy: bool,
        keys: &Keys,
        (width, height): (u16, u16),
        open_output: impl FnOnce() -> W,
    ) -> Result<BTreeSet<uuid::Uuid>> {
        let color_mode = ColorMode::resolve(args.settings.terminal_true_color());
        let width = usize::from(width.max(1));
        let screen_rows = usize::from(height.max(1));
        let height = screen_rows.max(7);
        let hardware_cursor = args.settings.show_hardware_cursor();
        let base_output = self.base_transcript_options(args, false);
        let layout = RegularLayout {
            color_mode,
            width,
            height: screen_rows,
            cell: images::cell_dimensions(),
            theme: theme.clone(),
            expand_tools: self.expand_tools,
            hide_thinking: self.hide_thinking,
            output: base_output,
            code_block_indent: args.settings.code_block_indent().to_owned(),
            link_cwd: args.workspace.clone(),
        };
        // An image setting can change without affecting any rows in the
        // restored transcript. Keep scrollback in that case.
        if let Some(previous) = &mut self.regular.layout
            && previous.output.inline_images != layout.output.inline_images
            && self.graphics.regular_image_protocol().is_none()
            && (layout.output.inline_images.is_none()
                || !self
                    .lines
                    .iter()
                    .take(self.regular.committed)
                    .any(|entry| entry.has_inline_images(self.expand_tools)))
        {
            previous.output.inline_images = layout.output.inline_images;
        }
        let stale_iterm2 = self.graphics.regular_image_protocol() == Some(images::Protocol::Iterm2)
            && self.graphics.protocol() != Some(images::Protocol::Iterm2);
        let redraw = stale_iterm2
            || (!self.regular.started && !self.regular.live_prefix.is_empty())
            || (self.regular.layout.is_some()
                && (self.regular.redraw
                    || self.regular.layout.as_ref() != Some(&layout)
                    || self.lines.len() < self.regular.committed));
        self.regular.layout = Some(layout);
        self.regular.redraw = false;
        if self.lines.len() < self.regular.committed {
            self.regular.committed = 0;
        }
        let (prompt, cursor, column) = self.prompt_rows(args, width, height);
        let prompt_height = prompt.len();
        let modal = self.picker.is_some() || self.dialog().is_some();
        let min_body = if modal { 3 } else { 1 };
        let footer_limit = height.saturating_sub(prompt_height + 2 + min_body);
        let mut footer = self.footer_lines(args, theme, width, footer_limit, false);
        if modal {
            footer.truncate(footer_limit);
        }
        let editor_region = prompt_height + 2 + footer.len();
        let mut below = self.widget_lines(theme, width, pi_rs::WidgetPlacement::BelowEditor);
        below.truncate(height.saturating_sub(editor_region + min_body.max(2)));
        if self.dialog().is_some() {
            below.clear();
        }
        let output = TranscriptOptions {
            hidden_thinking_label: self.extension_chrome.hidden_thinking_label.as_deref(),
            code_block_indent: Some(args.settings.code_block_indent()),
            link_cwd: Some(&args.workspace),
            ..base_output
        };
        let render_entry = |entry: &Entry| {
            entry.render(theme, width, self.expand_tools, !self.hide_thinking, output)
        };
        let committing = !busy && !modal;
        // A status can be replaced and a cache warming receipt can accumulate cost.
        let trailing_warm = args.settings.notices().shows(NoticeKind::CacheWarming)
            && matches!(self.lines.last(), Some(Entry::CacheWarm { .. }));
        let warm_fits = trailing_warm && self.lines.last().is_some_and(|entry| {
            let body_rows = height.saturating_sub(editor_region + below.len());
            let above = self.widget_lines(theme, width, pi_rs::WidgetPlacement::AboveEditor);
            render_entry(entry).len() <= body_rows.saturating_sub(above.len())
                && self.regular.live_cache_warm != self.lines.len().checked_sub(1)
        });
        let mutable_tail = warm_fits || matches!(self.lines.last(), Some(Entry::Status(_)));
        let commit_end = if committing {
            (self.lines.len() - usize::from(mutable_tail)).max(self.regular.committed)
        } else {
            self.regular.committed
        };
        // Use one rendering for the comparison, shrink check, and output.
        // A time-bounded Markdown renderer may produce different rows on retry.
        let pending: Vec<_> = self.lines[self.regular.committed..commit_end]
            .iter()
            .flat_map(render_entry)
            .collect();
        let mut active = Vec::new();
        let mut warm_start = None;
        for (offset, entry) in self.lines[commit_end..].iter().enumerate() {
            if trailing_warm && commit_end + offset + 1 == self.lines.len() {
                warm_start = Some(active.len());
            }
            active.extend(render_entry(entry));
        }
        if !committing {
            active.extend(self.render_live_markdown(args, theme, width, true));
            // An assistant record can clear the live text before the turn settles.
            if !self.streaming.is_empty() {
                active.extend(self.render_live_markdown(args, theme, width, false));
            }
            for entry in self.streaming_tool_entries() {
                active.extend(render_entry(&entry));
            }
        }
        let dialog_height = height - editor_region - below.len();
        let RegularOverlay {
            widgets,
            rows: overlay,
            cursor: modal_cursor,
        } = self.regular_overlay(args, theme, width, dialog_height, height, keys);
        let keep = dialog_height - widgets.len();
        let mut hidden = active.len().saturating_sub(keep);
        // Compare against the untrimmed rows: offscreen Markdown changes still
        // need a redraw, even if the editor now leaves more room for the body.
        let transcript = if committing { &pending } else { &active };
        let live_prefix_changed = !self.regular.live_prefix_matches(transcript);
        let mut live_prefix_len = 0;
        if !committing {
            live_prefix_len = images::history_boundary(&active, hidden);
        }
        let projected_region = (active.len() - hidden).max(overlay.len())
            + widgets.len()
            + editor_region
            + below.len();
        let projected_rows =
            self.regular.committed_rows + pending.len() + live_prefix_len + projected_region;
        let redraw = redraw
            || live_prefix_changed
            || (args.settings.clear_terminal_on_shrink()
                && !modal
                && projected_rows < self.regular.max_rows);
        if !redraw && !committing {
            // More room under a shorter editor does not invalidate matching
            // rows already in scrollback. Keep the mutable region after them.
            let already_written = self.regular.live_prefix.len();
            hidden = hidden.max(already_written);
            live_prefix_len = live_prefix_len.max(already_written);
        }
        let live_prefix: Vec<_> = active.drain(..hidden).take(live_prefix_len).collect();
        Self::apply_regular_overlay(&mut active, overlay, width);
        active.extend(widgets);
        if !hardware_cursor
            && let Some((row, column)) = modal_cursor
            && let Some(line) = active.get_mut(row)
        {
            line.mark_cursor(column);
        }
        let region_height = active.len() + editor_region + below.len();
        let mut out = FrameWriter::new(
            open_output(),
            !cfg!(windows),
            synchronized_updates_supported(),
        )?;
        if redraw {
            self.graphics.purge_regular_transcript(&mut out)?;
        }
        if !redraw {
            self.graphics.clear_active(&mut out)?;
        }
        queue!(out, Hide, MoveToColumn(0))?;
        if self.regular.started && !redraw {
            queue!(
                out,
                MoveUp(self.regular.cursor_row as u16),
                Clear(ClearType::FromCursorDown)
            )?;
        } else {
            queue!(out, Print("\r\n"))?;
            if self.regular.committed == 0 || redraw {
                for line in self.header_lines(args, theme, width, 16, false) {
                    line.draw(&mut out, width, color_mode)?;
                    queue!(out, Print("\r\n"))?;
                }
            }
        }
        if redraw {
            self.regular.committed_rows = 0;
            self.regular.live_prefix.clear();
            for line in self.lines[..self.regular.committed]
                .iter()
                .flat_map(render_entry)
            {
                line.draw(&mut out, width, color_mode)?;
                self.graphics.paint_history(&line, &mut out, screen_rows)?;
                queue!(out, Print("\r\n"))?;
                self.regular.committed_rows += 1;
            }
        }
        let already_written = self.regular.live_prefix.len();
        if committing {
            for line in &pending[already_written..] {
                line.draw(&mut out, width, color_mode)?;
                self.graphics.paint_history(line, &mut out, screen_rows)?;
                queue!(out, Print("\r\n"))?;
                self.regular.committed_rows += 1;
            }
            self.regular.committed_rows += already_written;
            self.regular.live_prefix.clear();
            self.regular.committed = commit_end;
        } else {
            // The overlay replaces only mutable rows. Fresh transcript rows
            // can reach scrollback even while a picker or dialog is open.
            for line in &live_prefix[already_written..] {
                line.draw(&mut out, width, color_mode)?;
                self.graphics.paint_history(line, &mut out, screen_rows)?;
                queue!(out, Print("\r\n"))?;
            }
            self.regular.live_prefix = live_prefix;
        }
        self.regular.live_cache_warm = warm_start
            .filter(|start| *start < self.regular.live_prefix.len())
            .and_then(|_| self.lines.len().checked_sub(1));
        let total_rows =
            self.regular.committed_rows + self.regular.live_prefix.len() + region_height;
        self.regular.max_rows = if redraw {
            total_rows
        } else {
            self.regular.max_rows.max(total_rows)
        };
        for (row, line) in active.iter().enumerate() {
            line.draw(&mut out, width, color_mode)?;
            self.graphics.paint_active(
                line,
                &mut out,
                row,
                images::visible_rows(&active[row..]),
            )?;
            queue!(out, Print("\r\n"))?;
        }
        let status = self.border_status(args, busy, Instant::now(), width, keys);
        self.input_border(&status, width, theme)
            .draw(&mut out, width, color_mode)?;
        queue!(out, Print("\r\n"))?;
        for (row, line) in prompt.iter().enumerate() {
            let mut line = Line::themed(line, theme, "text");
            if row == cursor && !hardware_cursor && self.picker.is_none() && self.dialog().is_none()
            {
                line.mark_cursor(column);
            }
            line.draw(&mut out, width, color_mode)?;
            queue!(out, Print("\r\n"))?;
        }
        for line in &below {
            line.draw(&mut out, width, color_mode)?;
            queue!(out, Print("\r\n"))?;
        }
        Line::themed(&"─".repeat(width), theme, "border").draw(&mut out, width, color_mode)?;
        for line in &footer {
            queue!(out, Print("\r\n"))?;
            line.draw(&mut out, width, color_mode)?;
        }
        self.regular.cursor_row = active.len() + 1 + cursor;
        self.regular.region_height = region_height;
        let (column, show_cursor) = if let Some((row, column)) = modal_cursor {
            self.regular.cursor_row = row;
            (column, true)
        } else if self.dialog().is_some() {
            self.regular.cursor_row = 0;
            (0, false)
        } else {
            (column, self.picker.is_none())
        };
        queue!(
            out,
            MoveUp((self.regular.region_height - self.regular.cursor_row - 1) as u16),
            MoveToColumn(column as u16)
        )?;
        if hardware_cursor && show_cursor {
            queue!(out, Show)?;
        } else {
            queue!(out, Hide)?;
        }
        self.regular.started = true;
        self.write_radius_url_copy(&mut out)?;
        out.finish()?;
        let scrollback = if committing {
            &pending
        } else {
            &self.regular.live_prefix
        };
        Ok(Self::take_ready_edit_previews(
            &mut self.lines,
            scrollback[already_written..].iter().chain(&active),
            modal,
        ))
    }
}

fn tool_result_parts(blocks: &[Value], omit_text: bool) -> Vec<ToolPart> {
    if !blocks.iter().any(|block| block["type"] == "image") {
        return Vec::new();
    }
    blocks
        .iter()
        .filter_map(|value| match value["type"].as_str() {
            Some("text") if !omit_text => value["text"]
                .as_str()
                .map(|text| ToolPart::Text(text.into())),
            Some("image") => {
                let image = serde_json::from_value::<pi_rs::ImageContent>(value.clone())
                    .ok()
                    .map(InlineAttachment::new);
                Some(match image {
                    Some(image) => ToolPart::Image(image),
                    None => ToolPart::Text("[image unavailable]".into()),
                })
            }
            _ => None,
        })
        .collect()
}

fn codemode_progress_text(details: &Value) -> Option<String> {
    const VISIBLE_CALLS: usize = 6;
    let calls = details["calls"].as_array()?;
    if calls.is_empty() {
        return None;
    }
    let hidden = calls.len().saturating_sub(VISIBLE_CALLS);
    let mut lines = Vec::new();
    if hidden > 0 {
        lines.push(format!("… {hidden} earlier calls"));
    }
    for call in &calls[hidden..] {
        let status = match call["status"].as_str()? {
            "running" => "…",
            "ok" => "✓",
            "error" => "✗",
            "cancelled" => "⊘",
            _ => continue,
        };
        let name = call["name"].as_str()?;
        let args = call["args"].as_str().unwrap_or_default();
        let duration = call["durationMs"]
            .as_u64()
            .map_or(String::new(), |ms| format!(" {ms}ms"));
        lines.push(format!("{status} {name} {args}{duration}"));
    }
    if let Some(omitted) = details["omittedCalls"].as_u64().filter(|count| *count > 0) {
        lines.push(format!("… {omitted} additional calls omitted"));
    }
    Some(crate::ui::render::strip_shell_ansi(&lines.join("\n")))
}

fn display_tool_blocks(blocks: &[Value], omit_text: bool) -> String {
    blocks
        .iter()
        .filter_map(|block| match block["type"].as_str() {
            Some("text") if !omit_text => block["text"].as_str().map(str::to_owned),
            Some("image") => Some(format!(
                "[image · {}]",
                block["mimeType"].as_str().unwrap_or("image")
            )),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn edit_result_details(outcome: &pi_rs::Outcome) -> Option<&Value> {
    if outcome.is_error() {
        return None;
    }
    match outcome {
        pi_rs::Outcome::SucceededWithDetails { details, .. }
        | pi_rs::Outcome::StructuredWithDetails { details, .. } => Some(details),
        pi_rs::Outcome::TextResult { details, .. }
        | pi_rs::Outcome::TextResultWithStructuredContent { details, .. } => details.as_ref(),
        _ => None,
    }
}

fn tool_result_patch(outcome: &pi_rs::Outcome) -> Option<(&str, &str)> {
    let (output, details) = match outcome {
        pi_rs::Outcome::SucceededWithDetails { output, details }
        | pi_rs::Outcome::TextResult {
            output,
            details: Some(details),
            is_error: false,
        } => (output, details),
        _ => return None,
    };
    let patch = details["patch"]
        .as_str()
        .filter(|patch| !patch.is_empty())?;
    Some((output, patch))
}

fn display_tool_result(outcome: &pi_rs::Outcome) -> String {
    if let Some((output, patch)) = tool_result_patch(outcome) {
        return format!("{output}\n{patch}");
    }
    outcome.tool_content()
}

const HELP: &str = "/help  /new  /resume [path]  /session  /model <name>  /scoped-models  /llama  /compact  /tree  /checkout <id>  /quit\n/login [provider]  /logout [provider]\n/extensions  /extension <id> <command> [arguments]\n/context-edit <id> <text>  /context-delete <id>  /debug  /changelog  /bug [description]\n/notes [text]  /todo [JSON list]  /plan <text|accept|discard>  /review <task>\nShift+Enter inserts a newline. Ctrl+PageUp/PageDown moves through the editor. Up/Down recall prompts at the editor boundaries.\nFullscreen: PageUp/PageDown scroll. See /hotkeys for transcript search and navigation.\nEnter while working steers the next model response. Alt+Enter queues a follow-up.";
const BUG_REPORT_PICKER_TITLE: &str = "Export bug report ZIP to the launch directory";

fn slash(
    input: &str,
    args: &mut Cli,
    view: &mut View,
    worker: Option<&mut Option<Worker>>,
) -> Result<Option<Worker>> {
    let (name, rest) = input.split_once(char::is_whitespace).unwrap_or((input, ""));
    let rest = rest.trim();
    match name {
        "/help" => view.append(HELP),
        "/radius" if input.trim() == "/radius" && args.tui_mode != Some(TuiMode::Regular) => {
            view.start_radius_intro(args);
        }
        "/hotkeys" => {
            let description = match &view.active_hotkeys {
                Some(description) => description.clone(),
                None => Keys::load_with_warning()?.0.describe(),
            };
            view.append(&description);
        }
        "/session" => {
            let session = Session::snapshot(&args.session)?;
            let summary = sessions::summary(&args.session, &session);
            view.append(&serde_json::to_string_pretty(&summary)?);
            let breakdown = sessions::usage_breakdown(&session, &summary);
            if !breakdown.is_empty() {
                view.append("Usage by model");
                view.append(&serde_json::to_string_pretty(&breakdown)?);
            }
            view.append(&super::cache_warming::status::describe(
                view.cache_warming_status.as_ref(),
                args.settings.cache_warming_mode(),
                &session,
            ));
            let stats = &view.cache_stats;
            if stats.miss_count > 0 {
                let cost = if stats.missed_cost >= 0.0001 {
                    format!(" ${:.3}", stats.missed_cost)
                } else {
                    String::new()
                };
                let misses = if stats.miss_count == 1 {
                    "miss"
                } else {
                    "misses"
                };
                view.append(&format!(
                    "Cache Re-billed{cost} ({} tokens, {} {misses})",
                    stats.missed_tokens, stats.miss_count
                ));
            }
        }
        "/name" => {
            let mut session = args.open_session()?;
            if !rest.is_empty() {
                let name = pi_rs::sanitize_session_name(rest);
                if session.name().unwrap_or_default() != name {
                    session.set_name(&name)?;
                    view.pending_session_name = Some(session.name().map(str::to_owned));
                }
            }
            view.session_name = session.name().map(str::to_owned);
            view.append(session.name().unwrap_or("Unnamed session"));
        }
        "/context-edit" | "/context-delete" => {
            let (target, content) = rest.split_once(char::is_whitespace).unwrap_or((rest, ""));
            let target = target
                .parse()
                .map_err(|_| Error::Config("provide a message record ID".into()))?;
            let replacement = if name == "/context-delete" {
                None
            } else {
                Some(pi_rs::ContextContent::Text(content.into()))
            };
            args.open_session()?.edit_context(target, replacement)?;
            view.append("Updated future model context");
        }
        "/label" => {
            let (id, label) = rest.split_once(char::is_whitespace).unwrap_or((rest, ""));
            let mut session = args.open_session()?;
            let target = id
                .parse()
                .map_err(|_| Error::Config("use /label <record-id> [label]".into()))?;
            session.set_label(target, (!label.is_empty()).then(|| label.into()))?;
            view.append("Label saved");
        }
        "/fork" if rest.is_empty() => {
            let session = args.open_session()?;
            let items: Vec<_> = session
                .fork_messages()?
                .into_iter()
                .map(|message| Item {
                    label: format!(
                        "{} {}",
                        message.entry_id,
                        message.text.chars().take(90).collect::<String>()
                    ),
                    selection: Selection::Fork(message.entry_id),
                })
                .collect();
            if items.is_empty() {
                view.append("No messages to fork from");
            } else {
                let mut picker = Picker::new("Fork from user message", items);
                picker.select_last();
                view.picker = Some(picker);
            }
        }
        "/clone" | "/fork" => {
            let session = args.open_session()?;
            let (entry_id, position, target, input) = if name == "/fork" {
                let target = rest
                    .parse::<u64>()
                    .map_err(|_| Error::Config("use /fork <user-record-id>".into()))?;
                let record = session
                    .records()
                    .iter()
                    .find(|record| record.id == target)
                    .ok_or_else(|| Error::Config("invalid fork record".into()))?;
                // Imported choices identify the source entry. Read the original
                // input from its conversion and fork before the source itself.
                let input_record = match &record.event {
                    pi_rs::Event::SourceEntry { format, entry }
                        if format == "pi"
                            && entry["type"] == "message"
                            && entry["message"]["role"] == "user" =>
                    {
                        let id = super::rpc_entries::editable_record(&session, record.id)?;
                        session
                            .records()
                            .iter()
                            .find(|record| record.id == id)
                            .ok_or_else(|| Error::Config("invalid fork record".into()))?
                    }
                    _ => record,
                };
                let (content, images) = match &input_record.event {
                    pi_rs::Event::User { content, .. } => {
                        // Pi imports store images in the next event in this conversion.
                        let image_record = session
                            .records()
                            .get(input_record.id as usize)
                            .filter(|next| next.parent == Some(input_record.id));
                        let images = match image_record.map(|next| &next.event) {
                            Some(pi_rs::Event::UserImages { images }) => images.as_slice(),
                            _ => &[],
                        };
                        (content.as_str(), images)
                    }
                    pi_rs::Event::UserWithImages {
                        content, images, ..
                    } => (content.as_str(), images.as_slice()),
                    _ => return Err(Error::Config("fork must select a user message".into())),
                };
                (
                    record.id,
                    pi_rs::ForkPosition::Before,
                    record.parent.unwrap_or(1),
                    Some((content, images)),
                )
            } else {
                (
                    session.head(),
                    pi_rs::ForkPosition::At,
                    session.head(),
                    None,
                )
            };
            if Worker::check_session_transition(
                worker,
                args,
                pi_rs::BeforeSessionTransition::Fork { entry_id, position },
            )? {
                view.append("Session fork cancelled");
                return Ok(None);
            }
            let destination = session_path(&args.workspace, args.session_dir.as_deref());
            sessions::fork(
                &session,
                &args.session,
                target,
                &destination,
                &args.workspace,
            )?;
            let input = input.map(|(content, images)| (content.to_owned(), images.to_vec()));
            drop(session);
            args.session = destination;
            args.restore_session_model(&args.open_session()?)?;
            view.restore(args)?;
            view.clear_extension_chrome();
            args.session_transition = Some(pi_rs::SessionStartReason::Fork);
            if let Some((content, images)) = input {
                view.editor.replace(content);
                view.draft_images = images;
            }
        }
        "/export" => {
            let destination = if rest.is_empty() {
                args.workspace
                    .join(format!("pi-session-{}.html", uuid::Uuid::new_v4()))
            } else {
                let path = PathBuf::from(rest);
                if path.is_absolute() {
                    path
                } else {
                    args.workspace.join(path)
                }
            };
            let session = args.open_session()?;
            sessions::export(&session, &destination)?;
            view.append(&format!("Exported {}", destination.display()));
        }
        "/bug" => {
            if worker.is_some_and(|worker| is_busy(worker)) {
                view.append("Wait for the current operation before exporting a bug report");
                return Ok(None);
            }
            view.picker = Some(Picker::new(
                BUG_REPORT_PICKER_TITLE,
                vec![
                    Item {
                        label: "Metadata and diagnostics only".into(),
                        selection: Selection::ExportBugReport {
                            description: rest.into(),
                            include_transcript: false,
                        },
                    },
                    Item {
                        label: "Include current-branch transcript (messages and tool output)"
                            .into(),
                        selection: Selection::ExportBugReport {
                            description: rest.into(),
                            include_transcript: true,
                        },
                    },
                    Item {
                        label: "Cancel".into(),
                        selection: Selection::CancelBugReport,
                    },
                ],
            ));
        }
        "/import" => {
            let destination = session_path(&args.workspace, args.session_dir.as_deref());
            let source = std::path::Path::new(rest);
            let source = if source.is_absolute() {
                source.into()
            } else {
                args.workspace.join(source)
            };
            sessions::import(&source, &destination)?;
            switch_session(args, view, destination)?;
        }
        "/copy" => {
            sessions::copy_last(&args.open_session()?)?;
            view.append("Copied last response");
        }
        "/share" => {
            let destination = sessions::ShareDestination::configured(&args.settings)?;
            let id = if destination.is_radius() && !args.trust_pending {
                worker.and_then(|worker| Worker::request_share_context(worker, args).ok())
            } else {
                None
            };
            let pending = PendingShare {
                id: id.unwrap_or_else(uuid::Uuid::nil),
                destination,
                path: args.session.clone(),
                workspace: args.workspace.clone(),
                started: Instant::now(),
            };
            if id.is_some() {
                view.pending_share = Some(pending);
            } else {
                start_share_upload(view, pending, None);
            }
        }
        "/model" => {
            let active = worker
                .and_then(|slot| slot.as_mut())
                .filter(|worker| worker.busy);
            if active.is_none() {
                view.reload_model_profiles(args)?;
                if let Some(warning) = args.model_profiles.warning() {
                    view.append(warning);
                }
            }
            if let Some((provider, model)) = exact_model_query(args, rest, &view.available_models)?
            {
                select_model(
                    args,
                    view,
                    active,
                    provider,
                    super::model_selection::Choice {
                        model,
                        thinking: None,
                    },
                    false,
                )?;
            } else {
                args.model_profiles.ensure_model_reference_available(rest)?;
                if super::model_selection::thinking_suffix(rest).is_some()
                    || super::model_selection::qualified_model(rest, &args.model_profiles)
                        .is_some_and(|(_, id)| id.trim().is_empty())
                {
                    select_model_input(args, view, active, rest, false)?;
                } else {
                    start_model_picker(args, view, ModelListIntent::Select { query: rest.into() });
                }
            }
        }
        "/llama" => view.llama.open(args, &mut view.picker),
        "/scoped-models" => {
            view.reload_model_profiles(args)?;
            if let Some(warning) = args.model_profiles.warning() {
                view.append(warning);
            }
            start_model_picker(args, view, ModelListIntent::Scope);
        }
        "/login" if rest.eq_ignore_ascii_case("anthropic") => show_anthropic_methods(view),
        "/login" if rest.eq_ignore_ascii_case("anthropic browser") => start_anthropic_login(
            view,
            &args.settings,
            super::anthropic_auth::LoginMethod::Browser,
        ),
        "/login" if rest.eq_ignore_ascii_case("anthropic copy-code") => start_anthropic_login(
            view,
            &args.settings,
            super::anthropic_auth::LoginMethod::CopyCode,
        ),
        "/login" if rest.eq_ignore_ascii_case("anthropic api-key") => {
            edit_provider_key(super::Provider::Anthropic, view)
        }
        "/login" if rest.eq_ignore_ascii_case("xai") => start_xai_login(view, &args.settings),
        "/login" if rest.eq_ignore_ascii_case("xai api-key") => {
            edit_provider_key(super::Provider::named("xai").expect("xAI provider"), view)
        }
        "/login" if rest.eq_ignore_ascii_case("meta") => start_meta_login(view, &args.settings),
        "/login" if rest.eq_ignore_ascii_case("meta api-key") => {
            edit_provider_key(super::Provider::named("meta").expect("Meta provider"), view)
        }
        "/login" if rest.eq_ignore_ascii_case("google-vertex") => show_vertex_methods(view),
        "/login" if rest.eq_ignore_ascii_case("google-vertex api-key") => edit_provider_key(
            super::Provider::named("google-vertex").expect("Vertex provider"),
            view,
        ),
        "/login" if rest.eq_ignore_ascii_case(pi_rs::google::AI_ULTRA_PROVIDER_ID) => {
            start_google_ai_ultra_login(view, args)?;
        }
        "/logout" if rest.eq_ignore_ascii_case(pi_rs::google::AI_ULTRA_PROVIDER_ID) => {
            remove_provider_key(super::Provider::google_ai_ultra(), args, view)?;
        }
        "/login" if rest.eq_ignore_ascii_case("kimi-coding") => {
            start_kimi_login(view, &args.settings)
        }
        "/logout" if rest.eq_ignore_ascii_case("kimi-coding") => start_kimi_logout(view),
        "/login" if rest.eq_ignore_ascii_case("kimi-coding api-key") => edit_provider_key(
            super::Provider::named("kimi-coding").expect("Kimi provider"),
            view,
        ),
        "/login" if rest.eq_ignore_ascii_case("radius") => show_radius_methods(view),
        "/login" if rest.eq_ignore_ascii_case("radius browser") => {
            start_radius_login(view, &args.settings, radius_auth::Method::Browser)?;
        }
        "/login" if rest.eq_ignore_ascii_case("radius device-code") => {
            start_radius_login(view, &args.settings, radius_auth::Method::Device)?;
        }
        "/logout" if rest.eq_ignore_ascii_case("radius") => {
            start_radius_logout(view, &args.settings)?
        }
        "/login" if rest.eq_ignore_ascii_case("openai-chatgpt") => {
            start_chatgpt_login(view, &args.settings, false, None)
        }
        "/login" if rest.eq_ignore_ascii_case("openai-chatgpt new") => {
            start_chatgpt_login(view, &args.settings, true, None)
        }
        "/login" if rest.starts_with("openai-chatgpt account ") => start_chatgpt_login(
            view,
            &args.settings,
            false,
            Some(rest["openai-chatgpt account ".len()..].trim().into()),
        ),
        "/logout" if rest.eq_ignore_ascii_case("openai-chatgpt") => {
            start_chatgpt_logout(view, &args.settings)
        }
        "/login"
            if rest.eq_ignore_ascii_case("openrouter")
                || rest.eq_ignore_ascii_case("openrouter browser") =>
        {
            start_openrouter_login(view, &args.settings)
        }
        "/login" if rest.eq_ignore_ascii_case("openrouter api-key") => edit_provider_key(
            super::Provider::named("openrouter").expect("built-in OpenRouter provider"),
            view,
        ),
        "/login"
            if rest.eq_ignore_ascii_case("openai-codex")
                || rest.eq_ignore_ascii_case("openai-codex browser") =>
        {
            start_codex_login(view, &args.settings, super::codex_auth::Method::Browser)
        }
        "/login" if rest.eq_ignore_ascii_case("openai-codex device") => {
            start_codex_login(view, &args.settings, super::codex_auth::Method::Device)
        }
        "/login" if rest.eq_ignore_ascii_case("github-copilot api-key") => edit_provider_key(
            super::Provider::named("github-copilot").expect("built-in Copilot provider"),
            view,
        ),
        "/login"
            if rest
                .split_whitespace()
                .next()
                .is_some_and(|provider| provider.eq_ignore_ascii_case("github-copilot")) =>
        {
            let enterprise = rest
                .split_once(char::is_whitespace)
                .map(|(_, domain)| domain.trim());
            if let Some(enterprise) = enterprise {
                start_copilot_login(view, &args.settings, Some(enterprise))?;
            } else {
                edit_copilot_enterprise(view);
            }
        }
        "/login" | "/logout" => {
            let login = name == "/login";
            if rest.is_empty() {
                let mut items = args
                    .model_profiles
                    .providers()
                    .filter(|provider| provider.id() != "openai-chatgpt")
                    .filter(|provider| login || args.model_keys.has(provider))
                    .map(|provider| Item {
                        label: if login && provider.is_google_ai_ultra() {
                            "Sign in with Google (AI Ultra)".into()
                        } else {
                            provider.id().into()
                        },
                        selection: if login {
                            Selection::LoginProvider(provider)
                        } else {
                            Selection::LogoutProvider(provider)
                        },
                    })
                    .collect::<Vec<_>>();
                if login
                    || radius_auth::Gateway::configured_with_settings(&args.settings)
                        .and_then(|gateway| gateway.has_stored_credential())
                        .unwrap_or(false)
                {
                    items.push(Item {
                        label: "radius · OAuth".into(),
                        selection: if login {
                            Selection::RadiusMethods
                        } else {
                            Selection::LogoutRadius
                        },
                    });
                }
                if login {
                    items.insert(
                        0,
                        Item {
                            label: "openai-codex · Browser authorization".into(),
                            selection: Selection::LoginCodex,
                        },
                    );
                    items.insert(
                        0,
                        Item {
                            label: "openai-codex · Device authorization".into(),
                            selection: Selection::LoginCodexDevice,
                        },
                    );
                    items.insert(
                        0,
                        Item {
                            label: "github-copilot · Subscription OAuth".into(),
                            selection: Selection::LoginCopilot,
                        },
                    );
                    items.insert(
                        0,
                        Item {
                            label: "anthropic · Subscription OAuth".into(),
                            selection: Selection::AnthropicMethods,
                        },
                    );
                    items.insert(
                        0,
                        Item {
                            label: "xai · Subscription OAuth".into(),
                            selection: Selection::LoginXai,
                        },
                    );
                    items.insert(
                        0,
                        Item {
                            label: "meta · Subscription OAuth".into(),
                            selection: Selection::LoginMeta,
                        },
                    );
                    items.insert(
                        0,
                        Item {
                            label: "kimi-coding · Subscription OAuth".into(),
                            selection: Selection::LoginKimi,
                        },
                    );
                    items.insert(
                        0,
                        Item {
                            label: "openrouter · OAuth".into(),
                            selection: Selection::LoginOpenRouter,
                        },
                    );
                }
                if login
                    || args
                        .model_keys
                        .has(&super::Provider::named("openai-chatgpt").expect("ChatGPT provider"))
                {
                    items.insert(
                        0,
                        Item {
                            label: "openai-chatgpt · Continue with ChatGPT".into(),
                            selection: if login {
                                Selection::LoginChatGpt
                            } else {
                                Selection::LogoutChatGpt
                            },
                        },
                    );
                }
                if login {
                    items.push(Item {
                        label: "ChatGPT · Add account or workspace".into(),
                        selection: Selection::LoginChatGptNew,
                    });
                    for (id, label, active) in super::chatgpt_auth::list_accounts()? {
                        items.push(Item {
                            label: format!(
                                "ChatGPT · {label} · {id}{}",
                                if active { " (selected)" } else { "" }
                            ),
                            selection: Selection::LoginChatGptAccount(id),
                        });
                    }
                }
                if items.is_empty() {
                    view.append("No saved provider credentials");
                } else {
                    view.picker = Some(Picker::new(
                        if login {
                            "Sign in to a provider"
                        } else {
                            "Sign out of a provider"
                        },
                        items,
                    ));
                }
            } else {
                let provider = args
                    .model_profiles
                    .provider(rest)
                    .ok_or_else(|| Error::Config("unsupported model provider".into()))?;
                if login {
                    if provider.id() == "amazon-bedrock" {
                        show_bedrock_methods(view);
                    } else if uses_cloudflare_login(&provider, args) {
                        edit_cloudflare_login(view, CloudflareLoginField::Key(provider));
                    } else {
                        edit_provider_key(provider, view);
                    }
                } else {
                    remove_provider_key(provider, args, view)?;
                }
            }
        }
        "/thinking" if rest.is_empty() => {
            let default = args
                .settings
                .string("defaultThinkingLevel")
                .unwrap_or("off")
                .to_owned();
            let mut selected = view.model_choice(args).clone();
            let current = selected.thinking.clone().unwrap_or_else(|| "off".into());
            let mut picker = Picker::new(
                "Thinking level",
                super::thinking::available(&mut selected)
                    .into_iter()
                    .map(|level| Item {
                        label: format!(
                            "{}{level}{}",
                            if level == current { "✓ " } else { "" },
                            if level == default { " · default" } else { "" },
                        ),
                        selection: Selection::Thinking(level),
                    })
                    .collect(),
            );
            picker.focus_thinking(&current);
            view.picker = Some(picker);
        }
        "/thinking" => {
            select_thinking_input(
                args,
                view,
                worker.and_then(|slot| slot.as_mut()),
                rest,
                false,
            )?;
        }
        "/new" => {
            if Worker::check_session_transition(
                worker,
                args,
                pi_rs::BeforeSessionTransition::Switch {
                    reason: pi_rs::SessionSwitchReason::New,
                    target_session_file: None,
                },
            )? {
                view.append("New session cancelled");
                return Ok(None);
            }
            let mut next = args.clone();
            if view.async_transitions {
                let (sender, receiver) = std::sync::mpsc::channel();
                std::thread::spawn(move || {
                    let result = (|| {
                        next.refresh_workspace_selection()?;
                        next.session = session_path(&next.workspace, next.session_dir.as_deref());
                        next.session_transition = Some(pi_rs::SessionStartReason::New);
                        Ok(next)
                    })();
                    let _ = sender.send(result);
                });
                view.pending_transition = Some(receiver);
                view.append("Preparing session (Esc to cancel)");
                return Ok(None);
            }
            next.refresh_workspace_selection()?;
            next.session = session_path(&args.workspace, args.session_dir.as_deref());
            if let Some(directory) = next.session.parent() {
                std::fs::create_dir_all(directory)?;
            }
            initialize_session(&mut next)?;
            view.restore(&next)?;
            view.clear_extension_chrome();
            next.session_transition = Some(pi_rs::SessionStartReason::New);
            *args = next;
        }
        "/resume" if rest.is_empty() => {
            let mut items = Vec::new();
            let mut named = std::collections::HashSet::new();
            let mut documents = std::collections::BTreeMap::new();
            let workspace = args.workspace.canonicalize()?;
            if let Some(parent) = args.session.parent() {
                for path in sessions::stored_paths(parent)? {
                    let path = args.canonical_resume_path(path);
                    if documents.contains_key(&path) {
                        continue;
                    }
                    if let Ok(session) = open_picker_session(args, &path) {
                        if session.host_binding().is_some() {
                            continue;
                        }
                        if session.name().is_some_and(|name| !name.is_empty()) {
                            named.insert(path.clone());
                        }
                        let title = session
                            .name()
                            .map(str::to_owned)
                            .or_else(|| {
                                session
                                    .records()
                                    .iter()
                                    .find_map(|record| match &record.event {
                                        pi_rs::Event::User { content, .. }
                                        | pi_rs::Event::UserWithImages { content, .. } => {
                                            Some(content.clone())
                                        }
                                        _ => None,
                                    })
                            })
                            .unwrap_or_else(|| "Empty session".into());
                        let messages = session
                            .records()
                            .iter()
                            .filter_map(|record| match &record.event {
                                pi_rs::Event::User { content, .. }
                                | pi_rs::Event::UserWithImages { content, .. }
                                | pi_rs::Event::Assistant { content, .. } => Some(content.as_str()),
                                _ => None,
                            })
                            .collect::<Vec<_>>()
                            .join(" ");
                        let cwd = session.working_directory().unwrap_or_default();
                        let local = session_workspace_matches(&session, &workspace);
                        let mut document = super::ui::session_search::Document::from_session(
                            &session,
                            cwd.into(),
                            messages,
                            local,
                        );
                        document.message_count = session.statistics().total_messages;
                        document.activity = session.activity_time().or_else(|| {
                            path.metadata()
                                .and_then(|metadata| metadata.modified())
                                .ok()
                        });
                        document.parent = session.parent_session().map(|parent| {
                            let parent = PathBuf::from(parent);
                            if parent.is_absolute() {
                                parent
                            } else {
                                args.workspace.join(parent)
                            }
                        });
                        documents.insert(path.clone(), document);
                        items.push(Item {
                            label: title,
                            selection: Selection::Resume(path),
                        });
                    }
                }
            }
            let mut picker = Picker::sessions(items, args.session.clone(), named);
            picker.set_session_documents(documents);
            view.picker = Some(picker);
        }
        "/resume" => {
            resume_session(args, view, worker, PathBuf::from(rest))?;
        }
        "/compact" => {
            view.pending_request = Some(
                json!({"type":"compact","summary":null,"keep_turns":1,"use_token_settings":true,"instructions":rest}),
            )
        }
        "/mcp" => view.pending_request = Some(json!({"type":"mcp_status","inspect":true})),
        "/trust" => {
            view.picker = Some(Picker::new(
                "Load project configuration?",
                vec![
                    Item {
                        label: "Trust this project".into(),
                        selection: Selection::Trust(true),
                    },
                    Item {
                        label: "Skip project configuration".into(),
                        selection: Selection::Trust(false),
                    },
                ],
            ));
        }
        "/settings-json" => view.append(&serde_json::to_string_pretty(args.settings.value())?),
        "/prompts" => {
            for (name, prompt) in &view.resources.prompts {
                view.lines
                    .push(Entry::Notice(format!("/{name} · {}", prompt.description)));
            }
        }
        "/skills" => {
            for (name, skill) in &view.resources.skills {
                view.lines.push(Entry::Notice(format!(
                    "{name} · {} · {}",
                    skill.description.trim(),
                    skill.path.display()
                )));
            }
        }
        "/extensions" => view.append(&format!(
            "Native extensions › plan-mode, branch-review, {}",
            args.extensions.join(", ")
        )),
        "/extension" => {
            let mut parts = rest.splitn(3, ' ');
            let id = parts.next().unwrap_or_default();
            let command = parts
                .next()
                .ok_or_else(|| Error::Config("use /extension <id> <command> [arguments]".into()))?;
            let arguments = parts.next().unwrap_or_default();
            view.pending_request = Some(
                json!({"type":"extension","extension_id":id,"command":command,"arguments":arguments}),
            );
        }
        "/notes" | "/todo" if rest.is_empty() => {
            let id = if name == "/notes" {
                "notes"
            } else {
                "todo-list"
            };
            let session = args.open_session()?;
            let states = session.extension_states();
            view.append(
                &states
                    .get(id)
                    .map(|state| state.data.to_string())
                    .unwrap_or_else(|| "No saved state".into()),
            );
        }
        "/notes" => {
            view.pending_request = Some(
                json!({"type":"extension","extension_id":"notes","command":"set","arguments":rest}),
            )
        }
        "/todo" => {
            view.pending_request = Some(
                json!({"type":"extension","extension_id":"todo-list","command":"set","arguments":rest}),
            )
        }
        "/plan" if !rest.is_empty() => {
            let (command, input) = match rest {
                "accept" => ("accept", ""),
                "discard" => ("discard", ""),
                _ => ("start", rest),
            };
            view.pending_request = Some(
                json!({"type":"extension","extension_id":"plan-mode","command":command,"arguments":input}),
            );
        }
        "/review" if !rest.is_empty() => {
            let child = args
                .session
                .with_file_name(format!("review-{}.jsonl", uuid::Uuid::new_v4()));
            view.pending_request = Some(
                json!({"type":"review","child":child,"from_record":null,"resume":false,"task":rest}),
            );
        }
        "/tree" => {
            let session = Session::snapshot(&args.session)?;
            let filter =
                TreeFilter::parse(args.settings.string("treeFilterMode").unwrap_or("default"));
            view.picker = Some(session_tree::picker(&session, filter));
        }
        "/checkout" => {
            let id = rest
                .parse()
                .map_err(|_| Error::Config("use /checkout <record-id>".into()))?;
            let mut session = args.open_session()?;
            session.checkout(id)?;
            args.restore_session_model(&session)?;
            drop(session);
            view.restore(args)?;
        }
        _ => {
            if let Some(expanded) = view
                .resources
                .expand(input)
                .or_else(|| input.starts_with("/skill:").then(|| input.to_owned()))
            {
                view.lines.push(Entry::user(expanded.clone()));
                view.pending_request = Some(json!({"type":"prompt","content":input}));
                return Ok(None);
            }
            view.pending_request =
                Some(json!({"type":"prompt","content":input,"require_command":true}));
        }
    }
    Ok(None)
}

// Resolve each theme independently: a malformed resource should not hide a
// valid selected theme or prevent opening a session.
pub(super) fn load_resolved_theme(
    name: &str,
    paths: &[PathBuf],
    workspace: &Path,
    trusted: bool,
) -> Result<Theme> {
    let error = match Theme::load(name, &[], workspace, trusted, false) {
        Ok(theme) => return Ok(theme),
        Err(error) => error,
    };
    for path in paths {
        if let Ok(theme) = Theme::load(name, std::slice::from_ref(path), workspace, trusted, false)
        {
            return Ok(theme);
        }
    }
    Err(error)
}

fn save_extension_theme_name(args: &mut Cli, name: String) -> Result<()> {
    if args.settings.string("theme") != Some(name.as_str()) {
        args.settings.set_user("theme", json!(name))?;
    }
    args.extension_theme = Some(name);
    Ok(())
}

fn notify_extension_selection(
    worker: &mut Option<Worker>,
    args: &mut Cli,
    view: &mut View,
    theme: &mut Theme,
    event: &pi_rs::LifecycleEvent,
) -> Result<bool> {
    let mut handled = false;
    if let Some((active, id)) = Worker::begin_selection(worker, args, event)? {
        active.wait_selection(id, None, |active, value| {
            let is_theme_event = view.theme_worker_event(active, value, args, theme)?;
            if !is_theme_event
                && value["type"] == "extension_ui_request"
                && matches!(
                    value["method"].as_str(),
                    Some("setAutocompleteProvider" | "setAutocompleteCallback")
                )
                && let Some((id, response)) = view.ui_request(value)?
            {
                active.send(json!({"type":"extension_ui_response","id":id,"value":response}))?;
                return Ok(true);
            }
            handled |= is_theme_event;
            Ok(is_theme_event)
        })?;
    }
    Ok(handled)
}

fn reset_extension_theme_for_rebind(args: &Cli, view: &mut View, theme: &mut Theme) {
    if theme.is_extension_instance() {
        let next = load_resolved_theme(
            args.theme_setting().unwrap_or("system"),
            &args.theme_paths,
            &args.workspace,
            args.trusted,
        )
        .unwrap_or_else(|_| Theme::system());
        view.replace_extension_theme(theme, next);
    }
}

#[cfg(any(unix, windows))]
fn follows_terminal_appearance(selection: Option<&str>) -> bool {
    let selection = selection.unwrap_or("system");
    selection == "system" || crate::ui::theme::parse_auto_theme_setting(selection).is_some()
}

#[cfg(any(unix, windows))]
fn apply_terminal_appearance(theme: &mut Theme, dark: bool) -> (bool, bool) {
    // A reported background remains authoritative until a newer color reply arrives.
    let changed = crate::ui::theme::set_appearance(dark);
    let redraw_system = changed && theme.uses_terminal_colors();
    if redraw_system {
        *theme = Theme::system();
    }
    (changed, redraw_system)
}

#[cfg(any(unix, windows))]
fn handle_terminal_appearance(
    colors: &mut ColorQueries,
    theme: &mut Theme,
    dark: bool,
    output: &mut dyn Write,
) -> Result<(bool, bool)> {
    let changed_report = colors.appearance_report(dark, output)?;
    let invalidate = colors.disabled && changed_report;
    if invalidate {
        crate::ui::theme::invalidate_terminal_default_colors();
        crate::ui::theme::clear_terminal_palette();
    }
    let (changed, redraw) = apply_terminal_appearance(theme, dark);
    if invalidate && theme.uses_terminal_colors() && !redraw {
        *theme = Theme::system();
    }
    Ok((
        changed || invalidate,
        redraw || (invalidate && theme.uses_terminal_colors()),
    ))
}

#[cfg(any(unix, windows))]
fn apply_terminal_color_snapshot(
    snapshot: crate::ui::terminal_color_batch::ColorSnapshot,
    theme: &mut Theme,
) -> (bool, bool) {
    let mut appearance_changed = false;
    let mut colors_reported = false;
    if let Some([red, green, blue]) = snapshot.foreground {
        appearance_changed |= crate::ui::theme::set_terminal_color(true, red, green, blue);
        colors_reported = true;
    }
    if let Some([red, green, blue]) = snapshot.background {
        appearance_changed |= crate::ui::theme::set_terminal_color(false, red, green, blue);
        colors_reported = true;
    }
    if let Some(palette) = snapshot.palette {
        crate::ui::theme::begin_terminal_palette_query();
        for (index, [red, green, blue]) in palette.into_iter().enumerate() {
            crate::ui::theme::set_terminal_palette(index as u8, red, green, blue);
        }
        colors_reported = true;
    }
    let redraw_system = colors_reported && theme.uses_terminal_colors();
    if redraw_system {
        *theme = Theme::system();
    }
    (appearance_changed, redraw_system)
}

#[cfg(any(unix, windows))]
fn refresh_terminal_theme_selection(args: &Cli, view: &mut View, theme: &mut Theme) {
    if theme.is_extension_instance() {
        return;
    }
    let selection = args.theme_setting().unwrap_or("system");
    if let (Some(settings), Some(picker)) = (&view.theme_settings, &view.picker) {
        if let Ok(next) = settings.preview(picker, args) {
            *theme = next;
        }
    } else if selection.contains('/') {
        match load_resolved_theme(selection, &args.theme_paths, &args.workspace, args.trusted) {
            Ok(next) => *theme = next,
            Err(error) => view.append(&format!("Theme reload: {error}")),
        }
    }
}

#[cfg(any(unix, windows))]
fn finish_initial_terminal_colors(theme: &mut Theme) -> bool {
    if crate::ui::theme::finish_terminal_colors_pending() && theme.uses_terminal_colors() {
        *theme = Theme::system();
        true
    } else {
        false
    }
}

#[cfg(any(unix, windows))]
fn expire_initial_terminal_colors(colors: &ColorQueries, theme: &mut Theme) -> bool {
    colors
        .initial_started
        .is_some_and(|started| started.elapsed() >= Duration::from_millis(100))
        && finish_initial_terminal_colors(theme)
}

#[cfg(any(unix, windows))]
fn settle_complete_colors(colors: &ColorQueries, theme: &mut Theme) -> bool {
    colors.color_queries.front().is_some_and(|query| {
        !colors.color_requery && !query.quarantined && query.replied == (1 << 18) - 1
    }) && finish_initial_terminal_colors(theme)
}

// Like Pi's startup UI, do not install missing packages or let an absent or
// malformed theme prevent session selection. Runtime preparation happens later.
fn startup_picker_theme(args: &Cli) -> Result<Theme> {
    let resources = super::resources::Resources::load_for_startup(args)?;
    Ok(load_resolved_theme(
        args.theme_setting().unwrap_or("system"),
        &resources.themes,
        &args.workspace,
        args.trusted,
    )
    .unwrap_or_else(|_| Theme::system()))
}

/// Run the startup session picker on the controlling terminal, leaving stdout
/// and stdin available for print/JSON/RPC mode protocols.
pub(super) fn select_startup_session(args: &mut Cli) -> Result<Option<PathBuf>> {
    #[cfg(unix)]
    let output: Box<dyn Write> = Box::new(
        std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/tty")
            .map_err(|_| {
                Error::Config("--resume requires a controlling terminal to select a session".into())
            })?,
    );
    #[cfg(not(unix))]
    let output: Box<dyn Write> = {
        if !std::io::stderr().is_terminal() {
            return Err(Error::Config(
                "--resume requires a terminal to select a session".into(),
            ));
        }
        Box::new(std::io::stderr())
    };
    struct PickerTerminal {
        output: Box<dyn Write>,
        input: Option<crate::ui::input::Reader>,
    }
    impl Drop for PickerTerminal {
        fn drop(&mut self) {
            // Preserve input queued for the next terminal owner.
            let _ = execute!(
                self.output,
                ResetColor,
                Show,
                DisableBracketedPaste,
                LeaveAlternateScreen
            );
            let _ = terminal::disable_raw_mode();
        }
    }
    terminal::enable_raw_mode()?;
    let mut screen = PickerTerminal {
        output,
        input: None,
    };
    execute!(
        screen.output,
        EnterAlternateScreen,
        EnableBracketedPaste,
        Hide
    )?;
    screen.input = Some(crate::ui::input::Reader::new_for_handoff()?);
    let (keys, _) = Keys::load_with_warning()?;
    let mut theme = startup_picker_theme(args)?;
    let mut view = View::default();
    slash("/resume", args, &mut view, None)?;
    let mut worker = None;
    let mut dirty = true;
    loop {
        if dirty {
            let (width, height) = terminal::size().unwrap_or((80, 24));
            let color_mode = ColorMode::resolve(args.settings.terminal_true_color());
            execute!(screen.output, MoveTo(0, 0), Clear(ClearType::All))?;
            if let Some(picker) = &view.picker {
                for (row, line) in picker
                    .render(&theme, width as usize, height as usize, &keys)
                    .iter()
                    .enumerate()
                {
                    if row >= height as usize {
                        break;
                    }
                    queue!(screen.output, MoveTo(0, row as u16))?;
                    line.draw(&mut screen.output, width as usize, color_mode)?;
                }
            }
            screen.output.flush()?;
            dirty = false;
        }
        match screen
            .input
            .as_mut()
            .expect("picker input")
            .next(Duration::from_millis(40))?
        {
            Some(crate::ui::input::InputEvent::Event(Event::Resize(..))) => dirty = true,
            Some(crate::ui::input::InputEvent::Event(Event::Paste(text))) => {
                if let Some(picker) = &mut view.picker {
                    picker.paste(&text);
                }
                dirty = true;
            }
            Some(crate::ui::input::InputEvent::Event(Event::Key(key)))
                if key.kind != KeyEventKind::Release =>
            {
                dirty = true;
                let mut picker = view.picker.take().expect("startup session picker");
                match picker.input(key, &keys) {
                    Input::Cancel => return Ok(None),
                    Input::Select(Selection::Resume(path)) => return Ok(Some(path)),
                    Input::Select(
                        selection @ (Selection::RenameSession(..) | Selection::DeleteSession(..)),
                    ) => {
                        if let Err(error) =
                            select(selection, args, &mut view, &mut theme, &mut worker)
                        {
                            picker.show_feedback(Err(error.to_string()));
                            view.picker = Some(picker);
                        }
                    }
                    _ => view.picker = Some(picker),
                }
            }
            _ => {}
        }
    }
}

pub(super) async fn run(
    args: Cli,
    follow_up_prompts: Vec<String>,
    ready: Option<tokio::sync::oneshot::Sender<()>>,
    resume_token: Option<String>,
) -> Result<()> {
    let mut package_updates = super::packages::package_update_notice::StartupCheck::default();
    let result = run_terminal(
        args,
        follow_up_prompts,
        ready,
        resume_token,
        &mut package_updates,
    )
    .await;
    package_updates.finish().await;
    result
}

async fn run_terminal(
    mut args: Cli,
    follow_up_prompts: Vec<String>,
    mut ready: Option<tokio::sync::oneshot::Sender<()>>,
    resume_token: Option<String>,
    package_updates: &mut super::packages::package_update_notice::StartupCheck,
) -> Result<()> {
    if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
        return Err(Error::Config(
            "interactive mode requires a terminal; use run <prompt> for automation".into(),
        ));
    }
    args.allow_commands = true;
    for name in ["notes", "todo"] {
        if !args.no_extensions && !args.extensions.iter().any(|extension| extension == name) {
            args.extensions.push(name.into());
        }
    }
    if let Some(parent) = args
        .session
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent)?;
    }
    let reported_settings = args.settings.diagnostics().to_vec();
    args = prepare_initial_session_async(args).await?;
    if args.trusted && super::program_resume::needs_fresh_approval(&args) {
        args.trusted = false;
        args.trust_pending = true;
        args.settings = super::config::Settings::load(&args.workspace, false)?;
        args.refresh_workspace_selection()?;
    }
    for warning in args.settings.diagnostics() {
        if !reported_settings.contains(warning) {
            eprintln!("{warning}");
        }
    }
    super::packages::prepare(&args).await?;
    let initial_resources = super::resources::Resources::load(&args)?;
    args.theme_paths = initial_resources.themes.clone();
    #[cfg(any(unix, windows))]
    let _pending_colors = crate::ui::theme::PendingTerminalColors::new();
    let mut deferred_theme_error = None;
    let mut theme = match load_resolved_theme(
        args.theme_setting().unwrap_or("system"),
        &args.theme_paths,
        &args.workspace,
        args.trusted,
    ) {
        Ok(theme) => theme,
        Err(error) => {
            if !initial_resources.extensions.is_empty() {
                deferred_theme_error = Some(error.to_string());
            }
            Theme::system()
        }
    };
    let mut view = View {
        async_transitions: true,
        expand_tools: args.settings.boolean("expandTools").unwrap_or(false),
        hide_thinking: args.settings.boolean("hideThinkingBlock").unwrap_or(false),
        graphics: Renderer::new(args.settings.terminal_image_override()),
        ..View::default()
    };
    let changelog_path = super::config::agent_dir().join("pi-rs-changelog.json");
    let mut extension_changelog_session = {
        let session = args.open_session()?;
        view.restore_session(&args, &session)?;
        let empty = session.current_messages().is_empty();
        if empty
            && let Ok(Some(notice)) = changelog::startup(
                &changelog_path,
                args.settings.boolean("collapseChangelog").unwrap_or(false),
            )
        {
            view.append_entry(Entry::Changelog(notice));
        }
        empty.then(|| args.session.clone())
    };
    view.resources = initial_resources;
    if args.trust_pending {
        slash("/trust", &mut args, &mut view, None)?;
    }
    if args
        .resume_session
        .as_ref()
        .is_some_and(|path| path.is_empty())
    {
        slash("/resume", &mut args, &mut view, None)?;
    }
    let (mut keys, keybindings_warning) = Keys::load_with_warning()?;
    view.active_hotkeys = Some(keys.describe());
    if let Some(warning) = keybindings_warning {
        view.append(&format!("Warning: {warning}"));
    }
    let mut _terminal = Some(Terminal::enter(
        args.tui_mode,
        view.graphics.cleanup(),
        #[cfg(any(unix, windows))]
        None,
        #[cfg(any(unix, windows))]
        follows_terminal_appearance(args.theme_setting()),
    )?);
    let mut input = crate::ui::input::Reader::new()?;
    let terminal_signal = std::sync::Arc::new(tokio::sync::Notify::new());
    install_terminal_signal(terminal_signal.clone())?;
    super::startup_ready(&mut ready);
    if view.graphics.enabled() {
        crate::ui::images::query_cell_size()?;
    }
    let mut worker: Option<Worker> = None;
    let mut auth_reload: Option<AuthReload> = None;
    let mut startup_extensions: Option<Vec<PathBuf>> = None;
    let mut initial: VecDeque<_> = args
        .initial_prompt
        .take()
        .map(|prompt| (prompt, std::mem::take(&mut args.initial_images)))
        .into_iter()
        .chain(
            follow_up_prompts
                .into_iter()
                .map(|prompt| (prompt, Vec::new())),
        )
        .collect();
    let mut resume = resume_token.and_then(super::program_resume::Reporter::new);
    let mut dirty = true;
    let frame_interval = Duration::from_millis(16);
    let mut last_frame = Instant::now() - frame_interval;
    let mut radius_startup_checked = false;
    let mut radius_waiting_for_backend = false;
    let mut radius_save: Option<RadiusIntroSave> = None;
    let radius_copy_terminal = std::io::stdout().is_terminal();
    let radius_copy_remote = super::clipboard::remote_terminal();
    let mut last_idle_interrupt: Option<Instant> = None;
    let mut last_clear: Option<Instant> = None;
    let mut theme_watcher = ThemeWatcher::new(&theme);
    let mut last_theme_check = Instant::now();
    let mut deferred_input = VecDeque::new();
    let mut thinking_level_input = VecDeque::new();
    let mut interrupted = false;
    let mut external_editor: Option<RunningExternalEditor> = None;
    #[cfg(any(unix, windows))]
    let mut editor_colors = None;
    let mut package_check_trust = None;
    'interactive: loop {
        view.check_dynamic_autocomplete(worker.as_mut());
        if super::process::TERMINAL_INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst) {
            interrupted = true;
            break 'interactive;
        }
        #[cfg(unix)]
        if SUSPEND_REQUESTED.swap(false, std::sync::atomic::Ordering::Relaxed)
            && _terminal.is_some()
        {
            view.suspend_terminal(&mut _terminal, &args, resume.as_mut())?;
            dirty = true;
        }
        #[cfg(any(unix, windows))]
        if let Some(terminal) = &mut _terminal {
            let enabled = follows_terminal_appearance(args.theme_setting());
            let refresh_requested = std::mem::take(&mut view.theme_refresh_requested);
            let mut output = std::io::stdout();
            if terminal.set_appearance_notifications(enabled, &mut output)? && enabled {
                terminal
                    .colors
                    .refresh_after_appearance_subscription(&mut output)?;
            } else if refresh_requested {
                terminal.colors.query_terminal_colors(&mut output)?;
            }
        }
        if let Some(task) = &auth_reload {
            match task.receiver.try_recv() {
                Ok(Ok(keys)) => {
                    if args.model_keys.revision() == task.revision {
                        let credentials_changed = keys.revision() != task.revision;
                        let profile_revision = args.model_profiles.revision().to_owned();
                        let result = args.replace_model_keys(keys);
                        if credentials_changed || args.model_profiles.revision() != profile_revision
                        {
                            view.invalidate_model_catalog();
                        }
                        match result {
                            Ok(()) => view.append("Provider credentials reloaded"),
                            Err(error) => view.append(&format!("Model profile reload: {error}")),
                        }
                    } else {
                        view.append("Provider credentials changed during reload; keeping the newer selection");
                    }
                    auth_reload = None;
                    dirty = true;
                }
                Ok(Err(error)) => {
                    view.append(&format!("Auth reload: {error}"));
                    auth_reload = None;
                    dirty = true;
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    view.append("Auth reload stopped");
                    auth_reload = None;
                    dirty = true;
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => (),
            }
        }
        if view.pending_transition.is_some()
            || args.session_transition.is_some()
            || package_check_trust.is_some_and(|trusted| trusted != args.trusted)
        {
            package_updates.cancel();
        }
        if package_check_trust.is_none() && !args.trust_pending {
            package_check_trust = Some(args.trusted);
            package_updates.start(&args);
        }
        let updates = package_updates.take_ready().await;
        if !updates.is_empty() {
            view.append_entry(Entry::PackageUpdates(updates));
            dirty = true;
        }
        if let Some(receiver) = &view.pending_transition {
            let ready = match receiver.try_recv() {
                Ok(result) => Some(result),
                Err(std::sync::mpsc::TryRecvError::Disconnected) => Some(Err(Error::Config(
                    "session transition worker stopped".into(),
                ))),
                Err(std::sync::mpsc::TryRecvError::Empty) => None,
            };
            if let Some(result) = ready {
                if queued_transition_cancel(&mut deferred_input, |timeout| input.next(timeout))? {
                    view.pending_transition = None;
                    view.append("Session transition cancelled");
                    dirty = true;
                    continue;
                }
                view.pending_transition = None;
                match result.and_then(|next| apply_session(&mut args, &mut view, next)) {
                    Ok(()) => {}
                    Err(error) => view.append(&error.to_string()),
                }
                dirty = true;
            }
        }
        dirty |= view.update_image_protocol(&args, _terminal.as_ref())?;
        if let Some(terminal) = &mut _terminal {
            let alternate = args.tui_mode != Some(TuiMode::Regular);
            if terminal.alternate != alternate {
                terminal.switch_mode(alternate, &mut view, &args)?;
                dirty = true;
            }
        }
        if !args.trust_pending
            && worker.is_none()
            && !view.resources.extensions.is_empty()
            && startup_extensions.as_ref() != Some(&view.resources.extensions)
        {
            startup_extensions = Some(view.resources.extensions.clone());
            match Worker::start(&args, &["serve"]) {
                Ok(active) => {
                    radius_waiting_for_backend = !radius_startup_checked;
                    worker = Some(active);
                }
                Err(error) => view.append(&error.to_string()),
            }
            dirty = true;
        }
        if last_theme_check.elapsed() >= Duration::from_millis(500) {
            match theme_watcher.poll(&mut theme) {
                Ok(changed) => dirty |= changed,
                Err(error) => {
                    view.append(&format!("Theme reload: {error}"));
                    dirty = true;
                }
            }
            last_theme_check = Instant::now();
        }
        if let Some(name) = view.pending_session_name.take()
            && let Err(error) = Worker::notify_session_name(&mut worker, &args, name)
        {
            view.append(&error.to_string());
            dirty = true;
        }
        if let Some(reason) = args.session_transition.take() {
            if matches!(
                reason,
                pi_rs::SessionStartReason::New
                    | pi_rs::SessionStartReason::Resume
                    | pi_rs::SessionStartReason::Fork
            ) {
                view.live_fullscreen_wheel_lines = None;
                reset_extension_theme_for_rebind(&args, &mut view, &mut theme);
            }
            if let Err(error) = Worker::transition(&mut worker, &args, reason) {
                view.append(&error.to_string());
            }
            dirty = true;
        }
        if worker
            .as_ref()
            .is_some_and(|active| !active.busy && !active.bashing && !active.matches(&args))
            && let Some(mut old) = worker.take()
        {
            if old.markdown_transformers
                || old.custom_markdown_transformers
                || !old.message_renderer_types.is_empty()
                || !old.entry_renderer_types.is_empty()
            {
                startup_extensions = None;
                view.custom_render_pending = None;
                dirty |= view.invalidate_custom_message_renderings();
                dirty |= view.clear_markdown_renderings();
            }
            if old.tool_rendering {
                if !old.message_renderer_types.is_empty() || !view.resources.extensions.is_empty() {
                    startup_extensions = None;
                }
                view.tool_render_pending = None;
                view.tool_preview_pending = None;
                dirty |= view.invalidate_tool_renderings();
            }
            if view.clear_extension_chrome() {
                startup_extensions = None;
                dirty = true;
            }
            for warning in old.take_pending_warnings() {
                view.append(&warning);
                dirty = true;
            }
        }
        if !is_busy(&worker)
            && let Some(pending) = &view.pending_thinking
            && persist_pending_thinking(pending, &args).is_ok()
        {
            if pending.session == args.session && pending.previous_level != pending.level {
                args.selection_events
                    .push(pi_rs::LifecycleEvent::ThinkingLevelSelect {
                        level: pending.level.clone(),
                        previous_level: pending.previous_level.clone(),
                    });
            }
            view.pending_thinking = None;
        }
        if !is_busy(&worker) {
            for event in std::mem::take(&mut args.selection_events) {
                match notify_extension_selection(
                    &mut worker,
                    &mut args,
                    &mut view,
                    &mut theme,
                    &event,
                ) {
                    Ok(handled) => dirty |= handled,
                    Err(error) => {
                        view.append(&format!("Extension selection notification: {error}"));
                        dirty = true;
                    }
                }
            }
        }
        dirty |= view.llama.poll(&mut view.picker);
        if (view.picker.is_none()
            || view
                .picker
                .as_ref()
                .is_some_and(|picker| picker.title == "Loading thinking models"))
            && view.dialog().is_none()
            && let Some(discovery) = &view.model_list
        {
            let intent = discovery.intent.clone();
            match discovery.receiver.try_recv() {
                Ok(Ok(DiscoveredModelNames {
                    models,
                    provider_count,
                    llama_chat,
                })) => {
                    view.model_list = None;
                    if let Some(catalog) = llama_chat {
                        args.llama_chat_catalog = Some(catalog);
                    }
                    if provider_count.is_some() {
                        view.footer_data.catalog_provider_count = provider_count;
                    }
                    if models.is_empty()
                        && !matches!(&intent, ModelListIntent::Select { query }
                            if !args.model_scope.is_empty()
                                || super::model_selection::qualified_model(query, &args.model_profiles).is_some())
                    {
                        if let Some(mut state) = view.thinking_settings.take() {
                            state
                                .parent
                                .show_feedback(Err("No models available".into()));
                            view.picker = Some(state.parent);
                        } else {
                            view.append("No models available");
                        }
                    } else {
                        match intent {
                            ModelListIntent::ThinkingSettings => {
                                let state =
                                    view.thinking_settings.as_mut().expect("thinking settings");
                                state.models = models;
                                let mut picker = Picker::new(
                                    "Thinking: select model",
                                    thinking_model_items(&state.models, &state.overrides),
                                );
                                picker.focus_thinking_model(&format!(
                                    "{}/{}",
                                    args.provider.id(),
                                    args.model
                                ));
                                view.picker = Some(picker);
                            }
                            ModelListIntent::Scope => {
                                let enabled = if args.model_scope.is_empty() {
                                    models.clone()
                                } else {
                                    args.model_scope
                                        .iter()
                                        .map(super::model_selection::ScopedChoice::qualified)
                                        .collect()
                                };
                                let presentation = model_picker_presentation(&args, &models);
                                view.picker = Some(Picker::scoped_models(
                                    args.provider.id(),
                                    models,
                                    enabled,
                                    presentation,
                                ));
                            }
                            ModelListIntent::Cycle { reverse } => {
                                view.available_models = models;
                                if let Err(error) =
                                    cycle_model(&mut args, &mut view, &mut worker, reverse)
                                {
                                    view.append(&error.to_string());
                                }
                            }
                            ModelListIntent::Select { query } => {
                                if let Err(error) = finish_model_selector(
                                    &mut args,
                                    &mut view,
                                    worker.as_mut(),
                                    models,
                                    query,
                                ) {
                                    view.append(&error.to_string());
                                }
                            }
                        }
                    }
                    dirty = true;
                }
                Ok(Err(error)) => {
                    view.model_list = None;
                    model_discovery_failed(
                        &mut args,
                        &mut view,
                        worker.as_mut(),
                        &intent,
                        &error.to_string(),
                    );
                    dirty = true;
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    view.model_list = None;
                    if view.thinking_settings.is_some()
                        || matches!(&intent, ModelListIntent::Select { .. } if !args.model_scope.is_empty())
                    {
                        model_discovery_failed(
                            &mut args,
                            &mut view,
                            worker.as_mut(),
                            &intent,
                            "Model discovery stopped",
                        );
                        dirty = true;
                    }
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => {}
            }
        }
        if view
            .picker
            .as_ref()
            .is_some_and(|picker| picker.title == "Loading thinking levels")
            && let Some(state) = &mut view.thinking_settings
            && let Some(receiver) = &state.levels
        {
            match receiver.try_recv() {
                Ok((mut levels, reasoning)) => {
                    if levels.is_empty() {
                        levels.push("off".into());
                    }
                    levels.dedup();
                    state.available_levels = levels;
                    state.available_reasoning = reasoning;
                    state.levels = None;
                    view.picker = Some(thinking_level_picker(state));
                    dirty = true;
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    state.levels = None;
                    thinking_level_input.clear();
                    let mut picker = state.model_picker.take().expect("model picker");
                    picker.show_feedback(Err("Thinking level discovery stopped".into()));
                    view.picker = Some(picker);
                    dirty = true;
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => {}
            }
        }
        if let Some(active) = &mut worker {
            for section in ChromeSection::ALL {
                let index = section.index();
                if view.extension_chrome.dynamic[index]
                    .as_ref()
                    .is_some_and(|chrome| Some(chrome.renderer) != active.chrome_renderers[index])
                {
                    view.mount_chrome_renderer(&section, None);
                    dirty = true;
                }
            }
            if (active.busy || active.bashing) && view.request_started.is_none() {
                view.request_started = Some(Instant::now());
            }
            let events: Vec<_> = active.drain_events();
            for mut value in events {
                if value["type"] == "backend_ready" {
                    dirty |= std::mem::take(&mut radius_waiting_for_backend);
                    if extension_changelog_session.take().as_ref() == Some(&args.session)
                        && let Ok(packages) =
                            serde_json::from_value::<Vec<_>>(value["extension_packages"].take())
                        && let Ok(Some(notice)) = changelog::startup_extensions(
                            &changelog_path,
                            &packages,
                            args.settings.boolean("collapseChangelog").unwrap_or(false),
                        )
                    {
                        view.append_entry(Entry::Changelog(notice));
                    }
                    active.message_renderer_types =
                        serde_json::from_value(value["custom_message_renderers"].clone())
                            .unwrap_or_default();
                    active.entry_renderer_types =
                        serde_json::from_value(value["custom_entry_renderers"].clone())
                            .unwrap_or_default();
                    active.markdown_transformers = value["markdown_transformers"] == true;
                    active.custom_markdown_transformers =
                        value["custom_markdown_transformers"] == true;
                    dirty |= view.clear_markdown_renderings();
                    dirty |= view.refresh_transcript_extension_renderers();
                    active.tool_rendering = value["tool_rendering"] == true;
                    view.tool_render_pending = None;
                    view.tool_preview_pending = None;
                    dirty |= view.invalidate_tool_renderings();
                }
                if matches!(
                    value["type"].as_str(),
                    Some(
                        "chrome_renderer_changed"
                            | "chrome_renderer_invalidated"
                            | "chrome_rendered"
                    )
                ) {
                    dirty |= view.receive_chrome_event(active, &value, &args, &theme);
                    continue;
                }
                if value["type"] == "tool_rendered" {
                    dirty |= view.receive_tool_render(value);
                    continue;
                }
                if value["type"] == "transcript_extension_rendered" {
                    dirty |= view.receive_transcript_extension_render(value);
                    continue;
                }
                if value["type"] == "autocomplete_fallback" {
                    view.reply_autocomplete_fallback(&args, active, &value)?;
                    continue;
                }
                if value["type"] == "autocomplete_result" {
                    dirty |= view.receive_dynamic_autocomplete(&args, Some(active), &value);
                    if let Some(key) = view.dynamic_autocomplete.take_submit() {
                        deferred_input
                            .push_front(crate::ui::input::InputEvent::Event(Event::Key(key)));
                    }
                    continue;
                }
                if value["type"] == "transcript_markdown_transformed" {
                    dirty |= view.receive_markdown_transform(&value);
                    continue;
                }
                if value["type"] == "response" && value["command"] == "get_share_context" {
                    if let Some((pending, snapshot)) = view.take_share_response(&value) {
                        start_share_upload(&mut view, pending, snapshot);
                        dirty = true;
                    }
                    continue;
                }
                if view.theme_worker_event(active, &value, &mut args, &mut theme)? {
                    dirty = true;
                    continue;
                }
                if value["type"] == "extension_ui_request" {
                    let was_expanded = view.expand_tools;
                    match view.ui_request(&value) {
                        Ok(Some((id, value))) => active
                            .send(json!({"type":"extension_ui_response","id":id,"value":value}))?,
                        Ok(None) => match value["method"].as_str() {
                            Some("setHeader") => {
                                active.chrome_renderers[ChromeSection::Header.index()] = None
                            }
                            Some("setFooter") => {
                                active.chrome_renderers[ChromeSection::Footer.index()] = None
                            }
                            _ => {}
                        },
                        Err(error) => {
                            view.append(&error.to_string());
                            active.send(json!({"type":"extension_ui_response","id":value["id"],"value":null}))?;
                        }
                    }
                    if view.expand_tools != was_expanded {
                        let state = if view.expand_tools {
                            "expanded"
                        } else {
                            "collapsed"
                        };
                        view.show_status(args.tui_mode, format!("Tool output: {state}"));
                    }
                    dirty = true;
                    continue;
                }
                if value["type"] == "extension_ui_cancelled" {
                    cancel_running_extension_editor(&mut external_editor, Some(&value));
                    view.cancel_extension_dialog(&value["id"]);
                    dirty = true;
                    continue;
                }
                if value["type"] == "backend_ready"
                    && let Some(error) = deferred_theme_error.take()
                {
                    view.append(&error);
                }
                if value["type"] == "response"
                    && value["command"] == "clear_queue"
                    && let Some(handoff) = &view.tree_handoff
                    && handoff.clear_id.is_some_and(|id| value["id"] == json!(id))
                {
                    let result = view.restore_queue(&value).and_then(|()| {
                        if active.busy && (active.compacting || view.summarizing) {
                            return Err(tree_compaction_in_progress());
                        }
                        if active.busy {
                            active.send(json!({"type":"cancel"}))?;
                        }
                        Ok(())
                    });
                    match result {
                        Ok(()) => {
                            view.tree_handoff.as_mut().expect("active handoff").clear_id = None
                        }
                        Err(error) => {
                            view.tree_handoff = None;
                            view.append(&error.to_string());
                        }
                    }
                    dirty = true;
                    continue;
                }
                let settled = value["type"] == "agent_settled";
                let success = value["success"] == true;
                if view.tree_navigation.is_some() {
                    match value["type"].as_str() {
                        Some(
                            "text_delta"
                            | "reasoning_delta"
                            | "reasoning_item_start"
                            | "reasoning_item_end"
                            | "text_item_start"
                            | "text_item_delta"
                            | "text_item_end",
                        ) => continue,
                        Some("error") => {
                            view.branch_error = value["message"].as_str().map(str::to_owned)
                        }
                        _ => {}
                    }
                }
                if value["type"] == "agent_started" {
                    active.busy = true;
                }
                if value["type"] == "bash_execution_end" {
                    active.bashing = false;
                    if !active.busy {
                        view.request_started = None;
                    }
                }
                let resources_changed = value["type"] == "resources_discovered";
                view.receive_worker(value, &mut args);
                if resources_changed
                    && !theme.is_extension_instance()
                    && let Some(name) = args.theme_setting()
                {
                    match load_resolved_theme(
                        name,
                        &args.theme_paths,
                        &args.workspace,
                        args.trusted,
                    ) {
                        Ok(next) => {
                            theme = next;
                            theme_watcher = ThemeWatcher::new(&theme);
                            deferred_theme_error = None;
                        }
                        Err(error) => {
                            if deferred_theme_error.take().is_some() {
                                view.append(&error.to_string());
                            }
                        }
                    }
                }
                if settled {
                    if view.finish_model_choice(&mut args) {
                        active.adopt_live_model(&args);
                    }
                    active.busy = false;
                    cancel_running_extension_editor(&mut external_editor, None);
                    view.dialogs.clear();
                    view.settle();
                    if let Some((id, _)) = view.tree_navigation.take() {
                        let result = if success {
                            restore_tree_position(&mut args, &mut view, id)
                        } else {
                            reopen_tree(&mut args, &mut view, id).map(|()| {
                                if let Some(picker) = &mut view.picker {
                                    picker.show_feedback(Err(view
                                        .branch_error
                                        .take()
                                        .unwrap_or_else(|| {
                                            "Branch navigation did not complete".into()
                                        })));
                                }
                            })
                        };
                        if let Err(error) = result {
                            view.append(&error.to_string());
                        }
                    }
                }
                dirty = true;
            }
            dirty |= view.prepare_chrome_render(active, &args, &theme);
            dirty |= view.prepare_transcript_extension_render(active, &args);
            dirty |= view.prepare_tool_render(active, &args);
            view.prepare_markdown_transform(active, &args);
            if let Some(status) = active.child.try_wait()? {
                let mut finished = worker.take().expect("active worker");
                view.custom_render_pending = None;
                view.clear_markdown_renderings();
                view.invalidate_custom_message_renderings();
                view.tool_render_pending = None;
                view.tool_preview_pending = None;
                view.invalidate_tool_renderings();
                for reader in finished.readers.drain(..) {
                    let _ = reader.join();
                }
                for value in finished.drain_events() {
                    if value["type"] == "response" && value["command"] == "get_share_context" {
                        continue;
                    }
                    view.receive_worker(value, &mut args);
                }
                if let Some(pending) = view.pending_share.take() {
                    start_share_upload(&mut view, pending, None);
                }
                view.live_model_choices.clear();
                view.live_model_applied = None;
                view.settle();
                view.cache_warming_status = None;
                cancel_running_extension_editor(&mut external_editor, None);
                view.dialogs.clear();
                if view.tree_handoff.take().is_some() {
                    view.append("Branch navigation stopped when the active worker exited");
                }
                if let Some(picker) = &mut view.picker {
                    picker.cancel_pending_tree_label();
                }
                if let Some((id, _)) = view.tree_navigation.take()
                    && let Err(error) = reopen_tree(&mut args, &mut view, id)
                {
                    view.append(&error.to_string());
                }
                view.clear_extension_chrome();
                if !status.success() {
                    view.append(&format!(
                        "Run stopped ({status}). Use /session to inspect its saved journal."
                    ));
                }
                view.request_started = None;
                view.phase = None;
                view.shell_running = false;
                dirty = true;
            }
        }
        if !is_busy(&worker)
            && view
                .tree_handoff
                .as_ref()
                .is_some_and(|handoff| handoff.clear_id.is_none())
        {
            let handoff = view.tree_handoff.take().expect("acknowledged tree handoff");
            if let Err(error) = start_tree_navigation(
                &args,
                &mut view,
                &mut worker,
                handoff.id,
                handoff.summarize,
                handoff.instructions,
            ) {
                view.append(&error.to_string());
            }
            dirty = true;
        }
        if view
            .custom_render_redraw_at
            .is_some_and(|at| Instant::now() >= at)
        {
            view.custom_render_redraw_at = None;
            view.regular.redraw = true;
            dirty = true;
        }
        if view.dialogs.is_empty()
            && view
                .pending_share
                .as_ref()
                .is_some_and(|pending| pending.started.elapsed() >= Duration::from_secs(15))
        {
            let pending = view.pending_share.take().expect("timed out share");
            start_share_upload(&mut view, pending, None);
            dirty = true;
        }
        if let Some(task) = &view.remote_task {
            match task.receiver.try_recv() {
                Ok(RemoteEvent::Notice(notice)) => {
                    view.append(&notice);
                    dirty = true;
                }
                Ok(RemoteEvent::DeviceCode { url, code }) => {
                    view.append(&format!(
                        "Enter code {code} at {url} · Enter opens browser and copies code"
                    ));
                    if let Some(task) = &mut view.remote_task {
                        task.device_code = Some((url, code));
                    }
                    dirty = true;
                }
                Ok(RemoteEvent::OpenRouterCode(sender)) => {
                    view.local_editor = Some((
                        LocalEditor::OpenRouterCode(Some(sender)),
                        crate::ui::dialog::Dialog::secret("OpenRouter code or redirect URL".into()),
                    ));
                    dirty = true;
                }
                Ok(RemoteEvent::CodexCode(sender)) => {
                    view.local_editor = Some((
                        LocalEditor::CodexCode(Some(sender)),
                        crate::ui::dialog::Dialog::secret(
                            "OpenAI Codex code or redirect URL".into(),
                        ),
                    ));
                    dirty = true;
                }
                Ok(RemoteEvent::AnthropicCode(sender)) => {
                    view.local_editor = Some((
                        LocalEditor::AnthropicCode(Some(sender)),
                        crate::ui::dialog::Dialog::secret("Anthropic code or redirect URL".into()),
                    ));
                    dirty = true;
                }
                Ok(RemoteEvent::RadiusRedirect(authorization_url, input)) => {
                    show_radius_redirect(&mut view, authorization_url, input);
                    dirty = true;
                }
                Ok(RemoteEvent::GoogleAiUltraRedirect {
                    authorization_url,
                    input,
                }) => {
                    view.local_editor = Some((
                        LocalEditor::GoogleAiUltraRedirect(Some(input)),
                        crate::ui::dialog::Dialog::masked_input(
                            "Sign in with Google (AI Ultra)".into(),
                            "Paste the final redirect URL if the browser is on another machine",
                            Some(format!(
                                "{}\nContinue with Google: {authorization_url}",
                                super::google_ai_ultra_auth::SIGN_IN_TERMS,
                            )),
                        ),
                    ));
                    dirty = true;
                }
                Ok(RemoteEvent::ForgetModelKey(provider)) => {
                    let mut keys = args.model_keys.clone();
                    keys.forget(provider);
                    if let Err(error) = args.replace_model_keys(keys) {
                        view.append(&format!("Model profile reload: {error}"));
                    }
                    view.invalidate_model_catalog();
                    dirty = true;
                }
                Ok(RemoteEvent::RefreshModelKeys) => {
                    view.invalidate_model_catalog();
                    args.thinking_profile = None;
                    auth_reload = Some(AuthReload::start(args.model_keys.revision().to_owned()));
                    dirty = true;
                }
                Ok(RemoteEvent::Finished(result)) => {
                    finish_remote_task(&mut view, result);
                    dirty = true;
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    view.remote_task = None;
                    clear_auth_editor(&mut view);
                    view.append("Operation stopped");
                    dirty = true;
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => {}
            }
        }
        if let Some(task) = &mut view.remote_task
            && let Some(receiver) = &task.device_copy
            && let Ok(copied) = receiver.try_recv()
        {
            task.device_copy = None;
            view.append(if copied {
                "Code copied to clipboard"
            } else {
                "Copy code manually"
            });
            dirty = true;
        }
        dirty |= view.dialog_mut().is_some_and(|dialog| {
            dialog.poll_authorization_url_copy(radius_copy_terminal, radius_copy_remote)
        });
        dirty |= view.poll_clipboard();
        dirty |= view.expire_flash();
        if view
            .scrollbar_activity
            .is_some_and(|at| at.elapsed() >= Duration::from_secs(1))
        {
            view.scrollbar_activity = None;
            dirty = true;
        }
        if let Some(terminal) = &mut _terminal {
            terminal.update_progress(
                args.settings.terminal_progress()
                    && worker.as_ref().is_some_and(|worker| worker.busy),
            )?;
        }
        if dirty {
            view.maybe_warn_about_anthropic_subscription(&args);
        }
        if !args.trust_pending
            && view.picker.is_none()
            && view.pending_transition.is_none()
            && !is_busy(&worker)
            && let Some((prompt, images)) = initial.pop_front()
        {
            match start_prompt(&args, &prompt, &images, &mut worker) {
                Ok(()) => {
                    let display = if prompt.starts_with("/skill:") {
                        view.resources.expand(&prompt)
                    } else {
                        None
                    };
                    view.lines
                        .push(Entry::user(display.unwrap_or_else(|| prompt.clone())));
                    view.remember_prompt(&prompt);
                }
                Err(error) => view.append(&error.to_string()),
            }
            dirty = true;
        }
        if let Some(editor) = &mut external_editor {
            match editor.poll() {
                Ok(None) => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                }
                outcome => {
                    let editor = external_editor.take().expect("active editor");
                    let result = if editor.cancelled {
                        None
                    } else {
                        Some(match outcome {
                            Ok(Some(status)) => editor.result(status),
                            Err(error) => Err(error),
                            Ok(None) => unreachable!(),
                        })
                    };
                    let target = editor.target;
                    drop(editor);
                    finish_external_editor(
                        &args,
                        &mut view,
                        &mut _terminal,
                        #[cfg(any(unix, windows))]
                        &mut editor_colors,
                        target,
                        result,
                    )?;
                    dirty = true;
                }
            }
        }
        if let Some(reporter) = &mut resume {
            reporter.report(&args, false)?;
        }
        if let Some(title) = view.pending_terminal_title.take() {
            execute!(std::io::stdout(), crossterm::terminal::SetTitle(title))?;
        }
        let busy = is_busy(&worker);
        let now = Instant::now();
        if view.radius_intro.as_ref().is_some_and(|intro| {
            view.radius_intro_blocked()
                || intro
                    .exiting
                    .is_some_and(|exiting| now.duration_since(exiting) >= RadiusIntro::EXIT)
        }) {
            view.radius_intro = None;
            dirty = true;
        }
        let radius_animating = view.radius_intro.is_some();
        view.sync_working_animation(busy, now);
        let refresh_status = busy || view.remote_task.is_some() || view.pending_share.is_some();
        if ((dirty || radius_animating) && last_frame.elapsed() >= frame_interval)
            || (refresh_status
                && view
                    .status_refresh_wait(now, last_frame, frame_interval)
                    .is_zero())
        {
            let frame = view.draw(&args, &theme, busy, &keys)?;
            if let Some(active) = &mut worker {
                for operation in frame.ready_edit_previews {
                    let _ = active.send(json!({
                        "type": "edit_preview_ready", "operation_id": operation,
                    }));
                }
            }
            dirty = frame.redraw;
            last_frame = Instant::now();
            if !radius_startup_checked
                && !args.trust_pending
                && (!radius_waiting_for_backend || worker.is_none())
            {
                radius_startup_checked = true;
                if args.settings.boolean("radiusIntroShown") != Some(true)
                    && view.editor.text.is_empty()
                    && view.draft_images.is_empty()
                    && !busy
                    && view.start_radius_intro(&args)
                {
                    view.draw(&args, &theme, busy, &keys)?;
                    last_frame = Instant::now();
                    match RadiusIntroSave::start() {
                        Ok(save) => radius_save = Some(save),
                        Err(error) => {
                            view.append(&format!(
                                "Could not save the Radius intro setting: {error}"
                            ));
                            dirty = true;
                        }
                    }
                }
            }
        }
        if let Some(save) = &radius_save
            && let Ok(result) = save.result.try_recv()
        {
            radius_save = None;
            if let Err(error) = result {
                view.append(&format!("Could not save the Radius intro setting: {error}"));
                dirty = true;
            }
        }
        #[cfg(any(unix, windows))]
        if let Some(terminal) = &mut _terminal {
            terminal.colors.poll_color_timeout()?;
            if let Some(snapshot) = terminal.colors.timeout_color_batch(Instant::now()) {
                let (changed, redraw) = apply_terminal_color_snapshot(snapshot, &mut theme);
                dirty |= redraw;
                if changed {
                    refresh_terminal_theme_selection(&args, &mut view, &mut theme);
                    dirty = true;
                }
            }
            dirty |= expire_initial_terminal_colors(&terminal.colors, &mut theme);
        }
        let input_wait = if dirty || radius_animating {
            frame_interval.saturating_sub(last_frame.elapsed())
        } else {
            Duration::from_millis(40)
        };
        let input_wait = if refresh_status {
            input_wait.min(view.status_refresh_wait(Instant::now(), last_frame, frame_interval))
        } else {
            input_wait
        };
        let picker_title = view.picker.as_ref().map(|picker| picker.title.as_str());
        let loading = picker_title == Some("Loading thinking levels");
        let ready = picker_title.is_some_and(|title| title.starts_with("Thinking level · "));
        let blocked =
            view.dialog().is_some() || view.local_editor.is_some() || view.share_blocks_input();
        let pending = if view.pending_transition.is_some() {
            thinking_level_input.clear();
            None
        } else {
            next_thinking_level_input(&mut thinking_level_input, loading, ready, blocked)
        };
        #[cfg(unix)]
        input.read_for_handoff(
            view.dialog()
                .is_some_and(crate::ui::dialog::Dialog::supports_external_editor),
        );
        let next_input = if let Some(event) = pending {
            Some(crate::ui::input::InputEvent::Event(event))
        } else if let Some(event) = deferred_input.pop_front() {
            Some(event)
        } else if let Some(event) = view.dynamic_autocomplete.next_input() {
            Some(crate::ui::input::InputEvent::Event(event))
        } else {
            input.next(input_wait)?
        };
        let event = match next_input {
            Some(crate::ui::input::InputEvent::Event(event)) => event,
            #[cfg(unix)]
            Some(crate::ui::input::InputEvent::KeyboardEnhancementFlags(flags)) => {
                if let Some(terminal) = &mut _terminal {
                    terminal.keyboard_reply(!flags.is_empty())?;
                }
                continue;
            }
            #[cfg(any(unix, windows))]
            Some(crate::ui::input::InputEvent::PrimaryDeviceAttributes) => {
                if let Some(terminal) = &mut _terminal {
                    if let Some(snapshot) = terminal
                        .colors
                        .receive_color_marker(&mut std::io::stdout())?
                    {
                        let (changed, redraw) = apply_terminal_color_snapshot(snapshot, &mut theme);
                        dirty |= redraw;
                        if changed {
                            refresh_terminal_theme_selection(&args, &mut view, &mut theme);
                            dirty = true;
                        }
                    }
                    if !terminal.colors.color_requery && terminal.colors.color_queries.is_empty() {
                        dirty |= finish_initial_terminal_colors(&mut theme);
                    }
                    #[cfg(unix)]
                    terminal.keyboard_reply(false)?;
                }
                continue;
            }
            #[cfg(any(unix, windows))]
            Some(crate::ui::input::InputEvent::CellSize { width, height }) => {
                if images::set_cell_dimensions(width, height) {
                    dirty = true;
                }
                continue;
            }
            #[cfg(any(unix, windows))]
            Some(crate::ui::input::InputEvent::TerminalColorInvalid { target }) => {
                if let Some(terminal) = &mut _terminal {
                    if let Some(snapshot) = terminal
                        .colors
                        .record_invalid_color(target, &mut std::io::stdout())?
                    {
                        let (changed, redraw) = apply_terminal_color_snapshot(snapshot, &mut theme);
                        dirty |= redraw;
                        if changed {
                            refresh_terminal_theme_selection(&args, &mut view, &mut theme);
                            dirty = true;
                        }
                    }
                    dirty |= settle_complete_colors(&terminal.colors, &mut theme);
                }
                continue;
            }
            #[cfg(any(unix, windows))]
            Some(crate::ui::input::InputEvent::TerminalPalette {
                index,
                red,
                green,
                blue,
            }) => {
                let snapshot = match &mut _terminal {
                    Some(terminal) => terminal.colors.record_color(
                        index,
                        [red, green, blue],
                        &mut std::io::stdout(),
                    )?,
                    None => None,
                };
                if let Some(snapshot) = snapshot {
                    let (changed, redraw) = apply_terminal_color_snapshot(snapshot, &mut theme);
                    dirty |= redraw;
                    if changed {
                        refresh_terminal_theme_selection(&args, &mut view, &mut theme);
                        dirty = true;
                    }
                }
                if let Some(terminal) = &mut _terminal {
                    dirty |= settle_complete_colors(&terminal.colors, &mut theme);
                }
                continue;
            }
            #[cfg(any(unix, windows))]
            Some(
                event @ (crate::ui::input::InputEvent::Appearance { .. }
                | crate::ui::input::InputEvent::TerminalColor { .. }),
            ) => {
                let changed = match event {
                    crate::ui::input::InputEvent::Appearance { dark } => {
                        let Some(terminal) = &mut _terminal else {
                            continue;
                        };
                        if !terminal.appearance_notifications {
                            continue;
                        }
                        let (changed, redraw_system) = handle_terminal_appearance(
                            &mut terminal.colors,
                            &mut theme,
                            dark,
                            &mut std::io::stdout(),
                        )?;
                        dirty |= redraw_system;
                        changed
                    }
                    crate::ui::input::InputEvent::TerminalColor {
                        foreground,
                        red,
                        green,
                        blue,
                    } => {
                        let snapshot = match &mut _terminal {
                            Some(terminal) => terminal.colors.record_color(
                                if foreground { 16 } else { 17 },
                                [red, green, blue],
                                &mut std::io::stdout(),
                            )?,
                            None => None,
                        };
                        if let Some(snapshot) = snapshot {
                            let (changed, redraw) =
                                apply_terminal_color_snapshot(snapshot, &mut theme);
                            dirty |= redraw;
                            changed
                        } else {
                            false
                        }
                    }
                    _ => unreachable!(),
                };
                if let Some(terminal) = &mut _terminal {
                    dirty |= settle_complete_colors(&terminal.colors, &mut theme);
                }
                if changed {
                    refresh_terminal_theme_selection(&args, &mut view, &mut theme);
                    dirty = true;
                }
                continue;
            }
            _ => continue,
        };
        if let Some(intro) = &mut view.radius_intro {
            match intro.input(&event, &keys) {
                Some(RadiusIntroAction::Login) => {
                    view.radius_intro = None;
                    if busy {
                        view.append("Wait for the current operation before changing provider authentication");
                    } else {
                        show_radius_methods(&mut view);
                    }
                    dirty = true;
                }
                Some(RadiusIntroAction::Close) => {
                    if intro.exiting.replace(Instant::now()).is_some() {
                        view.radius_intro = None;
                    }
                    dirty = true;
                }
                None => {}
            }
            if !matches!(event, Event::Resize(..) | Event::FocusLost) {
                continue;
            }
        }
        if let Event::Key(key) = &event
            && key.kind != KeyEventKind::Release
            && key.modifiers == (KeyModifiers::CONTROL | KeyModifiers::SHIFT)
            && matches!(key.code, KeyCode::Char('d' | 'D'))
        {
            view.show_debug_log(&args, &theme);
            dirty = true;
            continue;
        }
        if view
            .picker
            .as_ref()
            .is_some_and(|picker| picker.title == "Loading thinking levels")
            && view.dialog().is_none()
            && view.local_editor.is_none()
            && !view.share_blocks_input()
            && view.pending_transition.is_none()
            && buffer_thinking_level_input(
                &mut thinking_level_input,
                &event,
                matches!(&event, Event::Key(key) if key.kind != KeyEventKind::Release && keys.matches("tui.select.cancel", *key)),
            )
        {
            continue;
        }
        if view.pending_transition.is_some() {
            match &event {
                Event::Key(key) if key.code == KeyCode::Esc => {
                    view.pending_transition = None;
                    view.append("Session transition cancelled");
                    dirty = true;
                    continue;
                }
                Event::Key(_) | Event::Mouse(_) | Event::Paste(_) => continue,
                _ => {}
            }
        }
        let Some(event) = view.dynamic_autocomplete.defer_input(event) else {
            continue;
        };
        let mut mouse_activate = false;
        let event = match event {
            Event::Mouse(mouse)
                if args.tui_mode != Some(TuiMode::Regular)
                    && view.dialog().is_none()
                    && view.picker.is_some() =>
            {
                let mut picker = view.picker.take().expect("picker checked above");
                let header_rows = view.fullscreen_header_rows;
                let action = if usize::from(mouse.column) < view.fullscreen_width
                    && let Some(row) = usize::from(mouse.row).checked_sub(header_rows)
                {
                    picker.mouse(mouse.kind, row)
                } else {
                    picker.clear_mouse_press();
                    MouseInput::Ignored
                };
                if matches!(action, MouseInput::Changed)
                    && let Some(settings) = &view.theme_settings
                {
                    match settings.preview(&picker, &args) {
                        Ok(next) => theme = next,
                        Err(error) => picker.show_feedback(Err(error.to_string())),
                    }
                }
                view.picker = Some(picker);
                match action {
                    MouseInput::Activate => {
                        mouse_activate = true;
                        Event::Key(KeyEvent::new(KeyCode::F(255), KeyModifiers::NONE))
                    }
                    MouseInput::Changed => {
                        last_idle_interrupt = None;
                        dirty = true;
                        continue;
                    }
                    MouseInput::Ignored => continue,
                }
            }
            event => event,
        };
        match event {
            Event::Resize(..) => {
                view.mouse.clear();
                if let Some(picker) = &mut view.picker {
                    picker.clear_mouse_press();
                }
                view.scrollbar_dragging = false;
                if view.graphics.enabled() {
                    images::query_cell_size()?;
                }
                if args.tui_mode == Some(TuiMode::Regular) {
                    view.finish_regular()?;
                }
                dirty = true;
            }
            Event::Mouse(event) if args.tui_mode != Some(TuiMode::Regular) => {
                if view.fullscreen_mouse(event, &args) {
                    last_idle_interrupt = None;
                    dirty = true;
                }
            }
            Event::FocusLost if args.tui_mode != Some(TuiMode::Regular) => {
                view.panel_press = None;
                view.link_press = None;
                view.mouse.focus_lost();
                if let Some(picker) = &mut view.picker {
                    picker.clear_mouse_press();
                }
                view.scrollbar_dragging = false;
                dirty = true;
            }
            Event::Paste(text) => {
                if (view.remote_task.is_some()
                    && view.local_editor.is_none()
                    && view.dialogs.is_empty())
                    || view.share_blocks_input()
                {
                    continue;
                }
                last_idle_interrupt = None;
                if let Some((_, dialog)) = view.local_editor.as_mut() {
                    dialog.paste(&text);
                } else if let Some(dialog) = view.dialogs.front_mut() {
                    dialog.paste(&text);
                } else if let Some(search) = &mut view.search {
                    search.paste(&text);
                } else if let Some(picker) = &mut view.picker
                    && !picker.is_completion()
                {
                    picker.paste(&text);
                } else {
                    view.paste_editor_text(&text);
                }
                dirty = true;
            }
            Event::Key(key) if key.kind != KeyEventKind::Release => {
                dirty = true;
                if !mouse_activate && let Some(picker) = &mut view.picker {
                    picker.clear_mouse_press();
                }
                if view.share_blocks_input() {
                    if keys.action(key, true) == Some("app.interrupt") {
                        view.pending_share = None;
                        view.append("Share cancelled");
                    }
                    continue;
                }
                if handle_radius_redirect_key(
                    &mut view,
                    key,
                    &keys,
                    super::clipboard::start_radius_url_copy,
                ) {
                    continue;
                }
                if view.remote_task.is_some() && view.dialogs.is_empty() {
                    if keys.action(key, true) == Some("app.interrupt") {
                        interrupt_remote_task(&mut view);
                        continue;
                    }
                    if view.local_editor.is_none() {
                        if let Some((url, code)) = take_device_code_action(&mut view, key, &keys) {
                            view.append("Opening browser and copying code");
                            let (sender, receiver) = std::sync::mpsc::channel();
                            let cancel = if let Some(task) = &mut view.remote_task {
                                task.device_copy = Some(receiver);
                                task.device_cancel.clone()
                            } else {
                                continue;
                            };
                            let browser_cancel = cancel.clone();
                            tokio::spawn(async move {
                                let _ = run_device_side_effect(browser_cancel, async move {
                                    pi_rs_workbench::oauth_callback::open_browser(&url).await
                                })
                                .await;
                            });
                            tokio::spawn(async move {
                                if let Some(result) = run_device_side_effect(cancel, async move {
                                    sessions::copy_text_async(&code).await
                                })
                                .await
                                {
                                    let _ = sender.send(result.is_ok());
                                }
                            });
                        }
                        continue;
                    }
                }
                if view
                    .dialog()
                    .is_some_and(|dialog| dialog.external_editor_requested(key, &keys))
                {
                    external_editor = open_external_editor(
                        &args,
                        &mut view,
                        &mut _terminal,
                        #[cfg(any(unix, windows))]
                        &mut editor_colors,
                        true,
                    )?;
                    continue;
                }
                if let Some((mut editor, mut dialog)) = view.local_editor.take() {
                    match dialog.input(key, &keys) {
                        Some(pi_rs::UiResponse::Text(text)) => {
                            let result = match &mut editor {
                                LocalEditor::LlamaHubInput { search } => {
                                    view.llama.submit_input(&args, &mut view.picker, &text, *search)
                                }
                                LocalEditor::Setting(name) => serde_json::from_str(&text)
                                    .map_err(Error::from)
                                    .and_then(|value| {
                                        select(
                                            Selection::Setting(name.clone(), value),
                                            &mut args,
                                            &mut view,
                                            &mut theme,
                                            &mut worker,
                                        )
                                    })
                                    .map(|()| view.append("Setting saved")),
                                LocalEditor::BranchSummary(id) => start_tree_navigation(
                                    &args,
                                    &mut view,
                                    &mut worker,
                                    *id,
                                    true,
                                    Some(text),
                                ),
                                LocalEditor::OpenRouterCode(sender) => {
                                    if let Some(code) = super::openrouter_auth::manual_code(&text) {
                                        if let Some(sender) = sender.take() {
                                            let _ = sender.send(code);
                                        }
                                        Ok(())
                                    } else {
                                        Err(Error::Config("Enter an OpenRouter authorization code or redirect URL".into()))
                                    }
                                }
                                LocalEditor::AnthropicCode(sender) | LocalEditor::CodexCode(sender) => {
                                    if let Some(sender) = sender.take() { let _ = sender.send(text); }
                                    Ok(())
                                }
                                LocalEditor::RadiusRedirect(_) => unreachable!("handled above"),
                                LocalEditor::GoogleAiUltraRedirect(sender) => {
                                    if let Some(sender) = sender.take() {
                                        let _ = sender.send(Ok(text));
                                    }
                                    Ok(())
                                }
                                LocalEditor::BedrockChain => super::model_auth::save_bedrock_profile(None)
                                    .and_then(|()| super::model_auth::Keys::load())
                                    .map(|keys| { args.model_keys = keys; view.invalidate_model_catalog(); view.append("Using existing AWS credential chain for amazon-bedrock"); }),
                                LocalEditor::BedrockProfile => {
                                    super::model_auth::save_bedrock_profile(Some(text.trim()))
                                        .and_then(|()| super::model_auth::Keys::load())
                                        .map(|keys| {
                                            args.model_keys = keys;
                                            view.invalidate_model_catalog();
                                            view.append("AWS profile saved for amazon-bedrock");
                                        })
                                }
                                LocalEditor::VertexLogin(field) => {
                                    advance_vertex_login(field, text.trim(), &mut args, &mut view)
                                }
                                LocalEditor::CloudflareLogin(field) => {
                                    advance_cloudflare_login(field, text.trim(), &mut args, &mut view)
                                }
                                LocalEditor::CopilotEnterpriseDomain => {
                                    start_copilot_login(&mut view, &args.settings, Some(&text))
                                }
                                LocalEditor::ProviderKey(provider) => super::model_auth::save(
                                    provider,
                                    args.model_endpoint_for(
                                        provider,
                                        (provider == &args.provider).then_some(args.model.as_str()),
                                    ),
                                    &text,
                                )
                                .and_then(|()| super::model_auth::Keys::load())
                                .and_then(|keys| {
                                    args.replace_model_keys(keys)?;
                                    view.invalidate_model_catalog();
                                    view.append(&format!("API key saved for {}", provider.id()));
                                    Ok(())
                                }),
                            };
                            if let Err(error) = result {
                                dialog.set_error(error.to_string());
                                view.local_editor = Some((editor, dialog));
                            } else if matches!(editor, LocalEditor::Setting(_)) {
                                let items = settings_items(&args, &view, worker.as_ref());
                                if let Some(picker) = &mut view.picker {
                                    picker.refresh_settings(items);
                                }
                            }
                        }
                        Some(_) => {
                            if let LocalEditor::BranchSummary(id) = editor {
                                confirm_tree(&mut view, id);
                            } else if matches!(
                                editor,
                                LocalEditor::AnthropicCode(_)
                                    | LocalEditor::CodexCode(_)
                                    | LocalEditor::GoogleAiUltraRedirect(_)
                            ) {
                                interrupt_remote_task(&mut view);
                            }
                        }
                        None => view.local_editor = Some((editor, dialog)),
                    }
                    continue;
                }
                if let Some(dialog) = view.dialogs.front_mut() {
                    if let Some(value) = dialog.input(key, &keys) {
                        let id = dialog.id;
                        view.dialogs.pop_front();
                        if let Some(active) = &mut worker {
                            active.send(
                                json!({"type":"extension_ui_response","id":id,"value":value}),
                            )?;
                        }
                    }
                    continue;
                }
                // A completion menu owns list navigation and selection only.
                let picker_key = mouse_activate
                    || [
                        "tui.select.up",
                        "tui.select.down",
                        "tui.select.pageUp",
                        "tui.select.pageDown",
                        "tui.select.confirm",
                        "tui.select.cancel",
                        "tui.input.tab",
                        "app.message.followUp",
                    ]
                    .iter()
                    .any(|action| keys.matches(action, key));
                let refresh_extension_completion = if picker_key {
                    false
                } else {
                    let action = View::draft_key_action(
                        &keys,
                        view.extension_chrome.editor.as_ref(),
                        view.editor.text.is_empty() && view.draft_images.is_empty(),
                        key,
                    );
                    let suggesting = view.dynamic_autocomplete.is_suggesting()
                        || view.picker.as_ref().is_some_and(Picker::is_completion);
                    view.close_completion_menu();
                    suggesting
                        && (action.is_empty()
                            || action.starts_with("tui.editor.delete")
                            || matches!(
                                action,
                                "tui.editor.undo" | "tui.editor.yank" | "tui.editor.yankPop"
                            ))
                };
                if keys.matches("tui.select.cancel", key) {
                    view.dynamic_autocomplete.invalidate();
                }
                let mut completion_submit_action = None;
                if let Some(mut picker) = view.picker.take() {
                    let input = if mouse_activate {
                        picker.activate_mouse_selection(&keys)
                    } else {
                        picker.input(key, &keys)
                    };
                    match input {
                        Input::Continue => {
                            if let Some(settings) = &view.theme_settings {
                                match settings.preview(&picker, &args) {
                                    Ok(next) => theme = next,
                                    Err(error) => picker.show_feedback(Err(error.to_string())),
                                }
                            }
                            view.picker = Some(picker);
                        }
                        Input::Cancel => {
                            if llama::cancel(&mut view, &picker) {
                                continue;
                            }
                            if picker.title == BUG_REPORT_PICKER_TITLE {
                                view.append("Bug report cancelled");
                                continue;
                            }
                            if picker.is_toggle_settings_submenu()
                                && let Some(mut parent) = view.toggle_settings_parent.take()
                            {
                                parent.refresh_settings(settings_items(
                                    &args,
                                    &view,
                                    worker.as_ref(),
                                ));
                                view.picker = Some(parent);
                                continue;
                            }
                            if let Some(mut state) = view.thinking_settings.take() {
                                if let Some(model_picker) = state.model_picker.take() {
                                    state.levels = None;
                                    state.selected = None;
                                    view.picker = Some(model_picker);
                                    view.thinking_settings = Some(state);
                                } else {
                                    if picker.title == "Loading thinking models" {
                                        view.model_list = None;
                                    }
                                    state.parent.refresh_settings(settings_items(
                                        &args,
                                        &view,
                                        worker.as_ref(),
                                    ));
                                    view.picker = Some(state.parent);
                                }
                                continue;
                            }
                            if let Some(mut settings) = view.theme_settings.take() {
                                match settings.stage {
                                    ThemeSettingsStage::Single => {
                                        theme = load_resolved_theme(
                                            args.theme_setting().unwrap_or("system"),
                                            &args.theme_paths,
                                            &args.workspace,
                                            args.trusted,
                                        )
                                        .unwrap_or(settings.original);
                                        view.picker = Some(settings.parent);
                                    }
                                    ThemeSettingsStage::Automatic
                                    | ThemeSettingsStage::Light
                                    | ThemeSettingsStage::Dark => {
                                        settings.stage =
                                            if settings.stage == ThemeSettingsStage::Automatic {
                                                ThemeSettingsStage::Single
                                            } else {
                                                ThemeSettingsStage::Automatic
                                            };
                                        let next = settings.picker(&args);
                                        if let Ok(preview) = settings.preview(&next, &args) {
                                            theme = preview;
                                        }
                                        view.picker = Some(next);
                                        view.theme_settings = Some(settings);
                                    }
                                }
                                continue;
                            }
                            if let Some(id) = view.tree_confirmation.take()
                                && let Err(error) = reopen_tree(&mut args, &mut view, id)
                            {
                                view.append(&error.to_string());
                            }
                        }
                        Input::CopyTreeRecord(id) => {
                            picker.show_feedback(
                                Session::snapshot(&args.session)
                                    .and_then(|session| sessions::tree_record_text(&session, id))
                                    .and_then(|text| sessions::copy_text(&text))
                                    .map(|()| "Copied entry".into())
                                    .map_err(|error| error.to_string()),
                            );
                            view.picker = Some(picker);
                        }
                        Input::SetTreeLabel(id, label) => {
                            let label = (!label.is_empty()).then_some(label);
                            let result = if let Some(active) =
                                worker.as_mut().filter(|worker| worker.busy)
                            {
                                let request = uuid::Uuid::new_v4();
                                active.send(json!({
                                    "type":"set_session_label","target":id,"label":label,"id":request,
                                })).map(|()| picker.track_tree_label(request, id))
                            } else {
                                args.open_session().and_then(|mut session| {
                                    session.set_label(id, label)?;
                                    picker.refresh_tree(
                                        session_tree::picker(&session, TreeFilter::Default),
                                        id,
                                    );
                                    Ok(())
                                })
                            };
                            if let Err(error) = result {
                                picker.show_feedback(Err(error.to_string()));
                            }
                            view.picker = Some(picker);
                        }
                        Input::UpdateModelScope { save } => {
                            if let Some((catalog, enabled)) = picker.model_scope() {
                                let result = update_model_scope(
                                    &mut args, &mut view, catalog, enabled, save,
                                );
                                if save {
                                    picker.show_feedback(
                                        result
                                            .map(|()| "Model selection saved to settings".into())
                                            .map_err(|error| error.to_string()),
                                    );
                                }
                            }
                            view.picker = Some(picker);
                        }
                        Input::Save(selection) => {
                            let result = save_picker_selection(
                                selection,
                                &mut args,
                                &mut view,
                                worker.as_mut(),
                            );
                            if let Err(error) = result {
                                picker.show_feedback(Err(error.to_string()));
                                view.picker = Some(picker);
                            }
                        }
                        Input::Select(selection) => {
                            view.tree_confirmation = None;
                            match selection {
                                Selection::LlamaDownloadInput | Selection::LlamaSearch => {
                                    view.picker = Some(picker);
                                    llama::edit(
                                        &mut view,
                                        matches!(selection, Selection::LlamaSearch),
                                        None,
                                    );
                                    continue;
                                }
                                Selection::LlamaSearchResult(id) => {
                                    view.picker = Some(picker);
                                    llama::edit(&mut view, false, Some(id));
                                    continue;
                                }
                                Selection::LlamaStopDownload => {
                                    view.llama.confirm_stop(&mut view.picker, picker);
                                    continue;
                                }
                                _ => {}
                            }
                            if let Selection::LlamaStatus {
                                id,
                                action: Some(action),
                                ..
                            } = selection
                            {
                                view.llama.confirm(&mut view.picker, picker, action, id);
                                continue;
                            }
                            // A leading slash word opens the command-name menu.
                            // File completions elsewhere can also start with "/".
                            let submits_command = if picker.is_extension_completion() {
                                view.dynamic_autocomplete.submits_command()
                            } else {
                                matches!(&selection, Selection::Completion { range, .. }
                                    if view.editor.text[..range.start].trim().is_empty()
                                        && view.editor.text[range.start..].starts_with('/'))
                            };
                            if !mouse_activate && submits_command {
                                if keys.matches("app.message.followUp", key) {
                                    completion_submit_action = Some("app.message.followUp");
                                } else if keys.matches("tui.select.confirm", key)
                                    && !keys.matches("tui.input.tab", key)
                                {
                                    completion_submit_action = Some("tui.input.submit");
                                }
                            }
                            let settings = picker.title == "Settings";
                            if settings
                                && let Selection::EditSetting(name) = &selection
                                && matches!(name.as_str(), "warnings" | "notices")
                            {
                                let title = if name == "warnings" {
                                    "Warnings"
                                } else {
                                    "Notices"
                                };
                                view.toggle_settings_parent = Some(picker);
                                view.picker =
                                    Some(Picker::new(title, toggle_settings_items(&args, title)));
                                continue;
                            }
                            if settings
                                && matches!(&selection, Selection::EditSetting(name) if name == "theme")
                            {
                                let theme_settings = ThemeSettings::new(picker, &args, &theme);
                                view.picker = Some(theme_settings.picker(&args));
                                view.theme_settings = Some(theme_settings);
                                continue;
                            }
                            if settings
                                && matches!(&selection, Selection::EditSetting(name) if name == "modelThinkingLevels")
                            {
                                if view.model_list.is_some() {
                                    picker.show_feedback(Err(
                                        "Model discovery is already in progress".into(),
                                    ));
                                    view.picker = Some(picker);
                                } else {
                                    view.thinking_settings = Some(ThinkingSettings {
                                        parent: picker,
                                        models: Vec::new(),
                                        overrides: args.settings.value()["modelThinkingLevels"]
                                            .as_object()
                                            .cloned()
                                            .unwrap_or_default(),
                                        model_picker: None,
                                        selected: None,
                                        levels: None,
                                        available_levels: Vec::new(),
                                        available_reasoning: None,
                                    });
                                    start_model_picker(
                                        &args,
                                        &mut view,
                                        ModelListIntent::ThinkingSettings,
                                    );
                                    view.picker =
                                        Some(Picker::new("Loading thinking models", Vec::new()));
                                }
                                continue;
                            }
                            if let Selection::ThinkingModel(model) = &selection {
                                match start_thinking_levels(&args, model) {
                                    Ok(receiver) => {
                                        let state = view
                                            .thinking_settings
                                            .as_mut()
                                            .expect("thinking settings picker");
                                        state.selected = Some(model.clone());
                                        state.levels = Some(receiver);
                                        state.model_picker = Some(picker);
                                        view.picker = Some(Picker::new(
                                            "Loading thinking levels",
                                            Vec::new(),
                                        ));
                                    }
                                    Err(error) => {
                                        picker.show_feedback(Err(error.to_string()));
                                        view.picker = Some(picker);
                                    }
                                }
                                continue;
                            }
                            if let Selection::ThinkingOverride(level) = &selection {
                                let mut state = view
                                    .thinking_settings
                                    .take()
                                    .expect("thinking settings picker");
                                let model =
                                    state.selected.as_deref().expect("selected thinking model");
                                let result = if let Some(level) = level {
                                    args.settings.set_user_member(
                                        "modelThinkingLevels",
                                        model,
                                        json!(level),
                                    )
                                } else {
                                    args.settings
                                        .remove_user_member("modelThinkingLevels", model)
                                };
                                match result {
                                    Ok(()) => {
                                        if let Some(level) = level {
                                            state.overrides.insert(model.to_owned(), json!(level));
                                        } else {
                                            state.overrides.remove(model);
                                        }
                                        if let Some((provider, id)) =
                                            super::model_selection::qualified_model(
                                                model,
                                                &args.model_profiles,
                                            )
                                            && provider == args.provider
                                            && id == args.model
                                        {
                                            let requested = level.as_deref().unwrap_or_else(|| {
                                                args.settings
                                                    .thinking_without_qualified_override(id)
                                                    .unwrap_or("medium")
                                            });
                                            let effective = super::thinking::clamp(
                                                requested,
                                                &state.available_levels,
                                            )
                                            .to_owned();
                                            args.thinking_profile = Some((
                                                args.model.clone(),
                                                state.available_levels.clone(),
                                                state.available_reasoning,
                                            ));
                                            let previous_level = view
                                                .pending_thinking
                                                .as_ref()
                                                .filter(|pending| {
                                                    pending.session == args.session
                                                        && pending.model == args.model
                                                        && pending.provider.as_deref()
                                                            == args.recorded_provider()
                                                })
                                                .map(|pending| pending.previous_level.clone())
                                                .unwrap_or_else(|| {
                                                    args.thinking
                                                        .as_deref()
                                                        .unwrap_or("off")
                                                        .to_owned()
                                                });
                                            args.thinking = Some(effective.clone());
                                            view.pending_thinking = Some(PendingThinking {
                                                session: args.session.clone(),
                                                provider: args
                                                    .recorded_provider()
                                                    .map(str::to_owned),
                                                model: args.model.clone(),
                                                level: effective,
                                                previous_level,
                                            });
                                            if is_busy(&worker) {
                                                view.flash = Some(("Thinking level applies after the current response".into(), Instant::now()));
                                            }
                                        }
                                        let mut models =
                                            state.model_picker.take().expect("model picker");
                                        models.refresh_thinking_models(thinking_model_items(
                                            &state.models,
                                            &state.overrides,
                                        ));
                                        state.selected = None;
                                        view.picker = Some(models);
                                        view.thinking_settings = Some(state);
                                    }
                                    Err(error) => {
                                        picker.show_feedback(Err(error.to_string()));
                                        view.picker = Some(picker);
                                        view.thinking_settings = Some(state);
                                    }
                                }
                                continue;
                            }
                            if let Selection::ThemeSettings(action) = selection {
                                let mut state =
                                    view.theme_settings.take().expect("theme settings picker");
                                let commit = match action {
                                    ThemeSettingsAction::Automatic => {
                                        state.stage = ThemeSettingsStage::Automatic;
                                        None
                                    }
                                    ThemeSettingsAction::Single => {
                                        state.stage = ThemeSettingsStage::Single;
                                        None
                                    }
                                    ThemeSettingsAction::Light => {
                                        state.stage = ThemeSettingsStage::Light;
                                        None
                                    }
                                    ThemeSettingsAction::Dark => {
                                        state.stage = ThemeSettingsStage::Dark;
                                        None
                                    }
                                    ThemeSettingsAction::Apply => {
                                        Some(format!("{}/{}", state.light, state.dark))
                                    }
                                    ThemeSettingsAction::Pick(name) => match state.stage {
                                        ThemeSettingsStage::Single => Some(name),
                                        ThemeSettingsStage::Light => {
                                            state.light = name;
                                            state.stage = ThemeSettingsStage::Automatic;
                                            None
                                        }
                                        ThemeSettingsStage::Dark => {
                                            state.dark = name;
                                            state.stage = ThemeSettingsStage::Automatic;
                                            None
                                        }
                                        ThemeSettingsStage::Automatic => None,
                                    },
                                };
                                if let Some(name) = commit {
                                    match select(
                                        Selection::Theme(name),
                                        &mut args,
                                        &mut view,
                                        &mut theme,
                                        &mut worker,
                                    ) {
                                        Ok(()) => {
                                            let mut parent = state.parent;
                                            parent.refresh_settings(settings_items(
                                                &args,
                                                &view,
                                                worker.as_ref(),
                                            ));
                                            view.picker = Some(parent);
                                        }
                                        Err(error) => {
                                            picker.show_feedback(Err(error.to_string()));
                                            view.picker = Some(picker);
                                            view.theme_settings = Some(state);
                                        }
                                    }
                                } else {
                                    let next = state.picker(&args);
                                    if let Ok(preview) = state.preview(&next, &args) {
                                        theme = preview;
                                    }
                                    view.picker = Some(next);
                                    view.theme_settings = Some(state);
                                }
                                continue;
                            }
                            let result =
                                select(selection, &mut args, &mut view, &mut theme, &mut worker);
                            if settings || picker.is_toggle_settings_submenu() {
                                let items = if settings {
                                    settings_items(&args, &view, worker.as_ref())
                                } else {
                                    toggle_settings_items(&args, &picker.title)
                                };
                                picker.refresh_settings(items);
                                if let Err(error) = result {
                                    picker.show_feedback(Err(error.to_string()));
                                }
                                view.picker = Some(picker);
                            } else if let Err(error) = result {
                                view.append(&error.to_string());
                            }
                        }
                    }
                    if completion_submit_action.is_none()
                        || view.dynamic_autocomplete.defer_submit(key)
                    {
                        continue;
                    }
                }
                if completion_submit_action.is_none() && args.tui_mode != Some(TuiMode::Regular) {
                    if keys.matches("tui.altScreen.search", key) {
                        last_idle_interrupt = None;
                        view.mouse.clear();
                        view.search = view.search.is_none().then(Search::default);
                        continue;
                    }
                    if let Some(search) = &mut view.search {
                        if keys.matches("tui.altScreen.searchClose", key) {
                            view.search = None;
                            continue;
                        }
                        if keys.matches("tui.altScreen.searchNext", key) {
                            search.navigate(true);
                            continue;
                        }
                        if keys.matches("tui.altScreen.searchPrevious", key) {
                            search.navigate(false);
                            continue;
                        }
                    }
                    if let Some(action) = keys.viewport_action(key) {
                        view.viewport.navigate(action);
                        view.scrollbar_activity = Some(Instant::now());
                        continue;
                    }
                    if let Some(search) = &mut view.search {
                        search.input(key, &keys);
                        continue;
                    }
                }
                if completion_submit_action.is_none()
                    && let Some(text) = view.keyboard_selection_text(&args, &keys, key)
                {
                    view.copy_selected_text(&text);
                    continue;
                }
                view.mouse.clear();
                let action = completion_submit_action.unwrap_or_else(|| {
                    View::draft_key_action(
                        &keys,
                        view.extension_chrome.editor.as_ref(),
                        view.editor.text.is_empty() && view.draft_images.is_empty(),
                        key,
                    )
                });
                if action != "app.interrupt" || is_busy(&worker) {
                    last_idle_interrupt = None;
                }
                if completion_submit_action.is_none()
                    && (view.editor.jump_key(action, key) || view.editor.action(action))
                {
                    if refresh_extension_completion
                        && !view.request_dynamic_suggestions(&args, worker.as_mut(), false, true)
                    {
                        complete_natural_input(&args, &mut view);
                    }
                    continue;
                }
                match action {
                    "app.suspend" => {
                        #[cfg(unix)]
                        {
                            view.suspend_terminal(&mut _terminal, &args, resume.as_mut())?;
                        }
                        #[cfg(not(unix))]
                        view.append("Suspending the terminal is unavailable on this platform");
                    }
                    "app.message.dequeue" | "app.interrupt" if view.tree_handoff.is_some() => {}
                    "app.message.dequeue" => {
                        view.request_queue_restore(&mut worker, &args, true);
                    }
                    "app.interrupt" if auth_reload.is_some() && !is_busy(&worker) => {
                        auth_reload = None;
                        view.append("Provider credential reload cancelled");
                    }
                    "app.interrupt" if worker.as_ref().is_some_and(|active| active.busy) => {
                        view.request_queue_restore(&mut worker, &args, false);
                        if let Some(active) = &mut worker {
                            let _ = active.send(json!({"type":"cancel"}));
                        }
                    }
                    "app.interrupt" if worker.as_ref().is_some_and(|active| active.bashing) => {
                        if let Some(active) = &mut worker {
                            let _ = active.send(json!({"type":"abort_bash"}));
                        }
                    }
                    "app.interrupt" => {
                        let action = args.settings.string("doubleEscapeAction").unwrap_or("tree");
                        if view.editor.text.starts_with('!') {
                            view.editor.take();
                            last_idle_interrupt = None;
                        } else if action != "none"
                            && view.editor.text.trim().is_empty()
                            && view.draft_images.is_empty()
                            && view.clipboard.is_none()
                        {
                            let now = Instant::now();
                            if last_idle_interrupt.take().is_some_and(|last| {
                                now.duration_since(last) < Duration::from_millis(500)
                            }) {
                                let command = if action == "fork" { "/fork" } else { "/tree" };
                                if let Err(error) =
                                    slash(command, &mut args, &mut view, Some(&mut worker))
                                {
                                    view.append(&error.to_string());
                                }
                            } else {
                                last_idle_interrupt = Some(now);
                            }
                        }
                    }
                    "app.session.tree"
                        if view.tree_handoff.is_none() && view.tree_navigation.is_none() =>
                    {
                        if let Err(error) = slash("/tree", &mut args, &mut view, Some(&mut worker))
                        {
                            view.append(&error.to_string());
                        }
                    }
                    "app.session.new" | "app.session.fork" | "app.session.resume"
                        if !is_busy(&worker) && view.tree_handoff.is_none() =>
                    {
                        let command = match action {
                            "app.session.new" => "/new",
                            "app.session.fork" => "/fork",
                            _ => "/resume",
                        };
                        if let Err(error) = slash(command, &mut args, &mut view, Some(&mut worker))
                        {
                            view.append(&error.to_string());
                        }
                    }
                    "app.message.copy" => {
                        match Session::snapshot(&args.session)
                            .and_then(|session| sessions::copy_last(&session))
                        {
                            Ok(()) => view.flash = Some(("Copied!".into(), Instant::now())),
                            Err(error) => view.append(&error.to_string()),
                        }
                    }
                    "app.model.cycleForward" | "app.model.cycleBackward" => {
                        if let Err(error) = cycle_model(
                            &mut args,
                            &mut view,
                            &mut worker,
                            action == "app.model.cycleBackward",
                        ) {
                            view.append(&error.to_string());
                        }
                    }
                    "app.thinking.cycle" => {
                        if let Err(error) = cycle_thinking(&mut args, &mut view, &mut worker) {
                            view.append(&error.to_string());
                        }
                    }
                    "app.tools.expand" => {
                        view.set_expand_tools(!view.expand_tools);
                        let state = if view.expand_tools {
                            "expanded"
                        } else {
                            "collapsed"
                        };
                        view.show_status(args.tui_mode, format!("Tool output: {state}"));
                    }
                    "app.thinking.toggle" => {
                        let hidden = !view.hide_thinking;
                        view.set_hide_thinking(hidden);
                        match args.settings.set_user("hideThinkingBlock", json!(hidden)) {
                            Ok(()) => {
                                let state = if hidden { "hidden" } else { "visible" };
                                view.show_status(
                                    args.tui_mode,
                                    format!("Thinking blocks: {state}"),
                                );
                            }
                            Err(error) => view.append(&error.to_string()),
                        }
                    }
                    "app.clipboard.pasteImage" => view.paste_clipboard(&args),
                    "app.clear" => {
                        if clear_editor_or_exit(&mut view, &mut last_clear, Instant::now()) {
                            break;
                        }
                    }
                    "app.exit" => break,
                    "app.editor.external" => {
                        external_editor = open_external_editor(
                            &args,
                            &mut view,
                            &mut _terminal,
                            #[cfg(any(unix, windows))]
                            &mut editor_colors,
                            false,
                        )?;
                    }
                    "tui.input.tab" => {
                        if !view.request_dynamic_suggestions(&args, worker.as_mut(), true, false) {
                            complete_input(&args, &mut view);
                        }
                    }
                    "app.model.select"
                        if !is_busy(&worker)
                            || worker.as_ref().is_some_and(|active| active.busy) =>
                    {
                        start_model_picker(
                            &args,
                            &mut view,
                            ModelListIntent::Select {
                                query: String::new(),
                            },
                        )
                    }
                    "tui.input.submit" if view.editor.continued_line() => {}
                    "tui.input.submit" | "app.message.followUp" => {
                        if view.tree_navigation.is_some() || view.tree_handoff.is_some() {
                            continue;
                        }
                        if view.clipboard.is_some() {
                            continue;
                        }
                        if !view.draft_images.is_empty()
                            && let Err(error) = view.draft_message(&view.editor.text).validate()
                        {
                            view.append(&error.to_string());
                            continue;
                        }
                        let input = view.editor.take();
                        if input.trim().is_empty() && view.draft_images.is_empty() {
                            continue;
                        }
                        if matches!(input.trim(), "/quit" | "/exit") {
                            break;
                        }
                        view.viewport.follow();
                        let auth_command =
                            matches!(input.split_whitespace().next(), Some("/login" | "/logout"));
                        let bug_command = input
                            .split_once(char::is_whitespace)
                            .map_or(input.as_str(), |(name, _)| name)
                            == "/bug";
                        if !auth_command && !bug_command {
                            view.remember_prompt(&input);
                        }
                        view.history_index = None;
                        if bug_command {
                            if let Err(error) =
                                slash(&input, &mut args, &mut view, Some(&mut worker))
                            {
                                view.append(&error.to_string());
                            }
                        } else if input.trim() == "/theme" {
                            let names = Theme::discover(
                                &args.theme_paths,
                                &args.workspace,
                                args.trusted,
                                false,
                            );
                            let title = format!(
                                "Select theme · {}",
                                theme
                                    .path
                                    .as_ref()
                                    .map(|path| path.display().to_string())
                                    .unwrap_or_else(|| theme.name.clone())
                            );
                            view.picker = Some(Picker::new(
                                &title,
                                names
                                    .into_iter()
                                    .map(|name| Item {
                                        label: name.clone(),
                                        selection: Selection::Theme(name),
                                    })
                                    .collect(),
                            ));
                        } else if let Some(name) = input.strip_prefix("/theme ") {
                            match load_resolved_theme(
                                name.trim(),
                                &args.theme_paths,
                                &args.workspace,
                                args.trusted,
                            ) {
                                Ok(next) => {
                                    args.settings.set_user("theme", json!(name.trim()))?;
                                    args.extension_theme = None;
                                    args.use_theme = Some(name.trim().into());
                                    theme = next;
                                    view.theme_refresh_requested = true;
                                }
                                Err(error) => view.append(&error.to_string()),
                            }
                        } else if input.trim() == "/hotkeys" {
                            view.append(&keys.describe());
                        } else if input.trim() == "/debug" {
                            view.show_debug_log(&args, &theme);
                        } else if input.trim() == "/radius"
                            && args.tui_mode != Some(TuiMode::Regular)
                            && view.draft_images.is_empty()
                        {
                            view.start_radius_intro(&args);
                        } else if input.trim() == "/changelog" {
                            view.append_entry(Entry::Changelog(changelog::full()));
                        } else if input.trim() == "/settings" {
                            view.settings_initial_wheel_lines = settings_wheel_lines(
                                &args.settings.value()["fullscreenWheelScrollLines"],
                            );
                            view.settings_wheel_selection = None;
                            view.picker = Some(Picker::new(
                                "Settings",
                                settings_items(&args, &view, worker.as_ref()),
                            ));
                        } else if input.starts_with('!') {
                            let excluded = input.starts_with("!!");
                            let command = input[if excluded { 2 } else { 1 }..].trim();
                            if !command.is_empty()
                                && let Err(error) = Worker::start_bash(
                                    &mut worker,
                                    &args,
                                    json!({"type":"bash","command":command,"exclude_from_context":excluded}),
                                )
                            {
                                view.append(&error.to_string());
                                view.editor.replace(input);
                            }
                        } else if (matches!(input.trim(), "/session" | "/share" | "/tree")
                            || (input.starts_with('/')
                                && matches!(
                                    input.split_whitespace().next(),
                                    Some("/model" | "/thinking" | "/llama")
                                )
                                && (!is_busy(&worker)
                                    || worker.as_ref().is_some_and(|active| active.busy))))
                            && view.draft_images.is_empty()
                        {
                            if let Err(error) =
                                slash(&input, &mut args, &mut view, Some(&mut worker))
                            {
                                view.append(&error.to_string());
                            }
                        } else if is_busy(&worker) && auth_command {
                            view.append("Wait for the current operation before changing provider authentication");
                        } else if worker.as_ref().is_some_and(|active| active.busy) {
                            let kind = if action == "app.message.followUp" {
                                "followup"
                            } else {
                                "steer"
                            };
                            match Worker::control_with_image_model(
                                &mut worker,
                                &args,
                                view.accepted_model(&args),
                                json!({"type":kind,"content":input,"images":view.draft_images}),
                            ) {
                                Ok(()) => view.draft_images.clear(),
                                Err(error) => view.append(&error.to_string()),
                            }
                        } else if input.starts_with('/') && is_busy(&worker) {
                            view.append("Wait for the shell command to finish");
                            view.editor.replace(input);
                        } else if input.trim() == "/reload" {
                            package_updates.cancel();
                            view.cache_warming_status = None;
                            view.dialogs.clear();
                            view.ui_status.clear();
                            view.footer_data.update_statuses(&view.ui_status);
                            view.widgets.clear();
                            view.clear_extension_chrome();
                            args.settings =
                                args.settings.reload_latest(&args.workspace, args.trusted)?;
                            view.live_fullscreen_wheel_lines = None;
                            args.extension_theme = None;
                            // Fullscreen exit replay uses the new protocol even
                            // if reload preparation is interrupted.
                            dirty |= view.update_image_protocol(&args, _terminal.as_ref())?;
                            for warning in args.settings.diagnostics() {
                                view.append(warning);
                            }
                            auth_reload =
                                Some(AuthReload::start(args.model_keys.revision().to_owned()));
                            view.append("Reloading provider credentials (Esc to cancel)");
                            view.reload_model_profiles(&mut args)?;
                            view.footer_data.catalog_provider_count = None;
                            if let Some(warning) = args.model_profiles.warning() {
                                view.append(warning);
                            }
                            {
                                let preparation = super::packages::prepare(&args);
                                tokio::pin!(preparation);
                                loop {
                                    tokio::select! {
                                        result = &mut preparation => break result?,
                                        _ = terminal_signal.notified() => {
                                            if super::process::TERMINAL_INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst) {
                                                interrupted = true;
                                                break 'interactive;
                                            }
                                            #[cfg(unix)]
                                            if SUSPEND_REQUESTED.swap(false, std::sync::atomic::Ordering::Relaxed) {
                                                view.suspend_terminal(&mut _terminal, &args, resume.as_mut())?;
                                            }
                                        },
                                    }
                                }
                            }
                            view.resources = super::resources::Resources::load(&args)?;
                            args.theme_paths = view.resources.themes.clone();
                            let (next, warning) = Keys::load_with_warning()?;
                            keys = next;
                            view.active_hotkeys = Some(keys.describe());
                            if let Some(warning) = warning {
                                view.append(&format!("Warning: {warning}"));
                            }
                            match load_resolved_theme(
                                args.theme_setting().unwrap_or("system"),
                                &args.theme_paths,
                                &args.workspace,
                                args.trusted,
                            ) {
                                Ok(next) => theme = next,
                                Err(error) => {
                                    if theme.is_extension_instance() {
                                        view.replace_extension_theme(&mut theme, Theme::system());
                                    }
                                    view.append(&error.to_string());
                                }
                            }
                            view.theme_refresh_requested = true;
                            view.append("Reloaded settings, context, skills, prompts, native extensions, MCP, keybindings and theme");
                            args.session_transition = Some(pi_rs::SessionStartReason::Reload);
                        } else if input.starts_with('/') {
                            match slash(&input, &mut args, &mut view, Some(&mut worker)) {
                                Ok(Some(next)) => worker = Some(next),
                                Ok(None) => {
                                    if let Some(mut request) = view.pending_request.take() {
                                        let prompt = request["type"] == "prompt";
                                        if prompt {
                                            request["images"] = json!(view.draft_images);
                                        }
                                        match start_request(&args, request, &mut worker) {
                                            Ok(()) if prompt => view.draft_images.clear(),
                                            Ok(()) => {}
                                            Err(error) => view.append(&error.to_string()),
                                        }
                                    }
                                }
                                Err(error) => view.append(&error.to_string()),
                            }
                        } else {
                            view.lines.push(Entry::user(input.clone()));
                            match start_prompt(&args, &input, &view.draft_images, &mut worker) {
                                Ok(()) => view.draft_images.clear(),
                                Err(error) => view.append(&error.to_string()),
                            }
                        }
                    }
                    action if view.editor_vertical_action(action) => {}
                    "" => {
                        if let KeyCode::Char(character) = key.code
                            && !key.modifiers.intersects(
                                KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER,
                            )
                        {
                            view.editor.type_character(character);
                            if !view.request_dynamic_suggestions(
                                &args,
                                worker.as_mut(),
                                false,
                                refresh_extension_completion,
                            ) {
                                complete_natural_input(&args, &mut view);
                            }
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    package_updates.cancel();
    drop(radius_save);
    // Stop terminal input and restore the terminal before any worker teardown,
    // which can block while a running command or extension shuts down.
    #[cfg(unix)]
    if let Some(terminal) = &mut _terminal {
        terminal.disable_keyboard_protocol();
    }
    #[cfg(all(unix, debug_assertions))]
    test_input_drain_barrier();
    let _ = input.drain(Duration::from_secs(1), Duration::from_millis(50));
    if !interrupted
        && !super::process::TERMINAL_INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst)
        && let Some(reporter) = &mut resume
    {
        reporter.clear()?;
    }
    let finish = if args.tui_mode == Some(TuiMode::Regular) {
        view.finish_regular()
    } else {
        Ok(())
    };
    drop(_terminal.take());
    view.terminal_closed = true;
    finish?;
    if is_busy(&worker) {
        drop(worker.take());
    }
    if let Some(pending) = view.pending_thinking.take() {
        persist_pending_thinking(&pending, &args)?;
        if pending.session == args.session && pending.previous_level != pending.level {
            args.selection_events
                .push(pi_rs::LifecycleEvent::ThinkingLevelSelect {
                    level: pending.level,
                    previous_level: pending.previous_level,
                });
        }
    }
    for event in std::mem::take(&mut args.selection_events) {
        if let Err(error) =
            notify_extension_selection(&mut worker, &mut args, &mut view, &mut theme, &event)
        {
            eprintln!("Extension selection notification: {error}");
        }
    }
    drop(worker);
    if args.tui_mode != Some(TuiMode::Regular)
        && args.settings.string("fullscreenExitOutput") != Some("resume-hint")
    {
        view.replay_transcript(&args, &theme)?;
    }
    if !args.no_session
        && args.session.is_file()
        && let Ok(profile) = &args.resume_agent_dir
        && profile
            .as_deref()
            .is_none_or(|path| path.to_str().is_some())
    {
        let path = args.session.to_string_lossy();
        let path = if cfg!(windows) {
            format!("'{}'", path.replace('\'', "''"))
        } else {
            shell_words::quote(&path).into_owned()
        };
        let profile = profile
            .as_deref()
            .and_then(std::path::Path::to_str)
            .map(|directory| {
                if cfg!(windows) {
                    format!(" --agent-dir '{}'", directory.replace('\'', "''"))
                } else {
                    format!(" --agent-dir {}", shell_words::quote(directory))
                }
            })
            .unwrap_or_default();
        println!("Resume this session with pi{profile} --session {path}");
    }
    if interrupted || super::process::TERMINAL_INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst)
    {
        Err(Error::Cancelled)
    } else {
        Ok(())
    }
}

// Let the PTY integration test deliver a release after protocol disable and
// before the drain starts, regardless of process scheduling.
#[cfg(all(unix, debug_assertions))]
fn test_input_drain_barrier() {
    use std::io::{Read, Write};
    let Some(address) = std::env::var_os("PI_RS_TEST_INPUT_DRAIN_BARRIER") else {
        return;
    };
    let Ok(address) = address.to_string_lossy().parse::<std::net::SocketAddr>() else {
        return;
    };
    if !address.ip().is_loopback() {
        return;
    }
    let Ok(mut socket) = std::net::TcpStream::connect_timeout(&address, Duration::from_secs(5))
    else {
        return;
    };
    let _ = socket.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = socket.set_write_timeout(Some(Duration::from_secs(5)));
    if socket.write_all(b"D").is_ok() {
        let _ = socket.read_exact(&mut [0]);
    }
}

fn show_startup_header(args: &Cli) -> bool {
    args.verbose || args.settings.boolean("quietStartup") != Some(true)
}

fn is_busy(worker: &Option<Worker>) -> bool {
    worker
        .as_ref()
        .is_some_and(|worker| worker.busy || worker.bashing)
}

fn persist_pending_thinking(pending: &PendingThinking, args: &Cli) -> Result<()> {
    let mut session = if args.bound_resume_paths(&pending.session).is_some() {
        super::program_resume::open_bound_session_at(args, &pending.session)?
    } else {
        Session::open(&pending.session)?
    };
    session.select_thinking_level(pending.provider.as_deref(), &pending.model, &pending.level)
}

fn start_prompt(
    args: &Cli,
    input: &str,
    images: &[pi_rs::ImageContent],
    worker: &mut Option<Worker>,
) -> Result<()> {
    start_request(
        args,
        json!({"type":"prompt","content":input,"images":images}),
        worker,
    )
}
fn start_request(args: &Cli, request: Value, worker: &mut Option<Worker>) -> Result<()> {
    Worker::submit(worker, args, request)
}

fn edit_provider_key(provider: super::Provider, view: &mut View) {
    let dialog = crate::ui::dialog::Dialog::secret(format!("{} API key", provider.id()));
    view.local_editor = Some((LocalEditor::ProviderKey(provider), dialog));
}

fn show_vertex_methods(view: &mut View) {
    view.picker = Some(Picker::new(
        "Google Vertex AI authentication",
        vec![
            Item {
                label: "Google Cloud API key".into(),
                selection: Selection::VertexApiKey,
            },
            Item {
                label: "Application Default Credentials".into(),
                selection: Selection::VertexAdc {
                    service_account: false,
                },
            },
            Item {
                label: "Service account credentials file".into(),
                selection: Selection::VertexAdc {
                    service_account: true,
                },
            },
        ],
    ));
}

fn edit_vertex_login(view: &mut View, field: VertexLoginField) {
    let title = match field {
        VertexLoginField::Project { .. } => "Enter Google Cloud project ID",
        VertexLoginField::Location { .. } => "Enter Google Cloud location",
        VertexLoginField::CredentialsPath { .. } => "Enter service account credentials file path",
    };
    let dialog = crate::ui::dialog::Dialog::new(
        uuid::Uuid::new_v4(),
        pi_rs::UiRequest::Input {
            title: title.into(),
            placeholder: None,
            initial_value: None,
            timeout: None,
        },
    );
    view.local_editor = Some((LocalEditor::VertexLogin(field), dialog));
}

fn advance_vertex_login(
    field: &VertexLoginField,
    text: &str,
    args: &mut Cli,
    view: &mut View,
) -> Result<()> {
    use super::vertex_auth::{save_login, validate_identifier};
    match field {
        VertexLoginField::Project { service_account } => {
            validate_identifier(text, "project ID")?;
            edit_vertex_login(
                view,
                VertexLoginField::Location {
                    project: text.into(),
                    service_account: *service_account,
                },
            );
            return Ok(());
        }
        VertexLoginField::Location {
            project,
            service_account: true,
        } => {
            validate_identifier(text, "location")?;
            edit_vertex_login(
                view,
                VertexLoginField::CredentialsPath {
                    project: project.clone(),
                    location: text.into(),
                },
            );
            return Ok(());
        }
        VertexLoginField::Location {
            project,
            service_account: false,
        } => {
            save_login(project, text, None)?;
        }
        VertexLoginField::CredentialsPath { project, location } => {
            let path = if let Some(relative) = text.strip_prefix("~/") {
                std::env::home_dir()
                    .ok_or_else(|| Error::Config("Home directory is unavailable".into()))?
                    .join(relative)
            } else {
                args.workspace.join(text)
            };
            save_login(project, location, Some(&path))?;
        }
    }
    args.replace_model_keys(super::model_auth::Keys::load()?)?;
    view.invalidate_model_catalog();
    view.append("Google Vertex AI credentials saved");
    if std::env::var("GOOGLE_CLOUD_API_KEY").is_ok_and(|key| !key.trim().is_empty()) {
        view.append("GOOGLE_CLOUD_API_KEY takes precedence over ADC.");
    }
    Ok(())
}

fn uses_cloudflare_login(provider: &super::Provider, args: &Cli) -> bool {
    matches!(
        provider.id(),
        "cloudflare-workers-ai" | "cloudflare-ai-gateway"
    ) && args.explicit_endpoint_for(provider).is_none()
        && !args.model_profiles.has_fixed_cloudflare_endpoint(
            provider,
            (provider == &args.provider).then_some(args.model.as_str()),
        )
}

fn edit_cloudflare_login(view: &mut View, field: CloudflareLoginField) {
    use crate::ui::dialog::Dialog;
    let dialog = match field {
        CloudflareLoginField::Key(_) => Dialog::secret("Enter Cloudflare API key".into()),
        _ => Dialog::new(
            uuid::Uuid::new_v4(),
            pi_rs::UiRequest::Input {
                title: match field {
                    CloudflareLoginField::Account { .. } => "Enter Cloudflare account ID",
                    _ => "Enter Cloudflare AI Gateway ID",
                }
                .into(),
                placeholder: None,
                initial_value: None,
                timeout: None,
            },
        ),
    };
    view.local_editor = Some((LocalEditor::CloudflareLogin(field), dialog));
}

fn advance_cloudflare_login(
    field: &CloudflareLoginField,
    text: &str,
    args: &mut Cli,
    view: &mut View,
) -> Result<()> {
    let (provider, key, account, gateway) = match field {
        CloudflareLoginField::Key(provider) => {
            if !super::model_auth::valid_key(text) {
                return Err(Error::Config("Enter a valid Cloudflare API key".into()));
            }
            edit_cloudflare_login(
                view,
                CloudflareLoginField::Account {
                    provider: provider.clone(),
                    key: text.into(),
                },
            );
            return Ok(());
        }
        CloudflareLoginField::Account { provider, key } => {
            if !super::operation_models::valid_cloudflare_account(text) {
                return Err(Error::Config("Enter a valid Cloudflare account ID".into()));
            }
            if provider.id() == "cloudflare-ai-gateway" {
                edit_cloudflare_login(
                    view,
                    CloudflareLoginField::Gateway {
                        provider: provider.clone(),
                        key: key.clone(),
                        account: text.into(),
                    },
                );
                return Ok(());
            }
            (provider, key.as_str(), text, None)
        }
        CloudflareLoginField::Gateway {
            provider,
            key,
            account,
        } => (provider, key.as_str(), account.as_str(), Some(text)),
    };
    if let Some(gateway) = gateway
        && let Some(base) = args.model_profiles.cloudflare_configured_base(
            provider,
            (provider == &args.provider).then_some(args.model.as_str()),
        )
        && !super::cloudflare_gateway::Route::matches_configured(base, account, gateway)
    {
        return Err(Error::Config(
            "Enter identifiers that match the configured Cloudflare route".into(),
        ));
    }
    super::model_auth::save_cloudflare_login(provider, key, account, gateway)?;
    args.replace_model_keys(super::model_auth::Keys::load()?)?;
    view.invalidate_model_catalog();
    view.append(&format!("Cloudflare API key saved for {}", provider.id()));
    Ok(())
}

fn remove_provider_key(provider: super::Provider, args: &mut Cli, view: &mut View) -> Result<()> {
    let removed = super::model_auth::remove(&provider)?;
    let mut keys = args.model_keys.clone();
    keys.forget(provider.id());
    let result = args.replace_model_keys(keys);
    view.invalidate_model_catalog();
    if provider.is_google_ai_ultra() {
        view.append(if removed {
            "Signed out of Google AI Ultra"
        } else {
            "No saved Google AI Ultra credentials"
        });
        return result;
    }
    view.append(&format!(
        "{} for {}",
        if removed {
            "Removed saved API key"
        } else {
            "No saved API key"
        },
        provider.id()
    ));
    result
}

fn model_picker_presentation(
    args: &Cli,
    models: &[String],
) -> std::collections::BTreeMap<String, ModelPickerMetadata> {
    models
        .iter()
        .filter_map(|model| {
            let (provider, id) =
                super::model_selection::qualified_model(model, &args.model_profiles)?;
            let metadata = args.model_profiles.model(&provider, id)?;
            Some((
                model.clone(),
                ModelPickerMetadata {
                    name: metadata.name,
                    label: metadata.label,
                    rank: metadata.rank.unwrap_or_default(),
                },
            ))
        })
        .collect()
}

fn exact_model_query(
    args: &Cli,
    query: &str,
    catalog: &[String],
) -> Result<Option<(super::Provider, String)>> {
    if query.is_empty() {
        return Ok(None);
    }
    if let Some((provider, id)) =
        super::model_selection::qualified_model(query, &args.model_profiles)
    {
        let exact = [id.trim(), query].into_iter().find_map(|id| {
            catalog
                .iter()
                .filter_map(|reference| {
                    super::model_selection::qualified_model(reference, &args.model_profiles)
                })
                .find_map(|(candidate, model)| {
                    (candidate == provider && model.eq_ignore_ascii_case(id)).then_some(model)
                })
                .map(str::to_owned)
                .or_else(|| {
                    args.model_profiles
                        .model_ids(&provider)
                        .into_iter()
                        .find(|model| model.eq_ignore_ascii_case(id))
                })
        });
        // A recognized qualifier anchors the command even when its model
        // is unlisted. Let discovery look on that provider before custom selection.
        return Ok(exact.map(|model| (provider, model)));
    }
    let local;
    let models = if !args.model_scope.is_empty() {
        local = args
            .model_scope
            .iter()
            .map(super::model_selection::ScopedChoice::qualified)
            .collect::<Vec<_>>();
        &local
    } else if catalog.is_empty() && query.contains(['/', ':']) {
        // A cold picker can resolve configured namespaced IDs and literal thinking-like tags.
        local = super::model_selection::configured_model_references(args);
        &local
    } else {
        catalog
    };
    let mut matches = models.iter().filter_map(|reference| {
        let (provider, model) =
            super::model_selection::qualified_model(reference, &args.model_profiles)?;
        model
            .eq_ignore_ascii_case(query)
            .then_some((provider, model))
    });
    let Some(first) = matches.next() else {
        return Ok(None);
    };
    if matches.any(|candidate| candidate != first) {
        return Err(Error::Config(format!(
            "Model {query:?} is ambiguous. Use provider/model to choose one."
        )));
    }
    Ok(Some((first.0, first.1.to_owned())))
}

fn model_discovery_failed(
    args: &mut Cli,
    view: &mut View,
    worker: Option<&mut Worker>,
    intent: &ModelListIntent,
    failure: &str,
) {
    let has_scope = !args.model_scope.is_empty();
    if let ModelListIntent::Select { query } = intent
        && (has_scope
            || super::model_selection::qualified_model(query, &args.model_profiles).is_some())
    {
        let models = view.available_models.clone();
        if let Err(error) = finish_model_selector(args, view, worker, models, query.clone()) {
            view.append(&error.to_string());
        } else if has_scope && let Some(picker) = &mut view.picker {
            picker.show_feedback(Err(failure.to_owned()));
        }
    } else if let Some(mut state) = view.thinking_settings.take() {
        state.parent.show_feedback(Err(failure.to_owned()));
        view.picker = Some(state.parent);
    } else {
        view.append(failure);
    }
}

fn finish_model_selector(
    args: &mut Cli,
    view: &mut View,
    worker: Option<&mut Worker>,
    models: Vec<String>,
    query: String,
) -> Result<()> {
    let exact = exact_model_query(args, &query, &models);
    view.available_models.clone_from(&models);
    if let Some((provider, model)) = exact? {
        return select_model(
            args,
            view,
            worker,
            provider,
            super::model_selection::Choice {
                model,
                thinking: None,
            },
            false,
        );
    }

    let provider = super::model_selection::qualified_model(&query, &args.model_profiles)
        .map(|(provider, _)| provider);
    let scoped_models: Vec<_> = args
        .model_scope
        .iter()
        .map(super::model_selection::ScopedChoice::qualified)
        .collect();
    let mut presentation = model_picker_presentation(args, &models);
    presentation.extend(model_picker_presentation(args, &scoped_models));
    let current = view.model_choice(args);
    let current = format!("{}/{}", current.provider.id(), current.model);
    let mut picker = Picker::select_models(models, presentation, query.clone())
        .with_model_picker_scope(scoped_models, current);
    if let Some(provider) = provider {
        let provider = provider.id();
        // Keep qualified queries working across providers when the active scope has no match.
        let has_match = picker.focus_model_provider(provider)
            || (picker.toggle_model_picker_scope() && picker.focus_model_provider(provider));
        if !has_match {
            // A qualified ID outside the catalog can still target a native custom route.
            return select_model_input(args, view, worker, &query, false);
        }
    }
    view.picker = Some(picker);
    Ok(())
}

fn save_picker_selection(
    selection: Selection,
    args: &mut Cli,
    view: &mut View,
    worker: Option<&mut Worker>,
) -> Result<()> {
    match selection {
        Selection::Model(model) => select_model_row(args, view, worker, &model, true),
        Selection::Thinking(thinking) => select_thinking_input(args, view, worker, &thinking, true),
        _ => Ok(()),
    }
}

fn select_model_row(
    args: &mut Cli,
    view: &mut View,
    worker: Option<&mut Worker>,
    reference: &str,
    save_default: bool,
) -> Result<()> {
    let (provider, model) =
        super::model_selection::qualified_model(reference, &view.model_choice(args).model_profiles)
            .ok_or_else(|| Error::Config(format!("Unknown model provider in {reference:?}")))?;
    select_model(
        args,
        view,
        worker,
        provider,
        super::model_selection::Choice {
            model: model.to_owned(),
            thinking: None,
        },
        save_default,
    )
}

fn select_model_input(
    args: &mut Cli,
    view: &mut View,
    worker: Option<&mut Worker>,
    input: &str,
    save_default: bool,
) -> Result<()> {
    let current = view.model_choice(args);
    let provider = super::model_selection::qualified_model(input, &current.model_profiles)
        .map_or_else(|| current.provider.clone(), |(provider, _)| provider);
    let available = view
        .available_models
        .iter()
        .filter_map(|model| super::model_selection::qualified_model(model, &current.model_profiles))
        .filter(|(candidate, _)| *candidate == provider)
        .map(|(_, model)| model.to_owned())
        .collect::<Vec<_>>();
    let selection = super::model_selection::split_with_profiles(
        input,
        &available,
        &provider,
        &current.model_profiles,
    )?;
    select_model(args, view, worker, provider, selection, save_default)
}

fn select_model(
    args: &mut Cli,
    view: &mut View,
    worker: Option<&mut Worker>,
    provider: super::Provider,
    selection: super::model_selection::Choice,
    save_default: bool,
) -> Result<()> {
    view.supersede_model_selection();
    let status = if save_default {
        format!("Default model: {}/{}", provider.id(), selection.model)
    } else {
        format!("Model: {}", selection.model)
    };
    if let Some(worker) = worker.filter(|worker| worker.busy) {
        let selected = view.prepare_live_choice(args).prepare_model_change(
            provider,
            selection.model,
            selection.thinking,
            pi_rs::ModelSelectSource::Set,
            crate::ModelChangeMode::Live,
        )?;
        let persist = save_default.then_some(SelectionDefault::Model);
        return view.stage_model_choice(worker, selected, status, persist);
    }
    args.change_model(
        provider,
        selection.model,
        selection.thinking,
        pi_rs::ModelSelectSource::Set,
    )?;
    if save_default {
        save_current_default_model(args)?;
    }
    view.show_status(args.tui_mode, status);
    Ok(())
}

fn save_current_default_model(args: &mut Cli) -> Result<()> {
    save_default_model(args, &args.provider.clone(), &args.model.clone())
}

fn save_default_model(args: &mut Cli, provider: &super::Provider, model: &str) -> Result<()> {
    let qualified = format!("{}/{model}", provider.id());
    let add_to_scope = !args.model_scope.is_empty()
        && !args
            .model_scope
            .iter()
            .any(|choice| &choice.provider == provider && choice.model == model);
    let mut values = vec![
        ("defaultProvider".into(), json!(provider.id())),
        ("defaultModel".into(), json!(model)),
    ];
    if add_to_scope {
        let mut enabled = args.settings.strings("enabledModels");
        if !enabled.is_empty()
            && !enabled
                .iter()
                .any(|value| value.eq_ignore_ascii_case(&qualified))
        {
            enabled.push(qualified);
            values.push(("enabledModels".into(), json!(enabled)));
        }
    }
    args.settings.set_user_values(&values)?;
    if add_to_scope {
        args.model_scope.push(super::model_selection::ScopedChoice {
            provider: provider.clone(),
            model: model.into(),
            thinking: None,
        });
    }
    Ok(())
}

fn cycle_model(
    args: &mut Cli,
    view: &mut View,
    worker: &mut Option<Worker>,
    reverse: bool,
) -> Result<()> {
    use super::model_selection::{ScopedChoice, next_model, qualified_model};
    view.supersede_model_selection();
    let current = view.model_choice(args);
    let discovered;
    let choices = if args.model_scope.is_empty() {
        if view.available_models.is_empty() {
            start_model_picker(args, view, ModelListIntent::Cycle { reverse });
            return Ok(());
        }
        discovered = view
            .available_models
            .iter()
            .filter_map(|model| qualified_model(model, &current.model_profiles))
            .map(|(provider, model)| ScopedChoice {
                provider,
                model: model.to_owned(),
                thinking: None,
            })
            .collect::<Vec<_>>();
        discovered.as_slice()
    } else {
        args.model_scope.as_slice()
    };
    let Some(choice) = next_model(current, choices, reverse) else {
        let text = if args.model_scope.is_empty() {
            "Only one model available"
        } else {
            "Only one model in scope"
        };
        view.show_status(args.tui_mode, text.into());
        return Ok(());
    };
    if let Some(worker) = worker.as_mut().filter(|worker| worker.busy) {
        let selected = view.prepare_live_choice(args).prepare_model_change(
            choice.provider,
            choice.model,
            choice.thinking,
            pi_rs::ModelSelectSource::Cycle,
            crate::ModelChangeMode::Live,
        )?;
        let status = model_cycle_status(&selected, None);
        return view.stage_model_choice(worker, selected, status, None);
    }
    args.change_model(
        choice.provider,
        choice.model,
        choice.thinking,
        pi_rs::ModelSelectSource::Cycle,
    )?;
    view.show_status(args.tui_mode, model_cycle_status(args, None));
    Ok(())
}

fn model_cycle_status(args: &Cli, reasoning: Option<bool>) -> String {
    let name = args
        .model_profiles
        .model(&args.provider, &args.model)
        .and_then(|model| model.name)
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| args.model.clone());
    let mut status = format!("Switched to {name}");
    if let Some(level) = args.thinking.as_deref().filter(|level| *level != "off")
        && reasoning.or_else(|| super::thinking::adopted_reasoning(args)) == Some(true)
    {
        status.push_str(&format!(" (thinking: {level})"));
    }
    status
}

fn select_thinking_input(
    args: &mut Cli,
    view: &mut View,
    worker: Option<&mut Worker>,
    requested: &str,
    save_default: bool,
) -> Result<()> {
    let status_prefix = if save_default {
        "Default thinking level"
    } else {
        "Thinking level"
    };
    if let Some(worker) = worker.filter(|worker| worker.busy) {
        let mut selected = view.prepare_live_choice(args);
        let level = super::thinking::resolve(&mut selected, requested)?;
        super::thinking::select(&mut selected, &level);
        let status = format!("{status_prefix}: {level}");
        let persist = save_default.then_some(SelectionDefault::Thinking(level));
        return view.stage_model_choice(worker, selected, status, persist);
    }
    super::thinking::set(args, requested)?;
    let level = args.thinking.as_deref().unwrap_or("off");
    if save_default {
        args.settings
            .set_user("defaultThinkingLevel", json!(level))?;
    }
    view.show_status(args.tui_mode, format!("{status_prefix}: {level}"));
    Ok(())
}

fn cycle_thinking(args: &mut Cli, view: &mut View, worker: &mut Option<Worker>) -> Result<()> {
    let level = if let Some(worker) = worker.as_mut().filter(|worker| worker.busy) {
        let mut selected = view.prepare_live_choice(args);
        if let Some(level) = super::thinking::next_level(&mut selected) {
            super::thinking::select(&mut selected, &level);
            return view.stage_model_choice(
                worker,
                selected,
                format!("Thinking level: {level}"),
                None,
            );
        }
        None
    } else {
        super::thinking::cycle(args)?
    };
    view.show_status(
        args.tui_mode,
        level.map_or_else(
            || "Current model does not support thinking".into(),
            |level| format!("Thinking level: {level}"),
        ),
    );
    Ok(())
}

fn show_bedrock_methods(view: &mut View) {
    view.picker = Some(Picker::new(
        "Select Amazon Bedrock authentication method",
        vec![
            Item {
                label: "Bearer token".into(),
                selection: Selection::BedrockBearer,
            },
            Item {
                label: "AWS profile".into(),
                selection: Selection::BedrockProfile,
            },
            Item {
                label: "Existing AWS credential chain".into(),
                selection: Selection::BedrockChain,
            },
        ],
    ));
}

fn show_radius_methods(view: &mut View) {
    view.picker = Some(Picker::new(
        "Sign in to Radius",
        vec![
            Item {
                label: "Sign in with browser".into(),
                selection: Selection::LoginRadius(radius_auth::Method::Browser),
            },
            Item {
                label: "Sign in with device code".into(),
                selection: Selection::LoginRadius(radius_auth::Method::Device),
            },
        ],
    ));
}

fn show_anthropic_methods(view: &mut View) {
    view.picker = Some(Picker::new(
        "Sign in to Anthropic",
        vec![
            Item {
                label: "Browser login".into(),
                selection: Selection::LoginAnthropic(super::anthropic_auth::LoginMethod::Browser),
            },
            Item {
                label: "Copy code login (headless)".into(),
                selection: Selection::LoginAnthropic(super::anthropic_auth::LoginMethod::CopyCode),
            },
        ],
    ));
}

fn start_anthropic_login(
    view: &mut View,
    settings: &crate::config::Settings,
    method: super::anthropic_auth::LoginMethod,
) {
    let settings = settings.clone();
    let control = super::meta_auth::LoginControl::default();
    let task_control = control.clone();
    let mut task = RemoteTask::start(
        "Signing in to Anthropic",
        "Anthropic login cancelled",
        move |sender| async move {
            super::anthropic_auth::login(&settings, method, task_control, |url, manual| {
                let _ = sender.send(RemoteEvent::Notice(format!(
                    "Continue in your browser: {url}"
                )));
                let _ = sender.send(RemoteEvent::AnthropicCode(manual));
            })
            .await?;
            let _ = sender.send(RemoteEvent::RefreshModelKeys);
            Ok(vec!["Signed in to Anthropic".into()])
        },
    );
    task.meta_login_control = Some(control);
    view.remote_task = Some(task);
}

fn start_kimi_logout(view: &mut View) {
    view.remote_task = Some(RemoteTask::start(
        "Signing out of Kimi Code",
        "Kimi Code logout cancelled",
        move |sender| async move {
            let removed = super::kimi_auth::logout().await?;
            let _ = sender.send(RemoteEvent::ForgetModelKey("kimi-coding"));
            let _ = sender.send(RemoteEvent::RefreshModelKeys);
            Ok(vec![
                if removed {
                    "Signed out of Kimi Code"
                } else {
                    "No saved Kimi Code credential"
                }
                .into(),
            ])
        },
    ));
}

fn take_device_code_action(
    view: &mut View,
    key: KeyEvent,
    keys: &Keys,
) -> Option<(String, String)> {
    if !keys.matches("tui.select.confirm", key) {
        return None;
    }
    view.remote_task.as_mut()?.device_code.take()
}

fn start_codex_login(
    view: &mut View,
    settings: &crate::config::Settings,
    method: super::codex_auth::Method,
) {
    let settings = settings.clone();
    let control = super::meta_auth::LoginControl::default();
    let task_control = control.clone();
    let mut task = RemoteTask::start(
        "Signing in to OpenAI Codex",
        "OpenAI Codex login cancelled",
        move |sender| async move {
            super::codex_auth::login(&settings, task_control, method, |notice| match notice {
                super::codex_auth::Notice::Device { url, code } => {
                    let _ = sender.send(RemoteEvent::DeviceCode {
                        url: url.to_owned(),
                        code,
                    });
                }
                super::codex_auth::Notice::Browser(url, input) => {
                    let _ = sender.send(RemoteEvent::Notice(format!(
                        "Continue in your browser: {url}"
                    )));
                    let _ = sender.send(RemoteEvent::CodexCode(input));
                }
            })
            .await?;
            let _ = sender.send(RemoteEvent::RefreshModelKeys);
            Ok(vec!["Signed in to OpenAI Codex".into()])
        },
    );
    task.meta_login_control = Some(control);
    view.remote_task = Some(task);
}

fn start_google_ai_ultra_login(view: &mut View, args: &Cli) -> Result<()> {
    use super::google_ai_ultra_auth;

    args.model_profiles.check_google_ai_ultra_configuration()?;
    let control = super::meta_auth::LoginControl::default();
    let task_control = control.clone();
    let mut task = RemoteTask::start(
        "Signing in to Google AI Ultra",
        "Google AI Ultra sign-in cancelled",
        move |sender| async move {
            google_ai_ultra_auth::login(task_control, true, |url| {
                let _ = sender.send(RemoteEvent::Notice(format!(
                    "Continue with Google in your browser: {url}"
                )));
                let (send, receive) = tokio::sync::oneshot::channel();
                let _ = sender.send(RemoteEvent::GoogleAiUltraRedirect {
                    authorization_url: url.clone(),
                    input: send,
                });
                Some(receive)
            })
            .await?;
            let _ = sender.send(RemoteEvent::RefreshModelKeys);
            Ok(vec!["Google AI Ultra plan connected".into()])
        },
    );
    task.meta_login_control = Some(control);
    view.remote_task = Some(task);
    Ok(())
}

fn edit_copilot_enterprise(view: &mut View) {
    let dialog = crate::ui::dialog::Dialog::new(
        uuid::Uuid::new_v4(),
        pi_rs::UiRequest::Input {
            title: "GitHub Enterprise URL/domain (blank for github.com)".into(),
            placeholder: Some("company.ghe.com".into()),
            initial_value: None,
            timeout: None,
        },
    );
    view.local_editor = Some((LocalEditor::CopilotEnterpriseDomain, dialog));
}

fn start_copilot_login(
    view: &mut View,
    settings: &crate::config::Settings,
    enterprise: Option<&str>,
) -> Result<()> {
    let settings = settings.clone();
    let enterprise = super::copilot_auth::enterprise_domain(enterprise)?;
    let control = super::meta_auth::LoginControl::default();
    let task_control = control.clone();
    let mut task = RemoteTask::start(
        "Signing in to GitHub Copilot",
        "GitHub Copilot login cancelled",
        move |sender| async move {
            super::copilot_auth::login(
                &settings,
                enterprise.as_deref(),
                task_control,
                |url, code| {
                    let _ = sender.send(RemoteEvent::DeviceCode {
                        url: url.to_string(),
                        code: code.to_owned(),
                    });
                },
            )
            .await?;
            let _ = sender.send(RemoteEvent::RefreshModelKeys);
            Ok(vec!["Signed in to GitHub Copilot".into()])
        },
    );
    task.meta_login_control = Some(control);
    view.remote_task = Some(task);
    Ok(())
}

fn start_xai_login(view: &mut View, settings: &crate::config::Settings) {
    let settings = settings.clone();
    let control = super::meta_auth::LoginControl::default();
    let task_control = control.clone();
    let mut task = RemoteTask::start(
        "Signing in to xAI",
        "xAI login cancelled",
        move |sender| async move {
            super::xai_auth::login(&settings, task_control, |url, code| {
                let _ = sender.send(RemoteEvent::DeviceCode {
                    url: url.to_string(),
                    code: code.to_owned(),
                });
            })
            .await?;
            let _ = sender.send(RemoteEvent::RefreshModelKeys);
            Ok(vec!["Signed in to xAI".into()])
        },
    );
    task.meta_login_control = Some(control);
    view.remote_task = Some(task);
}

fn start_meta_login(view: &mut View, settings: &crate::config::Settings) {
    let settings = settings.clone();
    let control = super::meta_auth::LoginControl::default();
    let task_control = control.clone();
    let mut task = RemoteTask::start(
        "Signing in to Meta",
        "Meta login cancelled",
        move |sender| async move {
            super::meta_auth::login(&settings, task_control, |url, code| {
                let _ = sender.send(RemoteEvent::Notice(format!("Enter code {code} at {url}")));
            })
            .await?;
            let _ = sender.send(RemoteEvent::RefreshModelKeys);
            Ok(vec!["Signed in to Meta".into()])
        },
    );
    task.meta_login_control = Some(control);
    view.remote_task = Some(task);
}

fn start_kimi_login(view: &mut View, settings: &crate::config::Settings) {
    let settings = settings.clone();
    view.remote_task = Some(RemoteTask::start(
        "Signing in to Kimi Code",
        "Kimi Code login cancelled",
        move |sender| async move {
            super::kimi_auth::login(&settings, |url, code| {
                let _ = sender.send(RemoteEvent::Notice(format!("Enter code {code} at {url}")));
            })
            .await?;
            let _ = sender.send(RemoteEvent::RefreshModelKeys);
            Ok(vec!["Signed in to Kimi Code".into()])
        },
    ));
}

fn start_openrouter_login(view: &mut View, settings: &crate::config::Settings) {
    let settings = settings.clone();
    view.remote_task = Some(RemoteTask::start(
        "Signing in to OpenRouter",
        "OpenRouter login cancelled",
        move |sender| async move {
            super::openrouter_auth::login(&settings, |url, manual| {
                let _ = sender.send(RemoteEvent::Notice(format!(
                    "Continue in your browser: {url}"
                )));
                let _ = sender.send(RemoteEvent::OpenRouterCode(manual));
            })
            .await?;
            let _ = sender.send(RemoteEvent::RefreshModelKeys);
            Ok(vec!["Signed in to OpenRouter".into()])
        },
    ));
}

fn start_chatgpt_login(
    view: &mut View,
    settings: &crate::config::Settings,
    new_account: bool,
    account: Option<String>,
) {
    let settings = settings.clone();
    view.remote_task = Some(RemoteTask::start(
        "Signing in with ChatGPT",
        "ChatGPT sign-in cancelled",
        move |sender| async move {
            super::chatgpt_auth::login(&settings, new_account, account.as_deref(), |url| {
                let _ = sender.send(RemoteEvent::Notice(format!(
                    "Continue with ChatGPT in your browser: {url}"
                )));
            })
            .await?;
            let _ = sender.send(RemoteEvent::RefreshModelKeys);
            Ok(vec!["Signed in with ChatGPT".into()])
        },
    ));
}

fn chatgpt_logout_task<F, Fut>(control: super::chatgpt_auth::LogoutControl, logout: F) -> RemoteTask
where
    F: FnOnce(super::chatgpt_auth::LogoutControl) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<bool>> + 'static,
{
    let task_control = control.clone();
    let mut task = RemoteTask::start(
        "Signing out of ChatGPT",
        "ChatGPT sign-out cancelled",
        move |sender| async move {
            let result = logout(task_control).await;
            let _ = sender.send(RemoteEvent::ForgetModelKey("openai-chatgpt"));
            let _ = sender.send(RemoteEvent::RefreshModelKeys);
            result.map(|removed| {
                vec![
                    if removed {
                        "Signed out of ChatGPT"
                    } else {
                        "No saved ChatGPT session"
                    }
                    .into(),
                ]
            })
        },
    );
    task.logout_control = Some(control);
    task
}

fn start_chatgpt_logout(view: &mut View, settings: &crate::config::Settings) {
    let settings = settings.clone();
    view.remote_task = Some(chatgpt_logout_task(
        super::chatgpt_auth::LogoutControl::default(),
        move |control| async move { super::chatgpt_auth::logout_controlled(&settings, control).await },
    ));
}

fn interrupt_remote_task(view: &mut View) {
    let Some(task) = &view.remote_task else {
        return;
    };
    if task.cancel_before_commit() {
        let message = task.cancelled;
        view.remote_task = None;
        clear_auth_editor(view);
        view.append(message);
    } else if task.status == "Signing in to Radius" {
        if let Some((LocalEditor::RadiusRedirect(sender), dialog)) = &mut view.local_editor {
            *sender = None;
            dialog.wait_for_browser_sign_in();
        } else {
            view.append("Radius sign-in is completing and will report its result");
        }
    } else if task.meta_login_control.is_some() {
        view.append(if task.status == "Signing in to xAI" {
            "xAI sign-in is completing; waiting for the result"
        } else if task.status == "Signing in to OpenAI Codex" {
            "OpenAI Codex sign-in is completing; waiting for the result"
        } else if task.status == "Signing in to GitHub Copilot" {
            "GitHub Copilot sign-in is completing; waiting for the result"
        } else if task.status == "Signing in to Anthropic" {
            "Anthropic sign-in is completing; waiting for the result"
        } else if task.status == "Signing in to Google AI Ultra" {
            "Google AI Ultra sign-in is completing; waiting for the result"
        } else {
            "Meta sign-in is completing; waiting for the result"
        });
    } else {
        view.append("ChatGPT sign-out is completing; waiting for the result");
    }
}

fn finish_remote_task(view: &mut View, result: Result<Vec<String>>) {
    view.remote_task = None;
    clear_auth_editor(view);
    match result {
        Ok(lines) => {
            for line in lines {
                view.append(&line);
            }
        }
        Err(error) => view.append(&error.to_string()),
    }
}

fn clear_auth_editor(view: &mut View) {
    if matches!(
        view.local_editor,
        Some((
            LocalEditor::OpenRouterCode(_)
                | LocalEditor::AnthropicCode(_)
                | LocalEditor::CodexCode(_)
                | LocalEditor::RadiusRedirect(_)
                | LocalEditor::GoogleAiUltraRedirect(_),
            _
        ))
    ) {
        view.local_editor = None;
    }
}

fn show_radius_redirect(
    view: &mut View,
    authorization_url: reqwest::Url,
    input: radius_auth::ManualRedirect,
) {
    view.local_editor = Some((
        LocalEditor::RadiusRedirect(Some(input)),
        crate::ui::dialog::Dialog::browser_sign_in(
            "Sign in to Radius".into(),
            radius_auth::MANUAL_REDIRECT_PROMPT,
            authorization_url,
        ),
    ));
}

fn handle_radius_redirect_key(
    view: &mut View,
    key: KeyEvent,
    keys: &Keys,
    start_copy: impl FnOnce(String) -> tokio::sync::oneshot::Receiver<bool>,
) -> bool {
    let Some((LocalEditor::RadiusRedirect(sender), dialog)) = &mut view.local_editor else {
        return false;
    };
    if keys.action(key, true) == Some("app.interrupt") || keys.matches("tui.select.cancel", key) {
        interrupt_remote_task(view);
    } else if keys.matches("app.message.copy", key) {
        dialog.start_authorization_url_copy(start_copy);
    } else if let Some(pi_rs::UiResponse::Text(text)) = dialog.input(key, keys)
        && let Some(sender) = sender.take()
    {
        dialog.wait_for_browser_sign_in();
        let _ = sender.send(Ok(text));
    }
    true
}

fn radius_login_task<F, Fut>(login: F) -> RemoteTask
where
    F: FnOnce(super::meta_auth::LoginControl, std::sync::mpsc::Sender<RemoteEvent>) -> Fut
        + Send
        + 'static,
    Fut: std::future::Future<Output = Result<()>>,
{
    let control = super::meta_auth::LoginControl::default();
    let task_control = control.clone();
    let mut task = RemoteTask::start(
        "Signing in to Radius",
        "Radius login cancelled",
        move |sender| async move {
            login(task_control, sender).await?;
            Ok(vec!["Signed in to Radius".into()])
        },
    );
    task.meta_login_control = Some(control);
    task
}

fn start_radius_login(
    view: &mut View,
    settings: &crate::config::Settings,
    method: radius_auth::Method,
) -> Result<()> {
    let gateway = radius_auth::Gateway::configured_with_settings(settings)?;
    view.remote_task = Some(radius_login_task(move |control, sender| async move {
        gateway
            .login(method, control, |notice| {
                let event = match notice {
                    radius_auth::Notice::Browser(url, input) => {
                        RemoteEvent::RadiusRedirect(url, input)
                    }
                    notice @ radius_auth::Notice::Device { .. } => {
                        RemoteEvent::Notice(notice.to_string())
                    }
                };
                let _ = sender.send(event);
            })
            .await
    }));
    Ok(())
}

fn start_radius_logout(view: &mut View, settings: &crate::config::Settings) -> Result<()> {
    let gateway = radius_auth::Gateway::configured_with_settings(settings)?;
    view.remote_task = Some(RemoteTask::start(
        "Signing out of Radius",
        "Radius logout cancelled",
        move |_| async move {
            let message = if gateway.logout().await? {
                "Signed out of Radius"
            } else {
                "No saved Radius credentials"
            };
            Ok(vec![message.into()])
        },
    ));
    Ok(())
}

fn start_model_picker(args: &Cli, view: &mut View, intent: ModelListIntent) {
    if matches!(intent, ModelListIntent::Select { .. }) {
        view.supersede_model_selection();
    }
    if view.model_list.is_some() {
        return;
    }
    let args = args.clone();
    let thinking = matches!(intent, ModelListIntent::ThinkingSettings);
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let result = (|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            let (catalogs, provider_count) =
                match runtime.block_on(super::model_selection::catalogs_with_llama_cache(
                    &args,
                    false,
                    super::operation_models::LlamaCachePolicy::ReadOnly,
                )) {
                    Ok(catalogs) => {
                        let provider_count =
                            super::model_selection::available_provider_count(&catalogs);
                        (catalogs, Some(provider_count))
                    }
                    Err(_) if thinking => (Vec::new(), None),
                    Err(error) => return Err(error),
                };
            let llama_chat = catalogs
                .iter()
                .find_map(|catalog| catalog.llama_chat.clone());
            let mut models: Vec<_> = catalogs
                .into_iter()
                .flat_map(|catalog| {
                    catalog
                        .models
                        .into_iter()
                        .map(move |model| format!("{}/{model}", catalog.provider.id()))
                })
                .collect();
            if thinking {
                let current = format!("{}/{}", args.provider.id(), args.model);
                models.retain(|model| model != &current);
                models.insert(0, current);
            }
            Ok(DiscoveredModelNames {
                models,
                provider_count,
                llama_chat,
            })
        })();
        let _ = sender.send(result);
    });
    view.model_list = Some(ModelDiscovery { receiver, intent });
    view.append("Loading available models…");
}

fn update_model_scope(
    args: &mut Cli,
    view: &mut View,
    catalog: &[String],
    enabled: &[String],
    save: bool,
) -> Result<()> {
    use super::model_selection::{ScopedChoice, qualified_model};
    let unrestricted = enabled.is_empty()
        || (enabled == catalog
            && args
                .model_scope
                .iter()
                .all(|choice| choice.thinking.is_none()));
    let scope: Vec<_> = if unrestricted {
        Vec::new()
    } else {
        let previous: std::collections::HashMap<_, _> = args
            .model_scope
            .iter()
            .map(|choice| (choice.qualified(), choice))
            .collect();
        enabled
            .iter()
            .filter_map(|key| {
                let (provider, model) = qualified_model(key, &args.model_profiles)?;
                Some(previous.get(key).map_or_else(
                    || ScopedChoice {
                        provider,
                        model: model.into(),
                        thinking: None,
                    },
                    |choice| (*choice).clone(),
                ))
            })
            .collect()
    };
    if save {
        let patterns: Vec<_> = scope.iter().map(ScopedChoice::pattern).collect();
        args.settings.set_user("enabledModels", json!(patterns))?;
    }
    args.model_scope = scope;
    view.available_models = catalog.to_vec();
    Ok(())
}

fn reopen_tree(args: &mut Cli, view: &mut View, id: u64) -> Result<()> {
    slash("/tree", args, view, None)?;
    if let Some(picker) = &mut view.picker {
        picker.focus_record(id);
    }
    Ok(())
}

fn confirm_tree(view: &mut View, id: u64) {
    view.tree_confirmation = Some(id);
    view.picker = Some(Picker::new(
        "Summarize branch?",
        [
            ("No summary", Selection::CheckoutWithoutSummary(id)),
            ("Summarize", Selection::CheckoutWithSummary(id)),
            (
                "Summarize with custom prompt",
                Selection::EditBranchSummary(id),
            ),
        ]
        .into_iter()
        .map(|(label, selection)| Item {
            label: label.into(),
            selection,
        })
        .collect(),
    ));
}

fn restore_tree_position(args: &mut Cli, view: &mut View, id: u64) -> Result<()> {
    let input =
        args.open_session()?
            .records()
            .get(id.saturating_sub(1) as usize)
            .and_then(|record| match &record.event {
                pi_rs::Event::User { content, .. }
                | pi_rs::Event::UserWithImages { content, .. } => Some(content.clone()),
                _ => None,
            });
    restore_workspace(args)?;
    let images = std::mem::take(&mut view.draft_images);
    let restored = view.restore(args);
    view.draft_images = images;
    restored?;
    for warning in args.settings.diagnostics() {
        view.append(warning);
    }
    if view.editor.text.trim().is_empty()
        && view.draft_images.is_empty()
        && let Some(input) = input
    {
        view.editor.replace(input);
    }
    view.append("Navigated to selected point");
    Ok(())
}

fn tree_compaction_in_progress() -> Error {
    Error::Config("Wait for the current compaction or tree navigation to finish before navigating the session tree".into())
}

fn start_tree_navigation(
    args: &Cli,
    view: &mut View,
    worker: &mut Option<Worker>,
    id: u64,
    summarize: bool,
    instructions: Option<String>,
) -> Result<()> {
    if view.tree_handoff.is_some() || view.tree_navigation.is_some() {
        return Err(tree_compaction_in_progress());
    }
    if let Some(active) = worker.as_mut() {
        if active.bashing {
            return Err(Error::Config("Wait for the shell command to finish".into()));
        }
        if active.busy {
            if active.compacting || view.summarizing {
                return Err(tree_compaction_in_progress());
            }
            let clear_id = uuid::Uuid::new_v4();
            active.send(json!({"type":"clear_queue", "id": clear_id}))?;
            view.tree_handoff = Some(TreeNavigationHandoff {
                id,
                summarize,
                instructions,
                clear_id: Some(clear_id),
            });
            return Ok(());
        }
    }
    let configured_reserve = &args.settings.value()["branchSummary"]["reserveTokens"];
    let reserve_tokens = configured_reserve
        .as_u64()
        .or_else(|| configured_reserve.as_f64().map(|tokens| tokens as u64))
        .unwrap_or(16_384);
    start_request(
        args,
        json!({
            "type":"branch_summary", "selected":id, "instructions":instructions, "reserve_tokens":reserve_tokens, "summarize":summarize
        }),
        worker,
    )?;
    view.branch_error = None;
    view.tree_navigation = Some((id, summarize));
    Ok(())
}

impl ThemeSettings {
    fn new(parent: Picker, args: &Cli, theme: &Theme) -> Self {
        let selected = args.theme_setting().unwrap_or("system");
        let pair = crate::ui::theme::parse_auto_theme_setting(selected);
        let (light, dark) = pair.unwrap_or((selected, selected));
        Self {
            parent,
            original: theme.clone(),
            single: theme.name.clone(),
            light: light.into(),
            dark: dark.into(),
            stage: if pair.is_some() {
                ThemeSettingsStage::Automatic
            } else {
                ThemeSettingsStage::Single
            },
        }
    }

    fn picker(&self, args: &Cli) -> Picker {
        if self.stage == ThemeSettingsStage::Automatic {
            return Picker::new(
                "Automatic theme",
                vec![
                    Item {
                        label: format!("Light theme · {}", self.light),
                        selection: Selection::ThemeSettings(ThemeSettingsAction::Light),
                    },
                    Item {
                        label: format!("Dark theme · {}", self.dark),
                        selection: Selection::ThemeSettings(ThemeSettingsAction::Dark),
                    },
                    Item {
                        label: "Use automatic theme".into(),
                        selection: Selection::ThemeSettings(ThemeSettingsAction::Apply),
                    },
                    Item {
                        label: "Choose a single theme".into(),
                        selection: Selection::ThemeSettings(ThemeSettingsAction::Single),
                    },
                ],
            );
        }
        let mut items = Vec::new();
        if self.stage == ThemeSettingsStage::Single {
            items.push(Item {
                label: "Automatic · follow terminal appearance".into(),
                selection: Selection::ThemeSettings(ThemeSettingsAction::Automatic),
            });
        }
        items.extend(
            Theme::discover(&args.theme_paths, &args.workspace, args.trusted, false)
                .into_iter()
                .map(|name| Item {
                    label: name.clone(),
                    selection: Selection::ThemeSettings(ThemeSettingsAction::Pick(name)),
                }),
        );
        let (title, current) = match self.stage {
            ThemeSettingsStage::Single => ("Theme", &self.single),
            ThemeSettingsStage::Light => ("Light theme", &self.light),
            ThemeSettingsStage::Dark => ("Dark theme", &self.dark),
            ThemeSettingsStage::Automatic => unreachable!(),
        };
        let mut picker = Picker::new(title, items);
        picker.focus_theme(current);
        picker
    }

    fn preview(&self, picker: &Picker, args: &Cli) -> Result<Theme> {
        let candidate = match (self.stage, picker.selected()) {
            (
                ThemeSettingsStage::Single,
                Some(Selection::ThemeSettings(ThemeSettingsAction::Pick(name))),
            ) => name,
            (
                ThemeSettingsStage::Single,
                Some(Selection::ThemeSettings(ThemeSettingsAction::Automatic)),
            ) => format!("{}/{}", self.light, self.dark),
            (
                ThemeSettingsStage::Light,
                Some(Selection::ThemeSettings(ThemeSettingsAction::Pick(name))),
            ) => format!("{name}/{}", self.dark),
            (
                ThemeSettingsStage::Dark,
                Some(Selection::ThemeSettings(ThemeSettingsAction::Pick(name))),
            ) => format!("{}/{name}", self.light),
            (ThemeSettingsStage::Single, _) => self.single.clone(),
            _ => format!("{}/{}", self.light, self.dark),
        };
        load_resolved_theme(&candidate, &args.theme_paths, &args.workspace, args.trusted)
    }
}

fn thinking_model_items(
    models: &[String],
    overrides: &serde_json::Map<String, Value>,
) -> Vec<Item> {
    models
        .iter()
        .map(|model| {
            let override_level = overrides.get(model).and_then(Value::as_str);
            Item {
                label: override_level
                    .map_or_else(|| model.clone(), |level| format!("{model} · {level}")),
                selection: Selection::ThinkingModel(model.clone()),
            }
        })
        .collect()
}

fn thinking_level_picker(state: &ThinkingSettings) -> Picker {
    let model = state.selected.as_deref().expect("selected model");
    let selected = state.overrides.get(model).and_then(Value::as_str);
    let mut items: Vec<_> = state
        .available_levels
        .iter()
        .map(|level| Item {
            label: format!(
                "{} {level}",
                if selected == Some(level.as_str()) {
                    "✓"
                } else {
                    " "
                }
            ),
            selection: Selection::ThinkingOverride(Some(level.clone())),
        })
        .collect();
    if selected.is_some() {
        items.push(Item {
            label: "Clear override · use default".into(),
            selection: Selection::ThinkingOverride(None),
        });
    }
    let mut picker = Picker::new(&format!("Thinking level · {model}"), items);
    picker.focus_thinking_level(selected);
    picker
}

fn start_thinking_levels(
    args: &Cli,
    model: &str,
) -> Result<std::sync::mpsc::Receiver<(Vec<String>, Option<bool>)>> {
    let (provider, id) = super::model_selection::qualified_model(model, &args.model_profiles)
        .ok_or_else(|| Error::Config("Unknown model provider".into()))?;
    let mut selected = args.clone();
    selected.provider = provider;
    selected.model = id.into();
    selected.thinking_profile = None;
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let levels = super::thinking::available(&mut selected)
            .into_iter()
            .filter(|level| super::thinking::LEVELS.contains(&level.as_str()))
            .collect();
        let reasoning = super::thinking::adopted_reasoning(&selected);
        let _ = sender.send((levels, reasoning));
    });
    Ok(receiver)
}

fn toggle_settings_items(args: &Cli, title: &str) -> Vec<Item> {
    if title == "Warnings" {
        let enabled = args.settings.warn_anthropic_extra_usage();
        return vec![Item {
            label: format!("Anthropic extra usage · {enabled}"),
            selection: Selection::Setting("warnings.anthropicExtraUsage".into(), json!(!enabled)),
        }];
    }
    let notices = args.settings.notices();
    [
        (NoticeKind::CacheMisses, "Cache misses"),
        (NoticeKind::CacheWarming, "Cache warming"),
        (NoticeKind::CompactionCosts, "Compaction costs"),
        (NoticeKind::ReasoningDrops, "Reasoning drops"),
    ]
    .into_iter()
    .map(|(kind, label)| {
        let enabled = notices.shows(kind);
        Item {
            label: format!("{label} · {enabled}"),
            selection: Selection::Setting(format!("notices.{}", kind.key()), json!(!enabled)),
        }
    })
    .collect()
}

fn settings_wheel_lines(value: &Value) -> Option<u64> {
    value
        .as_f64()
        .map(|value| value.clamp(1.0, 100.0).floor() as u64)
}

fn project_sets_show_link_urls(args: &Cli) -> bool {
    args.trusted
        && args
            .settings
            .stored_layer(&args.workspace.join(".pi"))
            .and_then(|layer| layer["markdown"]["showLinkUrls"].as_bool())
            .is_some()
}

fn settings_items(args: &Cli, view: &View, worker: Option<&Worker>) -> Vec<Item> {
    let cache_mode = args.settings.cache_warming_mode();
    let next_cache_mode = match cache_mode {
        "streaming" => "idle",
        "idle" => "off",
        _ => "streaming",
    };
    let queue_setting = |key: &str, label: &str, kind: pi_rs::InputKind| {
        let current = worker
            .and_then(|worker| worker.queue_mode(args, kind))
            .or_else(|| super::process::session_queue_mode(args, kind).ok())
            .unwrap_or_default();
        let mode = if current == pi_rs::QueueMode::All {
            "all"
        } else {
            "one-at-a-time"
        };
        Item {
            label: format!("{label} · {mode}"),
            selection: Selection::Setting(
                key.into(),
                json!(if mode == "all" {
                    "one-at-a-time"
                } else {
                    "all"
                }),
            ),
        }
    };
    let resize_images = args.settings.resize_model_images();
    let block_images = args.settings.block_model_images();
    let autocomplete_items = args.settings.autocomplete_max_visible();
    let skill_commands = args.settings.enable_skill_commands();
    let quiet = &args.settings.value()["quietStartup"];
    let quiet_label = if quiet == true {
        "true"
    } else if quiet == "header" {
        "header"
    } else {
        "false"
    };
    let share = args
        .settings
        .string("sessionShareDestination")
        .unwrap_or("auto");
    let trust = args.settings.string("defaultProjectTrust").unwrap_or("ask");
    let wheel_lines = view.settings_wheel_selection.unwrap_or_else(|| {
        settings_wheel_lines(&args.settings.value()["fullscreenWheelScrollLines"])
    });
    let escape = args.settings.string("doubleEscapeAction").unwrap_or("tree");
    let next_escape = match escape {
        "tree" => "fork",
        "fork" => "none",
        _ => "tree",
    };
    let tree_filter =
        TreeFilter::parse(args.settings.string("treeFilterMode").unwrap_or("default"));
    let padding = args.settings.editor_padding();
    let exit_output = args
        .settings
        .string("fullscreenExitOutput")
        .unwrap_or("transcript");
    let scrollbar = args
        .settings
        .string("fullscreenScrollbar")
        .unwrap_or("auto");
    let copy_on_select = args
        .settings
        .boolean("fullscreenCopyOnSelect")
        .unwrap_or(true);
    let thinking_summary = match args.settings.value()["modelThinkingLevels"]
        .as_object()
        .map_or(0, |levels| levels.len())
    {
        0 => "none".into(),
        count => format!("{count} configured"),
    };
    let mut items = vec![Item {
        label: format!("Auto-compact · {}", args.settings.auto_compaction_enabled()),
        selection: Selection::Setting(
            "autoCompactionEnabled".into(),
            json!(!args.settings.auto_compaction_enabled()),
        ),
    }];
    if view.graphics.enabled() {
        let show_images = args.settings.show_terminal_images();
        let image_width = args.settings.terminal_image_width();
        let next_width = match image_width {
            60 => 80,
            80 => 120,
            _ => 60,
        };
        items.extend([
            Item {
                label: format!("Show images · {show_images}"),
                selection: Selection::Setting("terminal.showImages".into(), json!(!show_images)),
            },
            Item {
                label: format!("Image width · {image_width}"),
                selection: Selection::Setting("terminal.imageWidthCells".into(), json!(next_width)),
            },
        ]);
    }
    items.extend([
        Item {
            label: format!("Auto-resize images · {resize_images}"),
            selection: Selection::Setting("images.autoResize".into(), json!(!resize_images)),
        },
        Item {
            label: format!("Block images · {block_images}"),
            selection: Selection::Setting("images.blockImages".into(), json!(!block_images)),
        },
        Item {
            label: format!("Skill commands · {skill_commands}"),
            selection: Selection::Setting("enableSkillCommands".into(), json!(!skill_commands)),
        },
        Item {
            label: format!(
                "Show hardware cursor · {}",
                if args.settings.show_hardware_cursor() {
                    "true"
                } else {
                    "false"
                }
            ),
            selection: Selection::Setting(
                "showHardwareCursor".into(),
                json!(!args.settings.show_hardware_cursor()),
            ),
        },
        Item {
            label: format!("Editor padding · {padding}"),
            selection: Selection::Setting("editorPaddingX".into(), json!((padding + 1) % 4)),
        },
        Item {
            label: format!("Output padding · {}", args.settings.output_padding()),
            selection: Selection::Setting(
                "outputPad".into(),
                json!(1 - args.settings.output_padding()),
            ),
        },
        Item {
            label: format!("Autocomplete max items · {autocomplete_items}"),
            selection: Selection::Setting(
                "autocompleteMaxVisible".into(),
                json!(
                    [3, 5, 7, 10, 15, 20]
                        .into_iter()
                        .skip_while(|count| *count != autocomplete_items)
                        .nth(1)
                        .unwrap_or(3)
                ),
            ),
        },
        Item {
            label: format!(
                "Clear on shrink · {}",
                if args.settings.clear_terminal_on_shrink() {
                    "true"
                } else {
                    "false"
                }
            ),
            selection: Selection::Setting(
                "terminal.clearOnShrink".into(),
                json!(!args.settings.clear_terminal_on_shrink()),
            ),
        },
        Item {
            label: format!("Terminal progress · {}", args.settings.terminal_progress()),
            selection: Selection::Setting(
                "terminal.showTerminalProgress".into(),
                json!(!args.settings.terminal_progress()),
            ),
        },
        queue_setting("steeringMode", "Steering mode", pi_rs::InputKind::Steer),
        queue_setting("followUpMode", "Follow-up mode", pi_rs::InputKind::FollowUp),
        {
            let transport = args.settings.string("transport").unwrap_or("auto");
            let next = match transport {
                "sse" => "websocket",
                "websocket" => "websocket-cached",
                "websocket-cached" => "auto",
                _ => "sse",
            };
            Item {
                label: format!("Transport · {transport}"),
                selection: Selection::Setting("transport".into(), json!(next)),
            }
        },
        Item {
            label: format!("Session share destination · {share}"),
            selection: Selection::Setting(
                "sessionShareDestination".into(),
                json!(match share {
                    "auto" => "gist",
                    "gist" => "radius",
                    _ => "auto",
                }),
            ),
        },
        Item {
            label: format!(
                "HTTP idle timeout · {}",
                match args.settings.http_idle_timeout_ms() {
                    0 => "disabled".to_owned(),
                    30_000 => "30 sec".to_owned(),
                    60_000 => "1 min".to_owned(),
                    120_000 => "2 min".to_owned(),
                    300_000 => "5 min".to_owned(),
                    ms => format!("{} sec", ms as f64 / 1000.0),
                }
            ),
            selection: Selection::Setting(
                "httpIdleTimeoutMs".into(),
                json!(match args.settings.http_idle_timeout_ms() {
                    30_000 => 60_000,
                    60_000 => 120_000,
                    120_000 => 300_000,
                    300_000 => 0,
                    _ => 30_000,
                }),
            ),
        },
        Item {
            label: format!("Cache warming · {cache_mode}"),
            selection: Selection::Setting("cacheWarming".into(), json!(next_cache_mode)),
        },
        Item {
            label: format!("Hide thinking · {}", view.hide_thinking),
            selection: Selection::Setting("hideThinkingBlock".into(), json!(!view.hide_thinking)),
        },
        Item {
            label: format!("Mermaid diagrams · {}", args.settings.mermaid_mode()),
            selection: Selection::Setting(
                "markdown.mermaid".into(),
                json!(match args.settings.mermaid_mode() {
                    "off" => "final",
                    "final" => "streaming",
                    _ => "off",
                }),
            ),
        },
        Item {
            label: format!(
                "Show link URLs · {}{}",
                args.settings.show_link_urls(),
                if project_sets_show_link_urls(args) {
                    " (project)"
                } else {
                    ""
                },
            ),
            selection: Selection::Setting(
                "markdown.showLinkUrls".into(),
                json!(!args.settings.show_link_urls()),
            ),
        },
        Item {
            label: format!(
                "Collapse changelog · {}",
                args.settings.boolean("collapseChangelog").unwrap_or(false)
            ),
            selection: Selection::Setting(
                "collapseChangelog".into(),
                json!(!args.settings.boolean("collapseChangelog").unwrap_or(false)),
            ),
        },
        Item {
            label: format!("Quiet startup · {quiet_label}"),
            selection: Selection::Setting(
                "quietStartup".into(),
                match quiet_label {
                    "true" => json!("header"),
                    "header" => json!(false),
                    _ => json!(true),
                },
            ),
        },
        Item {
            label: format!(
                "Default project trust · {}",
                match trust {
                    "always" => "Always trust",
                    "never" => "Never trust",
                    _ => "Ask",
                }
            ),
            selection: Selection::Setting(
                "defaultProjectTrust".into(),
                json!(match trust {
                    "ask" => "always",
                    "always" => "never",
                    _ => "ask",
                }),
            ),
        },
        Item {
            label: format!("Double-escape action · {escape}"),
            selection: Selection::Setting("doubleEscapeAction".into(), json!(next_escape)),
        },
        Item {
            label: format!("Tree filter mode · {}", tree_filter.name()),
            selection: Selection::Setting(
                "treeFilterMode".into(),
                json!(tree_filter.next().name()),
            ),
        },
        Item {
            label: "Warnings · configure".into(),
            selection: Selection::EditSetting("warnings".into()),
        },
        Item {
            label: "Notices · configure".into(),
            selection: Selection::EditSetting("notices".into()),
        },
        Item {
            label: format!("Default thinking level per model · {thinking_summary}"),
            selection: Selection::EditSetting("modelThinkingLevels".into()),
        },
        Item {
            label: format!(
                "TUI mode · {}",
                if args.tui_mode == Some(TuiMode::Regular) {
                    "regular"
                } else {
                    "fullscreen"
                }
            ),
            selection: Selection::Setting(
                "tuiMode".into(),
                json!(if args.tui_mode == Some(TuiMode::Regular) {
                    "fullscreen"
                } else {
                    "regular"
                }),
            ),
        },
        Item {
            label: format!("Fullscreen exit output · {exit_output}"),
            selection: Selection::Setting(
                "fullscreenExitOutput".into(),
                json!(if exit_output == "transcript" {
                    "resume-hint"
                } else {
                    "transcript"
                }),
            ),
        },
        Item {
            label: format!("Fullscreen scrollbar · {scrollbar}"),
            selection: Selection::Setting(
                "fullscreenScrollbar".into(),
                json!(match scrollbar {
                    "auto" => "always",
                    "always" => "hidden",
                    _ => "auto",
                }),
            ),
        },
        Item {
            label: format!("Fullscreen copy on select · {copy_on_select}"),
            selection: Selection::Setting("fullscreenCopyOnSelect".into(), json!(!copy_on_select)),
        },
        Item {
            label: format!(
                "Fullscreen wheel scrolling · {}",
                wheel_lines.map_or_else(|| "auto".into(), |n| n.to_string())
            ),
            selection: Selection::Setting(
                "fullscreenWheelScrollLines".into(),
                match wheel_lines {
                    None => json!(1),
                    Some(current) => [1, 2, 3, 5, 10]
                        .into_iter()
                        .chain(view.settings_initial_wheel_lines)
                        .filter(|value| *value > current)
                        .min()
                        .map_or_else(|| json!("auto"), |value| json!(value)),
                },
            ),
        },
        Item {
            label: format!("Theme · {}", args.theme_setting().unwrap_or("system")),
            selection: Selection::EditSetting("theme".into()),
        },
        Item {
            label: format!(
                "Tool output · {} (toggle)",
                if view.expand_tools {
                    "expanded"
                } else {
                    "collapsed"
                }
            ),
            selection: Selection::Setting("expandTools".into(), json!(!view.expand_tools)),
        },
        Item {
            label: format!("Save default model · {}/{}", args.provider.id(), args.model),
            selection: Selection::SaveDefaultModel,
        },
        Item {
            label: format!(
                "Save default thinking · {}",
                args.thinking.as_deref().unwrap_or("model default")
            ),
            selection: Selection::Setting("defaultThinkingLevel".into(), json!(args.thinking)),
        },
        Item {
            label: format!(
                "Auto-retry · {} (toggle)",
                if args.settings.retry_settings().enabled {
                    "on"
                } else {
                    "off"
                }
            ),
            selection: Selection::Setting(
                "autoRetryEnabled".into(),
                json!(!args.settings.retry_settings().enabled),
            ),
        },
    ]);
    for name in [
        "defaultModel",
        "defaultThinkingLevel",
        "httpProxy",
        "sessionDir",
        "externalEditor",
        "shellPath",
        "shellCommandPrefix",
        "defaultTools",
        "extensions",
        "skills",
        "prompts",
        "themes",
        "packages",
        "codemode",
        "compaction",
        "branchSummary",
        "retry",
    ] {
        items.push(Item {
            label: format!(
                "Edit {name} · {}",
                if name == "httpProxy"
                    && args
                        .settings
                        .string(name)
                        .is_some_and(|value| !value.is_empty())
                {
                    "configured".into()
                } else {
                    args.settings
                        .value()
                        .get(name)
                        .map(Value::to_string)
                        .unwrap_or_else(|| "default".into())
                }
            ),
            selection: Selection::EditSetting(name.into()),
        });
    }
    items
}

fn open_picker_session(args: &Cli, path: &Path) -> Result<Session> {
    if args.bound_resume_paths(path).is_some() {
        super::program_resume::open_bound_session_at(args, path)
    } else {
        Session::open_existing(path)
    }
}

fn select(
    selection: Selection,
    args: &mut Cli,
    view: &mut View,
    theme: &mut Theme,
    worker: &mut Option<Worker>,
) -> Result<()> {
    match selection {
        Selection::ExportBugReport {
            description,
            include_transcript,
        } => {
            let id = uuid::Uuid::new_v4();
            let result = (|| {
                let directory = std::env::current_dir()?;
                let session = Session::snapshot(&args.session)?;
                super::bug_report::write(&directory, &session, id, &description, include_transcript)
            })();
            match result {
                Ok(path) => view.append(&format!(
                    "Bug report exported to: {}\nReport ID: {id}",
                    path.display()
                )),
                Err(error) => view.append(&format!("Failed to export bug report: {error}")),
            }
        }
        Selection::CancelBugReport => view.append("Bug report cancelled"),
        Selection::LlamaStatus {
            id, status, source, ..
        } => {
            let mut description = format!("{id} · {status}");
            if let Some(source) = source {
                description.push_str(" · ");
                description.push_str(&source);
            }
            view.append(&description);
        }
        Selection::RefreshLlamaStatus => view.llama.start(args, &mut view.picker, None),
        Selection::ConfirmLlamaChange { action, id } => {
            view.llama.start(args, &mut view.picker, Some((action, id)));
        }
        Selection::CancelLlamaChange => view.llama.back(&mut view.picker),
        Selection::ConfirmLlamaDownload(id) => view.llama.download(args, &mut view.picker, id),
        Selection::ConfirmLlamaStopDownload => view.llama.stop_download(&mut view.picker),
        Selection::LlamaDownloadInput
        | Selection::LlamaSearch
        | Selection::LlamaSearchResult(_)
        | Selection::LlamaStopDownload => {}
        Selection::RenameSession(path, name) => {
            let path = args.canonical_resume_path(path);
            let mut session = open_picker_session(args, &path)?;
            if session.host_binding().is_some() {
                return Err(Error::Session(
                    "managed sessions must be renamed by their host".into(),
                ));
            }
            let name = pi_rs::sanitize_session_name(&name);
            let changed = session.name().unwrap_or_default() != name;
            if changed {
                session.set_name(&name)?;
            }
            if path.canonicalize().ok() == args.session.canonicalize().ok() {
                view.session_name = session.name().map(str::to_owned);
                if changed {
                    view.pending_session_name = Some(view.session_name.clone());
                }
            }
            drop(session);
            slash("/resume", args, view, None)?;
        }
        Selection::DeleteSession(path) => {
            let path = args.canonical_resume_path(path);
            if path.canonicalize().ok() == args.session.canonicalize().ok() {
                return Err(Error::Config("Cannot delete the active session".into()));
            }
            let session = open_picker_session(args, &path)?;
            if session.host_binding().is_some() {
                return Err(Error::Session(
                    "managed sessions must be deleted by their host".into(),
                ));
            }
            std::fs::remove_file(&path)?;
            drop(session);
            slash("/resume", args, view, None)?;
        }
        Selection::Resume(path) => {
            resume_session(args, view, Some(worker), path)?;
        }
        Selection::Checkout(id) => {
            if id == Session::snapshot(&args.session)?.head() {
                view.append("Already at this point");
            } else if args.settings.value()["branchSummary"]["skipPrompt"] == true {
                start_tree_navigation(args, view, worker, id, false, None)?;
            } else {
                confirm_tree(view, id);
            }
        }
        Selection::CheckoutWithoutSummary(id) => {
            start_tree_navigation(args, view, worker, id, false, None)?
        }
        Selection::CheckoutWithSummary(id) => {
            start_tree_navigation(args, view, worker, id, true, None)?
        }
        Selection::EditBranchSummary(id) => {
            let dialog = crate::ui::dialog::Dialog::new(
                uuid::Uuid::new_v4(),
                pi_rs::UiRequest::Editor {
                    title: "Custom summarization instructions".into(),
                    initial_value: None,
                    timeout: None,
                },
            );
            view.local_editor = Some((LocalEditor::BranchSummary(id), dialog));
        }
        Selection::Fork(id) => {
            slash(&format!("/fork {id}"), args, view, Some(worker))?;
        }
        Selection::Model(model) => {
            select_model_row(args, view, worker.as_mut(), &model, false)?;
        }
        Selection::Completion {
            range,
            label,
            text,
            description,
        } => {
            let item = pi_rs::UiAutocompleteItem {
                value: text,
                label,
                description,
            };
            if !view.apply_dynamic_completion(worker.as_mut(), &item) {
                insert_completion(view, range, &item.value);
            }
        }
        Selection::LoginProvider(provider) if provider.id() == "amazon-bedrock" => {
            show_bedrock_methods(view)
        }
        Selection::LoginProvider(provider) if provider.id() == "google-vertex" => {
            show_vertex_methods(view)
        }
        Selection::LoginProvider(provider) if provider.is_google_ai_ultra() => {
            start_google_ai_ultra_login(view, args)?;
        }
        Selection::LoginProvider(provider) if uses_cloudflare_login(&provider, args) => {
            edit_cloudflare_login(view, CloudflareLoginField::Key(provider));
        }
        Selection::LoginProvider(provider) => edit_provider_key(provider, view),
        Selection::VertexApiKey => edit_provider_key(
            super::Provider::named("google-vertex").expect("Vertex provider"),
            view,
        ),
        Selection::VertexAdc { service_account } => {
            if !service_account {
                if std::env::var_os("GOOGLE_APPLICATION_CREDENTIALS")
                    .is_some_and(|path| !path.is_empty())
                {
                    view.append("ADC uses the file set by GOOGLE_APPLICATION_CREDENTIALS.");
                } else {
                    view.append("Run gcloud auth application-default login, then enter your project and location.");
                }
            }
            edit_vertex_login(view, VertexLoginField::Project { service_account });
        }
        Selection::BedrockBearer => edit_provider_key(super::Provider::Bedrock, view),
        Selection::BedrockProfile => {
            let dialog = crate::ui::dialog::Dialog::new(
                uuid::Uuid::new_v4(),
                pi_rs::UiRequest::Input {
                    title: "Enter AWS profile name".into(),
                    placeholder: None,
                    initial_value: None,
                    timeout: None,
                },
            );
            view.local_editor = Some((LocalEditor::BedrockProfile, dialog));
        }
        Selection::BedrockChain => {
            let dialog = crate::ui::dialog::Dialog::new(
                uuid::Uuid::new_v4(),
                pi_rs::UiRequest::Input {
                    title: "Configure AWS credentials, then press Enter to continue".into(),
                    placeholder: None,
                    initial_value: None,
                    timeout: None,
                },
            );
            view.local_editor = Some((LocalEditor::BedrockChain, dialog));
        }
        Selection::LoginCodex => {
            start_codex_login(view, &args.settings, super::codex_auth::Method::Browser)
        }
        Selection::LoginCodexDevice => {
            start_codex_login(view, &args.settings, super::codex_auth::Method::Device)
        }
        Selection::LoginCopilot => edit_copilot_enterprise(view),
        Selection::LoginXai => start_xai_login(view, &args.settings),
        Selection::LoginMeta => start_meta_login(view, &args.settings),
        Selection::LoginKimi => start_kimi_login(view, &args.settings),
        Selection::LoginOpenRouter => start_openrouter_login(view, &args.settings),
        Selection::AnthropicMethods => show_anthropic_methods(view),
        Selection::LoginAnthropic(method) => start_anthropic_login(view, &args.settings, method),
        Selection::LoginChatGpt => start_chatgpt_login(view, &args.settings, false, None),
        Selection::LoginChatGptNew => start_chatgpt_login(view, &args.settings, true, None),
        Selection::LoginChatGptAccount(id) => {
            start_chatgpt_login(view, &args.settings, false, Some(id))
        }
        Selection::LogoutChatGpt => start_chatgpt_logout(view, &args.settings),
        Selection::LogoutProvider(provider) if provider.id() == "kimi-coding" => {
            start_kimi_logout(view)
        }
        Selection::LogoutProvider(provider) => remove_provider_key(provider, args, view)?,
        Selection::RadiusMethods => show_radius_methods(view),
        Selection::LoginRadius(method) => start_radius_login(view, &args.settings, method)?,
        Selection::LogoutRadius => start_radius_logout(view, &args.settings)?,
        Selection::Thinking(thinking) => {
            select_thinking_input(args, view, worker.as_mut(), &thinking, false)?;
        }
        Selection::SaveDefaultModel => save_current_default_model(args)?,
        Selection::EditSetting(key) => {
            let default = match key.as_str() {
                "theme" => json!(args.theme_setting().unwrap_or("system")),
                "defaultModel" => json!(args.model),
                "defaultThinkingLevel" => json!(args.thinking.as_deref().unwrap_or("off")),
                "tuiMode" => json!(if args.tui_mode == Some(TuiMode::Regular) {
                    "regular"
                } else {
                    "fullscreen"
                }),
                "sessionDir" => json!(
                    args.session_dir
                        .as_deref()
                        .unwrap_or_else(|| std::path::Path::new(""))
                ),
                "fullscreenWheelScrollLines" => json!("auto"),
                "externalEditor" | "shellPath" | "shellCommandPrefix" | "httpProxy" => json!(""),
                "defaultProjectTrust" => json!("ask"),
                "defaultTools" => json!(["read", "bash", "edit", "write"]),
                "modelThinkingLevels" => json!({}),
                "steeringMode" | "followUpMode" => json!("one-at-a-time"),
                "codemode" => json!({"mode":"on", "inlineBudget":3000}),
                "retry" => serde_json::to_value(args.settings.retry_settings())?,
                "branchSummary" => json!({"reserveTokens":16384,"skipPrompt":false}),
                "compaction" => {
                    let tokens = args
                        .settings
                        .compaction_tokens(args.provider.id(), &args.model);
                    json!({"enabled":args.settings.auto_compaction_enabled(), "reserveTokens":tokens.reserve_tokens, "keepRecentTokens":tokens.keep_recent_tokens})
                }
                _ => json!([]),
            };
            let (value, description) = match key.as_str() {
                "externalEditor" => {
                    let user_value = args
                        .settings
                        .stored_layer(&crate::config::agent_dir())
                        .and_then(|layer| layer.get(&key))
                        .unwrap_or(&default);
                    let project_override = args.trusted
                        && args
                            .settings
                            .stored_layer(&args.workspace.join(".pi"))
                            .is_some_and(|layer| layer.get(&key).is_some());
                    let description = if project_override {
                        "user setting, overridden by the project"
                    } else {
                        "user setting, applies to the next editor launch"
                    };
                    (user_value, description)
                }
                "steeringMode" | "followUpMode" => (
                    args.settings.value().get(&key).unwrap_or(&default),
                    "default for new sessions",
                ),
                _ => (
                    args.settings.value().get(&key).unwrap_or(&default),
                    "applies on reload/startup",
                ),
            };
            let dialog = crate::ui::dialog::Dialog::new(
                uuid::Uuid::new_v4(),
                pi_rs::UiRequest::Editor {
                    title: format!("Edit {key} as JSON · {description}"),
                    initial_value: Some(serde_json::to_string_pretty(value)?),
                    timeout: None,
                },
            );
            view.local_editor = Some((LocalEditor::Setting(key), dialog));
        }
        Selection::Setting(key, value) => {
            if key == "autoRetryEnabled" {
                let enabled = value
                    .as_bool()
                    .ok_or_else(|| Error::Config("auto-retry must be a boolean".into()))?;
                args.settings.set_auto_retry_enabled(enabled)?;
                Worker::control(
                    worker,
                    args,
                    json!({"type":"set_auto_retry", "enabled":enabled}),
                )?;
            } else if key == "autoCompactionEnabled" {
                let enabled = value
                    .as_bool()
                    .ok_or_else(|| Error::Config("auto-compaction must be a boolean".into()))?;
                args.settings.set_auto_compaction_enabled(enabled)?;
                Worker::control(
                    worker,
                    args,
                    json!({"type":"set_auto_compaction","enabled":enabled}),
                )?;
            } else if key == "steeringMode" || key == "followUpMode" {
                let mode: pi_rs::QueueMode = serde_json::from_value(value.clone())?;
                let kind = if key == "steeringMode" {
                    pi_rs::InputKind::Steer
                } else {
                    pi_rs::InputKind::FollowUp
                };
                Worker::queue_mode_control(
                    worker,
                    args,
                    json!({"type":"set_queue_mode", "kind":kind, "mode":mode}),
                )?;
                args.settings.set_user(&key, value.clone())?;
                if let Some(active) = worker {
                    if kind == pi_rs::InputKind::Steer {
                        active.steering_mode = mode;
                    } else {
                        active.follow_up_mode = mode;
                    }
                }
            } else if let Some(member) = key.strip_prefix("terminal.") {
                args.settings
                    .set_user_member("terminal", member, value.clone())?;
            } else if let Some(member) = key.strip_prefix("images.") {
                args.settings
                    .set_user_member("images", member, value.clone())?;
            } else if let Some(member) = key.strip_prefix("markdown.") {
                if member == "showLinkUrls" && project_sets_show_link_urls(args) {
                    return Err(Error::Config(
                        "Show link URLs is set by the project".into(),
                    ));
                }
                args.settings
                    .set_user_member("markdown", member, value.clone())?;
            } else if let Some(member) = key.strip_prefix("warnings.") {
                args.settings
                    .set_user_member("warnings", member, value.clone())?;
            } else if let Some(member) = key.strip_prefix("notices.") {
                args.settings
                    .set_user_member("notices", member, value.clone())?;
            } else if key == "theme" {
                let next = load_resolved_theme(
                    value
                        .as_str()
                        .ok_or_else(|| Error::Config("theme must be a string".into()))?,
                    &args.theme_paths,
                    &args.workspace,
                    args.trusted,
                )?;
                args.settings.set_user(&key, value.clone())?;
                args.extension_theme = None;
                args.use_theme = value.as_str().map(str::to_owned);
                *theme = next;
                view.theme_refresh_requested = true;
            } else {
                args.settings.set_user(&key, value.clone())?;
            }
            if let Some(worker) = worker {
                match key.as_str() {
                    "cacheWarming" => worker.send(json!({"type":"cache_warming_changed"}))?,
                    "transport" => worker.send(json!({"type":"transport_changed"}))?,
                    "httpIdleTimeoutMs" => {
                        worker.send(json!({"type":"http_idle_timeout_changed"}))?
                    }
                    _ => {}
                }
            }
            match key.as_str() {
                "expandTools" => view.set_expand_tools(value.as_bool().unwrap_or(false)),
                "hideThinkingBlock" => view.set_hide_thinking(value.as_bool().unwrap_or(false)),
                "fullscreenWheelScrollLines" => {
                    let lines = settings_wheel_lines(&value);
                    view.settings_wheel_selection = Some(lines);
                    view.live_fullscreen_wheel_lines = Some(lines);
                    view.wheel = Wheel::default();
                }
                "tuiMode" => {
                    args.tui_mode = Some(if value == "regular" {
                        TuiMode::Regular
                    } else {
                        TuiMode::Fullscreen
                    })
                }
                _ => {}
            }
        }
        Selection::Trust(decision) => {
            crate::config::save_trust(&args.workspace, decision)?;
            args.trusted = decision;
            args.terminal_resume_approved = decision && args.resume_requires_existing();
            args.trust_pending = false;
            args.settings = args.settings.reload_latest(&args.workspace, decision)?;
            view.live_fullscreen_wheel_lines = None;
            for warning in args.settings.diagnostics() {
                view.append(warning);
            }
            view.resources = super::resources::Resources::load(args)?;
            view.append(if decision {
                "Project configuration trusted"
            } else {
                "Project configuration skipped"
            });
        }
        Selection::Theme(name) => {
            let next =
                load_resolved_theme(&name, &args.theme_paths, &args.workspace, args.trusted)?;
            args.settings.set_user("theme", json!(name))?;
            args.extension_theme = None;
            args.use_theme = Some(name);
            *theme = next;
            view.theme_refresh_requested = true;
        }
        Selection::ThemeSettings(_) => {
            return Err(Error::Config(
                "theme settings require the interactive selector".into(),
            ));
        }
        Selection::ThinkingModel(_) | Selection::ThinkingOverride(_) => {
            return Err(Error::Config(
                "thinking settings require the interactive selector".into(),
            ));
        }
    }
    Ok(())
}

// Keep typeahead in order until model-level discovery finishes. A configured
// picker cancellation discards input intended for the abandoned picker.
fn buffer_thinking_level_input(pending: &mut VecDeque<Event>, event: &Event, cancel: bool) -> bool {
    match event {
        Event::Key(_) if cancel => {
            pending.clear();
            false
        }
        Event::Key(_) | Event::Paste(_) => {
            if pending.len() < 1024 {
                pending.push_back(event.clone());
            }
            true
        }
        _ => false,
    }
}

fn next_thinking_level_input(
    pending: &mut VecDeque<Event>,
    loading: bool,
    ready: bool,
    blocked: bool,
) -> Option<Event> {
    if !loading && !ready {
        pending.clear();
    }
    if ready && !blocked {
        pending.pop_front()
    } else {
        None
    }
}

// A bare Escape may need the input decoder's 25 ms disambiguation window.
// Give already-arrived input priority over committing a prepared session.
fn queued_transition_cancel(
    deferred: &mut VecDeque<crate::ui::input::InputEvent>,
    mut next: impl FnMut(Duration) -> std::io::Result<Option<crate::ui::input::InputEvent>>,
) -> Result<bool> {
    let deadline = Instant::now() + Duration::from_millis(30);
    while Instant::now() < deadline {
        match next(deadline.saturating_duration_since(Instant::now()))? {
            Some(crate::ui::input::InputEvent::Event(Event::Key(key)))
                if key.code == KeyCode::Esc && key.kind != KeyEventKind::Release =>
            {
                return Ok(true);
            }
            Some(crate::ui::input::InputEvent::Event(
                Event::Key(_) | Event::Mouse(_) | Event::Paste(_),
            )) => {}
            Some(event) => deferred.push_back(event),
            None => {}
        }
    }
    Ok(false)
}

fn resume_session(
    args: &mut Cli,
    view: &mut View,
    worker: Option<&mut Option<Worker>>,
    path: PathBuf,
) -> Result<()> {
    let path = args.canonical_resume_path(path);
    if !path.is_file() {
        return Err(Error::Config("session file not found".into()));
    }
    if Worker::check_session_transition(
        worker,
        args,
        pi_rs::BeforeSessionTransition::Switch {
            reason: pi_rs::SessionSwitchReason::Resume,
            target_session_file: Some(path.clone()),
        },
    )? {
        view.append("Session resume cancelled");
        return Ok(());
    }
    switch_session(args, view, path)
}

fn switch_session(args: &mut Cli, view: &mut View, path: PathBuf) -> Result<()> {
    let mut next = args.clone();
    next.settings.fork_worker_history();
    next.session = args.canonical_resume_path(path);
    next.session_transition = Some(pi_rs::SessionStartReason::Resume);
    if view.async_transitions {
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let result = restore_workspace(&mut next).map(|()| next);
            let _ = sender.send(result);
        });
        view.pending_transition = Some(receiver);
        view.append("Preparing session (Esc to cancel)");
        return Ok(());
    }
    restore_workspace(&mut next)?;
    apply_session(args, view, next)
}

fn apply_session(args: &mut Cli, view: &mut View, mut next: Cli) -> Result<()> {
    let resources = super::resources::Resources::load(&next)?;
    next.theme_paths = resources.themes.clone();
    if matches!(
        next.session_transition,
        Some(pi_rs::SessionStartReason::New)
    ) {
        if let Some(directory) = next.session.parent() {
            std::fs::create_dir_all(directory)?;
        }
        initialize_session(&mut next)?;
    }
    view.restore(&next)?;
    view.clear_extension_chrome();
    if args.workspace != next.workspace {
        view.invalidate_model_catalog();
    }
    for warning in next.settings.diagnostics() {
        view.append(warning);
    }
    view.resources = resources;
    *args = next;
    if args.trust_pending {
        slash("/trust", args, view, None)?;
    }
    Ok(())
}

async fn prepare_initial_session_async(mut args: Cli) -> Result<Cli> {
    if std::mem::take(&mut args.terminal_resume) {
        let mut session = args.open_session()?;
        args.restore_session_model(&session)?;
        args.load_llama_chat_catalog(super::operation_models::LlamaCachePolicy::ReadWrite)
            .await;
        initialize_open_session(&mut args, &mut session)?;
        return Ok(args);
    }
    let (sender, receiver) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let mut args = args;
        let result = restore_workspace(&mut args).map(|()| args);
        let _ = sender.send(result);
    });
    let mut args = receiver
        .await
        .map_err(|_| Error::Config("workspace discovery stopped".into()))??;
    args.load_llama_chat_catalog(super::operation_models::LlamaCachePolicy::ReadWrite)
        .await;
    initialize_session(&mut args)?;
    Ok(args)
}

pub(super) fn restore_workspace_cancellable(
    args: &mut Cli,
    cancelled: &std::sync::atomic::AtomicBool,
) -> Result<()> {
    let (sender, receiver) = std::sync::mpsc::channel();
    let mut next = args.clone();
    next.settings.fork_worker_history();
    std::thread::spawn(move || {
        let result = restore_workspace(&mut next).map(|()| next);
        let _ = sender.send(result);
    });
    loop {
        if cancelled.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Error::Cancelled);
        }
        match receiver.recv_timeout(Duration::from_millis(50)) {
            Ok(result) => {
                *args = result?;
                return Ok(());
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => (),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Err(Error::Config("workspace discovery stopped".into()));
            }
        }
    }
}

#[cfg(test)]
fn prepare_initial_session(args: &mut Cli) -> Result<()> {
    restore_workspace(args)?;
    initialize_session(args)
}

fn initialize_session(args: &mut Cli) -> Result<()> {
    let mut session = args.open_session()?;
    initialize_open_session(args, &mut session)
}

fn initialize_open_session(args: &mut Cli, session: &mut Session) -> Result<()> {
    if session.host_binding().is_some() {
        return Err(Error::Session(
            "a managed session must be opened by its host".into(),
        ));
    }
    if session.working_directory().is_none() {
        session.set_working_directory(&args.workspace)?;
    }
    if let Some(name) = &args.name {
        session.set_name(name)?;
    }
    args.restore_session_model(session)?;
    super::thinking::adjust(args);
    args.record_automatic_model_selection(session)?;
    Ok(())
}
pub(super) fn restore_workspace(args: &mut Cli) -> Result<()> {
    let session = args.open_session()?;
    restore_workspace_from_session(args, session)
}

pub(super) fn restore_workspace_from_session(args: &mut Cli, session: Session) -> Result<()> {
    if let Some((_, workspace)) = args.bound_resume_paths(&args.session) {
        args.workspace = workspace.to_owned();
    } else if let Some(cwd) = session.working_directory() {
        args.workspace = pi_rs_workbench::resolve_session_workspace(cwd)?;
    }
    let decision = args.project_trust()?;
    args.trusted = decision.unwrap_or(false);
    args.trust_pending = decision.is_none();
    args.settings = args.settings.reload_latest(&args.workspace, args.trusted)?;
    args.refresh_workspace_selection()?;
    args.restore_session_model(&session)?;
    drop(session);
    super::thinking::adjust(args);
    Ok(())
}

#[cfg(unix)]
mod editor_pty;
mod footer;
mod session_tree;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExternalEditorTarget {
    Main,
    Local(uuid::Uuid),
    Extension(uuid::Uuid),
}

#[cfg(windows)]
type ExternalEditorChild = Box<dyn process_wrap::std::ChildWrapper>;
#[cfg(not(windows))]
type ExternalEditorChild = std::process::Child;

struct ExternalEditorFile {
    _directory: tempfile::TempDir,
    path: std::path::PathBuf,
}
impl ExternalEditorFile {
    fn new(text: &str) -> std::io::Result<Self> {
        let directory = external_editor_directory()?;
        let path = directory.path().join("prompt.md");
        // Close the file before launching the editor. Windows applications may
        // open it without sharing access with an existing writable handle.
        std::fs::write(&path, text)?;
        Ok(Self {
            _directory: directory,
            path,
        })
    }
    fn path(&self) -> &std::path::Path {
        &self.path
    }
}

struct RunningExternalEditor {
    child: ExternalEditorChild,
    file: ExternalEditorFile,
    target: ExternalEditorTarget,
    cancelled: bool,
    #[cfg(unix)]
    terminal_state: Option<EditorTerminalState>,
    #[cfg(unix)]
    pty: Option<editor_pty::EditorPty>,
    #[cfg(unix)]
    drain_deadline: Option<Instant>,
}

// The editor shares Pi's foreground process group. Capture terminal settings
// before launch so an interrupted editor cannot leave the TUI in its raw mode.
#[cfg(unix)]
struct EditorTerminalState {
    tty: std::fs::File,
    baseline: libc::termios,
    relaying: bool,
}

#[cfg(unix)]
impl EditorTerminalState {
    fn capture() -> std::io::Result<Option<Self>> {
        use std::os::fd::AsRawFd;
        use std::os::unix::fs::OpenOptionsExt;
        let tty = match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open("/dev/tty")
        {
            Ok(tty) => tty,
            Err(_) => return Ok(None),
        };
        let mut baseline = unsafe { std::mem::zeroed() };
        if unsafe { libc::tcgetattr(tty.as_raw_fd(), &mut baseline) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(Some(Self {
            tty,
            baseline,
            relaying: false,
        }))
    }

    fn enter_relay_mode(&mut self) -> std::io::Result<()> {
        use std::os::fd::AsRawFd;
        if !self.foreground()? {
            return Err(std::io::Error::other(
                "Pi must be foregrounded to open an extension editor",
            ));
        }
        let mut raw = self.baseline;
        unsafe { libc::cfmakeraw(&mut raw) };
        if unsafe { libc::tcsetattr(self.tty.as_raw_fd(), libc::TCSANOW, &raw) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        self.relaying = true;
        Ok(())
    }

    fn foreground(&self) -> std::io::Result<bool> {
        use std::os::fd::AsRawFd;
        let group = unsafe { libc::tcgetpgrp(self.tty.as_raw_fd()) };
        if group < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(group == unsafe { libc::getpgrp() })
    }
}

#[cfg(unix)]
impl Drop for EditorTerminalState {
    fn drop(&mut self) {
        use std::os::fd::AsRawFd;
        if self.foreground().unwrap_or(false) {
            let fd = self.tty.as_raw_fd();
            unsafe {
                if self.relaying {
                    libc::tcflush(fd, libc::TCIFLUSH);
                }
                libc::tcsetattr(fd, libc::TCSANOW, &self.baseline);
            }
        }
    }
}

impl RunningExternalEditor {
    fn cancelled_by(&self, event: &Value) -> bool {
        event["type"] == "extension_ui_cancelled"
            && matches!(self.target, ExternalEditorTarget::Extension(id) if json!(id) == event["id"])
    }
    fn start(command: &str, text: &str, target: ExternalEditorTarget) -> Result<Self> {
        #[cfg(unix)]
        let terminal_state = EditorTerminalState::capture()?;
        #[cfg(unix)]
        if matches!(target, ExternalEditorTarget::Extension(_)) && terminal_state.is_none() {
            return Err(Error::Config(
                "External editing of an extension dialog requires a controlling terminal".into(),
            ));
        }
        Self::start_with_terminal(
            command,
            text,
            target,
            #[cfg(unix)]
            terminal_state,
        )
    }

    fn start_with_terminal(
        command: &str,
        text: &str,
        target: ExternalEditorTarget,
        #[cfg(unix)] mut terminal_state: Option<EditorTerminalState>,
    ) -> Result<Self> {
        let parts =
            shell_words::split(command).map_err(|error| Error::Config(error.to_string()))?;
        let Some((program, arguments)) = parts.split_first() else {
            return Err(Error::Config("external editor is empty".into()));
        };
        let file = ExternalEditorFile::new(text)?;
        let mut process = std::process::Command::new(program);
        process.args(arguments).arg(file.path());
        #[cfg(unix)]
        let pty = if matches!(target, ExternalEditorTarget::Extension(_)) {
            let pty = editor_pty::EditorPty::attach(
                &mut process,
                terminal_state.as_ref().map(|tty| (&tty.tty, &tty.baseline)),
            )?;
            if let Some(tty) = &mut terminal_state {
                tty.enter_relay_mode()?;
            }
            Some(pty)
        } else {
            None
        };
        #[cfg(windows)]
        let child = {
            let mut wrapped = process_wrap::std::CommandWrap::from(process);
            wrapped.wrap(process_wrap::std::JobObject);
            wrapped.spawn()
        };
        #[cfg(not(windows))]
        let child = process.spawn();
        let child = child
            .map_err(|_| Error::Config(format!("Failed to launch external editor: {command}")))?;
        Ok(Self {
            child,
            file,
            target,
            cancelled: false,
            #[cfg(unix)]
            terminal_state,
            #[cfg(unix)]
            pty,
            #[cfg(unix)]
            drain_deadline: None,
        })
    }

    fn poll(&mut self) -> Result<Option<std::process::ExitStatus>> {
        // Do not redraw over the shell if an editor exits while the job is
        // backgrounded. The shell will foreground this shared group again.
        #[cfg(unix)]
        if let Some(tty) = &self.terminal_state
            && !tty.foreground()?
        {
            return Ok(None);
        }
        #[cfg(not(windows))]
        let status = self.child.try_wait()?;
        #[cfg(windows)]
        let status = self.child.inner_mut().try_wait()?;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if self.pty.is_some() && status.is_none() && editor_pty::child_stopped(self.child.id())? {
            // A session-local stop cannot suspend Pi's job in the outer
            // shell. Release the dialog instead of relaying to a stopped editor.
            return Err(Error::Config(
                "External editor suspended. Draft unchanged".into(),
            ));
        }
        #[cfg(unix)]
        if let (Some(tty), Some(pty)) = (&self.terminal_state, &mut self.pty) {
            let drained = pty.relay(&tty.tty, status.is_none())?;
            if status.is_some() && !drained {
                // Preserve final editor output when possible. A live
                // descendant or stalled terminal must not hold the TUI.
                let deadline = self
                    .drain_deadline
                    .get_or_insert_with(|| Instant::now() + Duration::from_millis(100));
                if Instant::now() < *deadline {
                    return Ok(None);
                }
            }
        }
        Ok(status)
    }

    fn cancel(&mut self) {
        // Disconnect the private terminal even if the child already exited.
        // Descendants may be alive but have no route to Pi's terminal.
        #[cfg(unix)]
        drop(self.pty.take());
        #[cfg(not(windows))]
        {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        #[cfg(windows)]
        {
            // Polling can already have consumed the final job notification.
            // Terminate via the job and wait on the editor process handle.
            let _ = self.child.start_kill();
            let _ = self.child.inner_mut().wait();
        }
    }

    fn result(&self, status: std::process::ExitStatus) -> Result<String> {
        if !status.success() {
            let exit = status
                .code()
                .map_or_else(|| status.to_string(), |code| format!("code {code}"));
            return Err(Error::Config(format!(
                "External editor exited with {exit}; prompt unchanged"
            )));
        }
        if self.target == ExternalEditorTarget::Main {
            return Ok(external_editor_text(&std::fs::read(self.file.path())?));
        }
        use std::io::Read;
        // The decoder can remove a three-byte BOM and one final newline.
        const MAX_DRAFT_BYTES: usize = 1024 * 1024 + 4;
        let mut bytes = Vec::new();
        std::fs::File::open(self.file.path())?
            .take((MAX_DRAFT_BYTES + 1) as u64)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_DRAFT_BYTES {
            return Err(Error::Config(
                "External editor result exceeds 1 MiB; draft unchanged".into(),
            ));
        }
        Ok(external_editor_text(&bytes))
    }
}

impl Drop for RunningExternalEditor {
    fn drop(&mut self) {
        // A wrapper can exit while its descendants keep running. The Windows
        // job must be terminated even after the wrapper has been reaped.
        #[cfg(windows)]
        self.cancel();
        #[cfg(unix)]
        drop(self.pty.take());
        #[cfg(not(windows))]
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            self.cancel();
        }
    }
}

// Cancel only an extension-owned editor. A worker exit invalidates all its
// dialogs; an explicit cancellation is correlated to a single request.
fn cancel_running_extension_editor(
    running: &mut Option<RunningExternalEditor>,
    event: Option<&Value>,
) {
    if let Some(editor) = running.as_mut()
        && !editor.cancelled
        && matches!(editor.target, ExternalEditorTarget::Extension(_))
        && event.is_none_or(|event| editor.cancelled_by(event))
    {
        editor.cancel();
        editor.cancelled = true;
    }
}

fn open_external_editor(
    args: &Cli,
    view: &mut View,
    terminal: &mut Option<Terminal>,
    #[cfg(any(unix, windows))] editor_colors: &mut Option<ColorQueries>,
    dialog: bool,
) -> Result<Option<RunningExternalEditor>> {
    if args.tui_mode == Some(TuiMode::Regular) {
        view.finish_regular()?;
    }
    #[cfg(any(unix, windows))]
    {
        *editor_colors = terminal.as_mut().map(|terminal| {
            let mut colors = std::mem::take(&mut terminal.colors);
            colors.disable_after_handoff();
            colors
        });
    }
    drop(terminal.take());
    EXTERNAL_EDITOR_ACTIVE.store(true, std::sync::atomic::Ordering::SeqCst);
    let (target, text) = if dialog {
        let local = view.local_editor.is_some();
        let dialog = view.dialog().expect("active editor dialog");
        (
            if local {
                ExternalEditorTarget::Local(dialog.id)
            } else {
                ExternalEditorTarget::Extension(dialog.id)
            },
            dialog.external_editor_text().to_owned(),
        )
    } else {
        (ExternalEditorTarget::Main, view.editor.text.clone())
    };
    let command = external_editor_command(
        args.settings.string("externalEditor"),
        std::env::var("VISUAL").ok().as_deref(),
        std::env::var("EDITOR").ok().as_deref(),
    );
    match RunningExternalEditor::start(&command, &text, target) {
        Ok(editor) => Ok(Some(editor)),
        Err(error) => {
            finish_external_editor(
                args,
                view,
                terminal,
                #[cfg(any(unix, windows))]
                editor_colors,
                target,
                Some(Err(error)),
            )?;
            Ok(None)
        }
    }
}

fn finish_external_editor(
    args: &Cli,
    view: &mut View,
    terminal: &mut Option<Terminal>,
    #[cfg(any(unix, windows))] editor_colors: &mut Option<ColorQueries>,
    target: ExternalEditorTarget,
    result: Option<Result<String>>,
) -> Result<()> {
    if let Some(result) = result {
        match target {
            ExternalEditorTarget::Main => match result {
                Ok(text) => view.editor.replace(text),
                Err(error) => view.append(&error.to_string()),
            },
            ExternalEditorTarget::Local(id) | ExternalEditorTarget::Extension(id) => {
                if let Some(dialog) = view.dialog_mut().filter(|dialog| dialog.id == id) {
                    dialog.external_edit(|draft| {
                        draft.replace(result?);
                        Ok(())
                    });
                }
            }
        }
    }
    *terminal = Some(Terminal::enter(
        args.tui_mode,
        view.graphics.cleanup(),
        #[cfg(any(unix, windows))]
        editor_colors.take(),
        #[cfg(any(unix, windows))]
        follows_terminal_appearance(args.theme_setting()),
    )?);
    EXTERNAL_EDITOR_ACTIVE.store(false, std::sync::atomic::Ordering::SeqCst);
    if view.graphics.enabled() {
        images::query_cell_size()?;
    }
    view.graphics.reset();
    view.regular.redraw = true;
    Ok(())
}

fn external_editor_command(
    configured: Option<&str>,
    visual: Option<&str>,
    editor: Option<&str>,
) -> String {
    configured
        .filter(|command| {
            !command
                .trim_matches(|c: char| (c.is_whitespace() && c != '\u{0085}') || c == '\u{feff}')
                .is_empty()
        })
        .or_else(|| visual.filter(|command| !command.is_empty()))
        .or_else(|| editor.filter(|command| !command.is_empty()))
        .unwrap_or(if cfg!(windows) { "notepad" } else { "nano" })
        .to_owned()
}

#[cfg(test)]
fn run_external_editor(command: &str, editor: &mut Editor) -> Result<()> {
    let parts = shell_words::split(command).map_err(|error| Error::Config(error.to_string()))?;
    let Some((program, arguments)) = parts.split_first() else {
        return Err(Error::Config("external editor is empty".into()));
    };
    // Keep the directory, rather than an open file handle, alive while the
    // editor runs. Editors on Windows may require exclusive access to the file.
    let directory = external_editor_directory()?;
    let path = directory.path().join("prompt.md");
    std::fs::write(&path, editor.text.as_bytes())?;
    if !std::process::Command::new(program)
        .args(arguments)
        .arg(&path)
        .status()?
        .success()
    {
        return Err(Error::Config(
            "external editor exited unsuccessfully".into(),
        ));
    }
    let bytes = std::fs::read(&path)?;
    editor.replace(external_editor_text(&bytes));
    Ok(())
}

fn external_editor_directory() -> std::io::Result<tempfile::TempDir> {
    let mut builder = tempfile::Builder::new();
    builder.prefix("pi-editor-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    builder.tempdir()
}

fn external_editor_text(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
    text.strip_suffix('\n').unwrap_or(text).to_owned()
}

type EditorCandidates = (std::ops::Range<usize>, Vec<pi_rs::UiAutocompleteItem>);

fn catalog_candidates(
    editor: &Editor,
    providers: &[(String, pi_rs::UiAutocompleteProvider)],
    explicit: bool,
) -> Option<EditorCandidates> {
    if providers.is_empty() {
        return None;
    }
    let (boundary, prefix) = editor.completion_prefix()?;
    let token_offset = autocomplete::symbol_token_start(prefix);
    let token = &prefix[token_offset..];
    let trigger = token.chars().next()?;
    if trigger == '/' && !explicit && !autocomplete::slash_name(prefix) {
        return None;
    }
    let range = boundary + token_offset..editor.cursor;
    for (_, provider) in providers.iter().rev() {
        if provider.trigger != trigger {
            continue;
        }
        let candidates: Vec<_> = provider
            .items
            .iter()
            .filter(|item| item.value.starts_with(token))
            .cloned()
            .collect();
        if candidates.is_empty() {
            continue;
        }
        return Some((range, candidates));
    }
    None
}

fn builtin_candidates(
    args: &Cli,
    editor: &Editor,
    resources: &super::resources::Resources,
    command_names: bool,
) -> Option<EditorCandidates> {
    enum CompletionSource {
        Builtin(&'static str),
        Skill,
        Prompt(Option<String>),
        QuotedDirectory(String),
        Other,
    }
    let (boundary, prefix) = editor.completion_prefix()?;
    let command = command_names && boundary == 0 && autocomplete::slash_name(prefix);
    let start_in_prefix = if command {
        prefix.len() - prefix.trim_start().len()
    } else {
        autocomplete::path_token_start(prefix)
    };
    let word = &prefix[start_in_prefix..];
    let start = boundary + start_in_prefix;
    let mut candidates = if command {
        [
            ("/settings", "Open the settings menu"),
            ("/model", "<provider/model> — Select a model"),
            ("/tree", "Navigate and switch session branches"),
            ("/thinking", "<level> — Select a thinking level"),
            ("/scoped-models", "Choose models for Ctrl+P cycling"),
            ("/export", "Export the session as HTML or JSONL"),
            ("/import", "Import a Pi JSONL session"),
            ("/share", "Share the session through Radius or GitHub Gist"),
            ("/bug", "<description> — Report an issue with pi-rs"),
            ("/copy", "Copy the last assistant message"),
            ("/name", "Set the session display name"),
            ("/session", "Show session details and statistics"),
            ("/changelog", "Show changes in recent releases"),
            ("/hotkeys", "Show keyboard shortcuts"),
            ("/fork", "Fork from an earlier user message"),
            ("/clone", "Duplicate the session at the current position"),
            ("/trust", "Save a project trust decision"),
            ("/login", "<provider> — Configure provider authentication"),
            ("/logout", "Remove saved provider authentication"),
            ("/new", "Start a new session"),
            ("/compact", "Compact the current conversation"),
            ("/resume", "Resume another session"),
            ("/reload", "Reload keybindings, resources, and extensions"),
            ("/quit", "Exit pi-rs"),
            ("/llama", "Manage llama.cpp router models"),
            ("/help", "Show common commands and controls"),
            ("/checkout", "Switch to a session entry"),
            ("/extensions", "List loaded extensions"),
            ("/extension", "Run an extension command"),
            ("/notes", "Read or edit session notes"),
            ("/todo", "Show or update the task list"),
            ("/plan", "Start, accept, or discard a plan"),
            ("/review", "Start a review"),
            ("/theme", "Select a terminal theme"),
            ("/debug", "Show diagnostic information"),
        ]
        .into_iter()
        .filter(|(name, _)| name.starts_with(word))
        .map(|(name, description)| (name.to_owned(), CompletionSource::Builtin(description)))
        .collect::<Vec<_>>()
    } else {
        let file_word = word.strip_prefix('@').unwrap_or(word);
        let quoted = file_word.starts_with('"');
        let file_word = file_word.strip_prefix('"').unwrap_or(file_word);
        let path = std::path::Path::new(file_word);
        let parent = path.parent().unwrap_or(std::path::Path::new(""));
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        let ends_in_separator = file_word.ends_with(std::path::is_separator);
        let directory = if ends_in_separator {
            args.workspace.join(path)
        } else {
            args.workspace.join(parent)
        };
        std::fs::read_dir(directory)
            .into_iter()
            .flatten()
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| {
                let file_name = entry.file_name().into_string().ok()?;
                if !ends_in_separator && !file_name.starts_with(name) {
                    return None;
                }
                let parent = if ends_in_separator { path } else { parent };
                let directory = entry.file_type().ok()?.is_dir();
                let suffix = if directory { "/" } else { "" };
                let source = if quoted && directory {
                    CompletionSource::QuotedDirectory(format!("{file_name}/"))
                } else {
                    CompletionSource::Other
                };
                Some((
                    format!(
                        "{}{}{}{suffix}{}",
                        if word.starts_with('@') { "@" } else { "" },
                        if quoted { "\"" } else { "" },
                        parent.join(file_name).display(),
                        if quoted { "\"" } else { "" }
                    ),
                    source,
                ))
            })
            .take(100)
            .collect::<Vec<_>>()
    };
    if command {
        for (name, prompt) in &resources.prompts {
            let text = format!("/{name}");
            if text.starts_with(word) && !candidates.iter().any(|(candidate, _)| candidate == &text)
            {
                if name
                    .strip_prefix("skill:")
                    .is_some_and(|skill| resources.skills.contains_key(skill))
                {
                    candidates.push((text, CompletionSource::Skill));
                    continue;
                }
                let description = match (&prompt.argument_hint, prompt.description.is_empty()) {
                    (Some(hint), false) => format!("{hint} — {}", prompt.description),
                    (Some(hint), true) => hint.clone(),
                    (None, _) => prompt.description.clone(),
                };
                candidates.push((
                    text,
                    CompletionSource::Prompt((!description.is_empty()).then_some(description)),
                ));
            }
        }
        if args.settings.enable_skill_commands() {
            for name in resources.skills.keys() {
                let text = format!("/skill:{name}");
                if text.starts_with(word)
                    && !candidates.iter().any(|(candidate, _)| candidate == &text)
                {
                    candidates.push((text, CompletionSource::Skill));
                }
            }
        }
    }
    candidates.sort_by(|a, b| a.0.cmp(&b.0));
    candidates.dedup_by(|a, b| a.0 == b.0);
    if candidates.is_empty() {
        return None;
    }
    let items = candidates
        .into_iter()
        .map(|(value, source)| {
            let (label, description) = match source {
                CompletionSource::Builtin(description) => (None, Some(description.to_owned())),
                CompletionSource::Prompt(description) => (None, description),
                CompletionSource::QuotedDirectory(label) => (Some(label), None),
                _ => (None, None),
            };
            pi_rs::UiAutocompleteItem {
                value,
                label,
                description,
            }
        })
        .collect();
    Some((start..editor.cursor, items))
}

fn complete_extension_input(args: &Cli, view: &mut View, explicit: bool) -> bool {
    let Some((range, items)) =
        catalog_candidates(&view.editor, &view.autocomplete_providers, explicit)
    else {
        return false;
    };
    if explicit && items.len() == 1 {
        insert_completion(view, range, &items[0].value);
    } else {
        view.picker = Some(Picker::extension_completion(
            items,
            range,
            args.settings.autocomplete_max_visible(),
        ));
    }
    true
}

fn complete_natural_input(args: &Cli, view: &mut View) {
    if !complete_extension_input(args, view, false)
        && autocomplete::natural_builtin(view)
        && let Some((range, items)) = builtin_candidates(args, &view.editor, &view.resources, true)
    {
        let prefix = &view.editor.text[range.clone()];
        let mut picker = Picker::completion(
            items
                .into_iter()
                .map(|item| (item.value, item.description))
                .collect(),
            range,
            args.settings.autocomplete_max_visible(),
        );
        picker.focus_completion(prefix);
        view.picker = Some(picker);
    }
}

fn complete_input(args: &Cli, view: &mut View) {
    if complete_extension_input(args, view, true) {
        return;
    }
    if let Some((range, items)) = builtin_candidates(args, &view.editor, &view.resources, true) {
        if items.len() == 1 {
            insert_completion(view, range, &items[0].value);
        } else {
            view.picker = Some(Picker::completion(
                items
                    .into_iter()
                    .map(|item| (item.value, item.description))
                    .collect(),
                range,
                args.settings.autocomplete_max_visible(),
            ));
        }
    }
}

fn insert_completion(view: &mut View, range: std::ops::Range<usize>, completion: &str) {
    let edit = autocomplete::default_edit(&view.editor.text, range, completion);
    view.editor.replace_range(edit.0, completion);
    view.editor.cursor = edit.1;
}

fn clean(text: &str) -> String {
    text.chars()
        .filter(|character| !character.is_control() || *character == '\n' || *character == '\t')
        .collect()
}
fn clip(text: &str, width: usize) -> String {
    wrap(text, width).into_iter().next().unwrap_or_default()
}
fn wrap(text: &str, width: usize) -> Vec<String> {
    let width = width.max(1);
    let text = clean(text).replace('\t', "    ");
    let mut lines = Vec::new();
    for logical in text.split('\n') {
        let mut line = String::new();
        let mut columns = 0;
        for grapheme in logical.graphemes(true) {
            let size = grapheme_width(grapheme);
            if columns + size > width && !line.is_empty() {
                lines.push(std::mem::take(&mut line));
                columns = 0;
            }
            if size <= width {
                line.push_str(grapheme);
                columns += size;
            }
        }
        lines.push(line);
    }
    lines
}

// Pi treats Ctrl+C as a timed pair, independent of agent activity and editor contents.
fn clear_editor_or_exit(view: &mut View, last_clear: &mut Option<Instant>, now: Instant) -> bool {
    if last_clear
        .is_some_and(|last| now.saturating_duration_since(last) < Duration::from_millis(500))
    {
        return true;
    }
    view.editor.take();
    view.draft_images.clear();
    *last_clear = Some(now);
    false
}

#[cfg(test)]
mod tests {
    #[test]
    fn hotkeys_describes_active_bindings_instead_of_reloading_the_file() {
        use super::*;
        use clap::Parser;

        let mut args = Cli::parse_from(["pi"]);
        let mut keys = Keys::default();
        keys.set_test_binding("app.exit", "ctrl+q");
        let mut view = View {
            active_hotkeys: Some(keys.describe()),
            ..View::default()
        };
        slash("/hotkeys", &mut args, &mut view, None).unwrap();
        assert!(view.lines.iter().any(|entry| matches!(entry,
            Entry::Notice(text) if text.contains("Ctrl+Q  Exit when editor is empty")
                && !text.contains("Ctrl+D  Exit when editor is empty"))));
    }

    #[test]
    fn editor_component_preserves_expanded_draft_and_open_dialog() {
        use super::*;
        use clap::Parser;

        let args = Cli::parse_from(["pi"]);
        let mut view = View::default();
        let draft = "pasted content\n".repeat(11);
        view.editor.paste(&draft);
        let visible = view.prompt_rows(&args, 80, 30);
        assert!(visible.0[0].contains("[paste #1"));
        let dialog = uuid::Uuid::new_v4();
        view.ui_request(&json!({"method":"input","id":dialog,"title":"Still open","initialValue":"dialog draft"}))
            .unwrap();
        let id = uuid::Uuid::new_v4();
        let component = json!({
            "placeholder":"Editor placeholder",
            "keybindings":[{"key":"f6","action":"deleteCharBackward"},{"key":"tab","action":"undo"}]
        });
        view.ui_request(&json!({"method":"setEditorComponent","id":id,"component":component}))
            .unwrap();
        let get = json!({"method":"getEditorComponent","id":id});
        let (_, response) = view.ui_request(&get).unwrap().unwrap();
        assert_eq!(serde_json::to_value(response).unwrap(), component);
        let custom = view.extension_chrome.editor.as_ref().unwrap();
        assert_eq!(
            custom.action(KeyEvent::new(KeyCode::F(6), KeyModifiers::NONE), ""),
            "tui.editor.deleteCharBackward"
        );
        assert_eq!(
            custom.action(
                KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE),
                "tui.input.tab"
            ),
            "tui.input.tab"
        );
        assert!(
            view.ui_request(
                &json!({"method":"setEditorComponent","id":id,"component":{"keybindings":[
                    {"key":"f6","action":"undo"},{"key":"F6","action":"cursorLeft"}
                ]}})
            )
            .is_err()
        );
        let (_, response) = view.ui_request(&get).unwrap().unwrap();
        assert_eq!(serde_json::to_value(response).unwrap(), component);
        assert_eq!(view.dialog().unwrap().id, dialog);
        view.dialog_mut().unwrap().paste("!");
        view.ui_request(&json!({"method":"setEditorComponent","id":id,"component":null}))
            .unwrap();
        assert_eq!(
            view.ui_request(&get).unwrap(),
            Some((id, pi_rs::UiResponse::Cancelled))
        );
        assert_eq!(view.dialog().unwrap().id, dialog);
        assert_eq!(
            view.dialog_mut().unwrap().input(
                KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
                &Keys::default(),
            ),
            Some(pi_rs::UiResponse::Text("dialog draft!".into())),
        );
        view.cancel_extension_dialog(&json!(dialog));
        assert_eq!(view.prompt_rows(&args, 80, 30), visible);
        let text = view
            .ui_request(&json!({"method":"getEditorText","id":id}))
            .unwrap()
            .unwrap();
        assert_eq!(text, (id, pi_rs::UiResponse::Text(draft.clone())));
        assert_eq!(view.editor.take(), draft);
    }

    #[test]
    fn live_model_changes_use_the_latest_thinking_default() {
        use clap::Parser;
        let workspace = tempfile::tempdir().unwrap();
        let directory = workspace.path().join(".pi");
        std::fs::create_dir(&directory).unwrap();
        let settings = |level: &str| {
            std::fs::write(
                directory.join("settings.json"),
                serde_json::json!({"defaultThinkingLevel":level}).to_string(),
            )
            .unwrap();
            super::super::config::Settings::load(workspace.path(), true).unwrap()
        };
        let mut args = super::Cli::parse_from(["pi", "--offline", "--model", "before"]);
        args.settings = settings("medium");
        let view = super::View {
            live_model_applied: Some(args.clone()),
            ..Default::default()
        };
        args.settings = settings("high");
        let selected = view
            .prepare_live_choice(&args)
            .prepare_model_change(
                args.provider.clone(),
                "after".into(),
                None,
                pi_rs::ModelSelectSource::Cycle,
                crate::ModelChangeMode::Live,
            )
            .unwrap();
        assert_eq!(selected.thinking.as_deref(), Some("high"));
    }

    #[test]
    fn bare_model_queries_require_an_exact_unambiguous_id() {
        use clap::Parser;
        let mut args = super::Cli::parse_from(["pi", "--offline"]);
        let models = [
            "ollama/chat-model",
            "openai/chat-model",
            "openai/other-model",
            "ollama/company/literal:high",
            "openai/company/literal:high",
        ]
        .map(str::to_owned);
        assert_eq!(
            super::exact_model_query(&args, "chat", &models).unwrap(),
            None
        );
        assert!(super::exact_model_query(&args, "chat-model", &models).is_err());
        assert_eq!(
            super::exact_model_query(&args, "OTHER-MODEL", &models).unwrap(),
            Some((
                super::super::Provider::named("openai").unwrap(),
                "other-model".into()
            ))
        );
        assert!(super::exact_model_query(&args, "company/literal:high", &models).is_err());
        args.model_scope
            .push(super::super::model_selection::ScopedChoice {
                provider: super::super::Provider::Ollama,
                model: "chat-model".into(),
                thinking: Some("low".into()),
            });
        assert_eq!(
            super::exact_model_query(&args, "chat-model", &models).unwrap(),
            Some((super::super::Provider::Ollama, "chat-model".into()))
        );
    }

    #[test]
    fn qualified_model_picker_initially_focuses_the_named_provider() {
        use super::*;
        use clap::Parser;

        let mut args = Cli::parse_from(["pi", "--offline"]);
        args.model_profiles = super::super::model_profiles::Profiles::parse(&json!({
            "providers": {
                "relay": {
                    "api": "openai-completions", "baseUrl": "https://relay.example/v1",
                    "models": [{"id": "query-v2"}]
                },
                "gateway": {
                    "api": "openai-completions", "baseUrl": "https://gateway.example/v1",
                    "models": [{"id": "relay/query", "rank": -20}]
                }
            }
        }))
        .unwrap();
        let models = vec![
            "relay/query-v2".to_owned(),
            "gateway/relay/query".to_owned(),
        ];
        let mut view = View::default();
        let keys = Keys::default();

        for (query, expected) in [
            ("relay/query", "relay/query-v2"),
            ("query", "gateway/relay/query"),
        ] {
            finish_model_selector(&mut args, &mut view, None, models.clone(), query.into())
                .unwrap();
            let picker = view.picker.as_mut().unwrap();
            assert!(
                matches!(
                    picker.input(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), &keys),
                    Input::Select(Selection::Model(model)) if model == expected
                ),
                "{query}"
            );
        }

        // A qualified query can find its provider in the full catalog even
        // when the configured scope only contains a match from another provider.
        let (provider, id) = super::super::model_selection::qualified_model(
            "gateway/relay/query",
            &args.model_profiles,
        )
        .unwrap();
        args.model_scope = vec![super::super::model_selection::ScopedChoice {
            provider,
            model: id.to_owned(),
            thinking: None,
        }];
        finish_model_selector(&mut args, &mut view, None, models, "relay/query".into()).unwrap();
        let picker = view.picker.as_mut().unwrap();
        assert!(matches!(
            picker.input(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), &keys),
            Input::Select(Selection::Model(model)) if model == "relay/query-v2"
        ));
        assert_eq!(args.model_scope[0].qualified(), "gateway/relay/query");
    }

    #[test]
    fn model_picker_tab_uses_the_running_scope_without_editing_it() {
        use super::*;
        use clap::Parser;

        let mut args = Cli::parse_from([
            "pi",
            "--offline",
            "--provider",
            "ollama",
            "--model",
            "current",
        ]);
        args.model_scope = vec![
            super::super::model_selection::ScopedChoice {
                provider: super::super::Provider::Ollama,
                model: "scoped-first".into(),
                thinking: Some("high".into()),
            },
            super::super::model_selection::ScopedChoice {
                provider: super::super::Provider::Ollama,
                model: "current".into(),
                thinking: Some("low".into()),
            },
        ];
        let expected_scope = ["ollama/scoped-first:high", "ollama/current:low"];
        let catalog = ["ollama/all-only", "ollama/current", "ollama/scoped-first"]
            .map(str::to_owned)
            .to_vec();
        let mut view = View::default();
        finish_model_selector(&mut args, &mut view, None, catalog.clone(), String::new()).unwrap();
        let picker = view.picker.as_mut().unwrap();
        let keys = Keys::default();
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);

        for (navigation, expected) in [
            (KeyCode::Up, "ollama/scoped-first"),
            (KeyCode::Tab, "ollama/current"),
            (KeyCode::Up, "ollama/all-only"),
            (KeyCode::Tab, "ollama/current"),
        ] {
            assert!(matches!(
                picker.input(key(navigation), &keys),
                Input::Continue
            ));
            assert!(matches!(
                picker.input(key(KeyCode::Enter), &keys),
                Input::Select(Selection::Model(model)) if model == expected
            ));
        }
        assert_eq!(view.available_models, catalog);
        assert_eq!(
            args.model_scope
                .iter()
                .map(super::super::model_selection::ScopedChoice::pattern)
                .collect::<Vec<_>>(),
            expected_scope
        );
        assert_eq!(args.model, "current");
    }

    #[test]
    fn model_picker_enter_and_save_keep_unlisted_literal_tags() {
        use super::*;
        use clap::Parser;

        const CHILD: &str = "PI_RS_TEST_LITERAL_PICKER_ROW";
        if std::env::var_os(CHILD).is_none() {
            let home = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "interactive::tests::model_picker_enter_and_save_keep_unlisted_literal_tags",
                ])
                .env("PI_RS_HOME", home.path())
                .env(CHILD, "1")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        let home = super::super::config::agent_dir();
        let keys = Keys::default();
        for (action, save) in [("tui.select.confirm", false), ("app.models.save", true)] {
            let mut args = Cli::parse_from([
                "pi",
                "--offline",
                "--provider",
                "ollama",
                "--model",
                "before",
            ]);
            args.workspace = home.clone();
            args.session = home.join(if save { "save.jsonl" } else { "enter.jsonl" });
            args.model_scope = vec![super::super::model_selection::ScopedChoice {
                provider: super::super::Provider::Ollama,
                model: "example:high".into(),
                thinking: None,
            }];
            let mut view = View::default();
            finish_model_selector(
                &mut args,
                &mut view,
                None,
                vec!["ollama/example".into()],
                String::new(),
            )
            .unwrap();
            let mut picker = view.picker.take().unwrap();
            let input = picker.input(keys.first_binding(action).unwrap(), &keys);
            match (input, save) {
                (Input::Select(selection), false) => select(
                    selection,
                    &mut args,
                    &mut view,
                    &mut Theme::system(),
                    &mut None,
                )
                .unwrap(),
                (Input::Save(selection), true) => {
                    save_picker_selection(selection, &mut args, &mut view, None).unwrap()
                }
                _ => panic!("model picker did not dispatch {action}"),
            }
            assert_eq!(args.provider, super::super::Provider::Ollama);
            assert_eq!(args.model, "example:high");
            let settings = home.join("settings.json");
            if save {
                let value: Value =
                    serde_json::from_slice(&std::fs::read(settings).unwrap()).unwrap();
                assert_eq!(value["defaultProvider"], "ollama");
                assert_eq!(value["defaultModel"], "example:high");
            } else {
                assert!(!settings.exists());
            }
        }
    }

    #[test]
    fn model_discovery_failure_opens_the_running_scope() {
        use super::*;
        use clap::Parser;

        let mut args = Cli::parse_from(["pi", "--offline"]);
        args.model_scope = vec![super::super::model_selection::ScopedChoice {
            provider: super::super::Provider::Ollama,
            model: "scoped-only".into(),
            thinking: None,
        }];
        let keys = Keys::default();
        let enter = keys.first_binding("tui.select.confirm").unwrap();
        let tab = keys.first_binding("tui.input.tab").unwrap();
        for catalog in [vec![], vec!["ollama/cached".to_owned()]] {
            let mut view = View {
                available_models: catalog.clone(),
                ..View::default()
            };
            model_discovery_failed(
                &mut args,
                &mut view,
                None,
                &ModelListIntent::Select {
                    query: String::new(),
                },
                "catalog unavailable",
            );
            let mut picker = view.picker.take().unwrap();
            assert!(
                picker
                    .render(&Theme::system(), 80, 10, &keys)
                    .iter()
                    .any(|line| line
                        .spans
                        .iter()
                        .any(|span| span.text == "catalog unavailable"))
            );
            assert!(
                matches!(picker.input(enter, &keys), Input::Select(Selection::Model(model)) if model == "ollama/scoped-only")
            );
            picker.input(tab, &keys);
            match (picker.input(enter, &keys), catalog.first()) {
                (Input::Continue, None) => (),
                (Input::Select(Selection::Model(model)), Some(cached)) => {
                    assert_eq!(&model, cached)
                }
                _ => panic!("fallback picker did not preserve the cached catalog"),
            }
        }
    }

    #[test]
    fn newer_model_selection_discards_pending_model_discovery() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let mut args = super::Cli::parse_from(["pi", "--offline", "--model", "before"]);
        args.session = directory.path().join("session.jsonl");
        let (sender, receiver) = std::sync::mpsc::channel();
        let mut view = super::View {
            model_list: Some(super::ModelDiscovery {
                receiver,
                intent: super::ModelListIntent::Select {
                    query: "ollama/unlisted".into(),
                },
            }),
            available_models: vec!["ollama/after".into()],
            ..Default::default()
        };

        let provider = args.provider.clone();
        super::select_model(
            &mut args,
            &mut view,
            None,
            provider,
            super::super::model_selection::Choice {
                model: "after".into(),
                thinking: None,
            },
            false,
        )
        .unwrap();

        assert_eq!(args.model, "after");
        assert_eq!(view.available_models, ["ollama/after"]);
        assert!(view.model_list.is_none());
        assert!(
            sender
                .send(Ok(super::DiscoveredModelNames {
                    models: Vec::new(),
                    provider_count: Some(0),
                    llama_chat: None,
                }))
                .is_err()
        );
        assert!(matches!(
            args.selection_events.as_slice(),
            [pi_rs::LifecycleEvent::ModelSelect { model, .. }] if model["id"] == "after"
        ));
    }

    #[test]
    fn model_picker_waits_for_the_worker_before_adopting_a_selection() {
        use clap::Parser;
        let mut args = super::Cli::parse_from(["pi", "--model", "before"]);
        let mut view = super::View::default();
        let failed = uuid::Uuid::new_v4();
        let accepted = uuid::Uuid::new_v4();
        let mut selected = args.clone();
        selected.model = "after".into();
        for (id, persist) in [
            (failed, Some(super::SelectionDefault::Model)),
            (accepted, None),
        ] {
            view.live_model_choices.push_back(super::LiveModelChoice {
                id,
                selected: selected.clone(),
                status: "Model: after".into(),
                persist,
            });
        }
        assert_eq!(view.accepted_model(&args).model, "before");
        view.accept_model_choice(
            &serde_json::json!({"id":failed,"success":false,"error":"rejected"}),
            &mut args,
        );
        assert_eq!(view.accepted_model(&args).model, "before");
        view.accept_model_choice(
            &serde_json::json!({"id":accepted,"success":true}),
            &mut args,
        );
        assert_eq!(view.accepted_model(&args).model, "after");
        assert_eq!(args.model, "before");
        assert!(view.finish_model_choice(&mut args));
        assert_eq!(args.model, "after");
        assert!(view.live_model_choices.is_empty());
    }
    #[test]
    fn live_router_acknowledgement_adopts_the_worker_level_and_events() {
        use super::*;
        use clap::Parser;

        let mut args = Cli::parse_from(["pi", "--offline", "--thinking", "off"]);
        let mut view = View::default();
        for (requested, effective) in [("high", "medium"), ("off", "off")] {
            let mut selected = view.prepare_live_choice(&args);
            selected.thinking = Some(requested.into());
            if requested == "high" {
                selected.model = "chat".into();
                selected
                    .selection_events
                    .push(pi_rs::LifecycleEvent::ModelSelect {
                        model: json!({"id":"chat"}),
                        previous_model: None,
                        source: pi_rs::ModelSelectSource::Cycle,
                    });
            }
            let id = uuid::Uuid::new_v4();
            view.live_model_choices.push_back(LiveModelChoice {
                id,
                selected,
                status: "Model: chat".into(),
                persist: None,
            });
            view.accept_model_choice(
                &json!({"id":id, "success":true, "data":{"thinking":effective,"reasoning":true}}),
                &mut args,
            );
            assert_eq!(
                view.accepted_model(&args).thinking.as_deref(),
                Some(effective)
            );
            if requested == "high" {
                assert!(matches!(
                    view.lines.last(),
                    Some(Entry::Status(status)) if status == "Switched to chat (thinking: medium)"
                ));
            }
        }
        assert!(view.finish_model_choice(&mut args));
        assert_eq!(args.thinking.as_deref(), Some("off"));
        assert!(matches!(
            args.selection_events.as_slice(),
            [
                pi_rs::LifecycleEvent::ThinkingLevelSelect { level: medium, previous_level: off },
                pi_rs::LifecycleEvent::ModelSelect { .. },
                pi_rs::LifecycleEvent::ThinkingLevelSelect { level, previous_level },
            ] if medium == "medium" && off == "off" && level == "off" && previous_level == "medium"
        ));
    }

    #[test]
    fn extension_controls_tool_expansion_without_opening_a_dialog() {
        use pi_rs::{UiRequest, UiResponse};
        use serde_json::json;

        let mut view = super::View::default();
        let id = uuid::Uuid::new_v4();
        let get = json!({"id": id, "method": "getToolsExpanded"});
        let request: UiRequest = serde_json::from_value(get.clone()).unwrap();
        assert!(request.needs_response());
        assert!(request.accepts_response(&UiResponse::Confirmed(false)));
        assert!(!request.accepts_response(&UiResponse::Text("false".into())));
        assert_eq!(
            view.ui_request(&get).unwrap(),
            Some((id, UiResponse::Confirmed(false)))
        );

        for expanded in [true, false] {
            view.regular.redraw = false;
            let set = json!({"id": id, "method": "setToolsExpanded", "expanded": expanded});
            let request: UiRequest = serde_json::from_value(set.clone()).unwrap();
            assert!(!request.needs_response());
            assert!(view.ui_request(&set).unwrap().is_none());
            assert!(view.regular.redraw);
            assert_eq!(
                view.ui_request(&get).unwrap(),
                Some((id, UiResponse::Confirmed(expanded)))
            );
            assert!(view.dialog().is_none());
        }
    }

    #[test]
    fn copilot_login_prompts_before_starting_device_authorization() {
        use super::{Cli, KeyCode, KeyEvent, KeyModifiers, Keys, LocalEditor, View};
        use clap::Parser;

        let mut args = Cli::parse_from(["pi", "--offline"]);
        let mut view = View::default();
        super::slash("/login github-copilot", &mut args, &mut view, None).unwrap();
        assert!(view.remote_task.is_none());
        let (editor, mut dialog) = view.local_editor.take().unwrap();
        assert!(matches!(editor, LocalEditor::CopilotEnterpriseDomain));
        assert!(matches!(
            dialog.input(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), &Keys::default()),
            Some(pi_rs::UiResponse::Text(value)) if value.is_empty()
        ));
    }

    #[test]
    fn extension_usage_updates_live_and_restored_footer_without_chat_rows() {
        use super::*;
        use clap::Parser;

        let mut args = Cli::parse_from(["pi", "--offline"]);
        let mut view = View::default();
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        session
            .append_user_with_images("question".into(), vec![], None)
            .unwrap();
        let parent = session.head();
        let usage = json!({"input":10,"output":20,"cacheRead":30,"cacheWrite":40,"totalTokens":100,
                           "cost":{"input":0.1,"output":0.2,"cacheRead":0.3,"cacheWrite":0.4,"total":1}});
        for (index, kind) in ["subagent", "cache_warm", "cache_warm"]
            .into_iter()
            .enumerate()
        {
            let record = session
                .append_usage(
                    serde_json::from_value(json!({
                        "kind":kind,"provider":"fixture","model":"child","usage":usage,
                    }))
                    .unwrap(),
                )
                .unwrap();
            view.receive_worker(json!({"type":"record","record":record}), &mut args);
            assert_eq!(view.tokens, (index as u64 + 1) * 100);
            assert_eq!(view.usage_cost, (index + 1) as f64);
            if kind == "subagent" {
                assert!(view.lines.is_empty());
            } else {
                assert!(matches!(view.lines.as_slice(),
                    [Entry::CacheWarm { cost: Some(cost), note: None }] if *cost == index as f64
                ));
            }
        }
        session.checkout(parent).unwrap();
        view.restore_session(&args, &session).unwrap();
        assert_eq!(view.tokens, 300);
        assert_eq!(view.usage_cost, 3.0);
        assert!(
            !view
                .lines
                .iter()
                .any(|entry| matches!(entry, Entry::CacheWarm { .. }))
        );

        let negative = session.append_usage(serde_json::from_value(json!({
            "kind":"subagent","provider":"fixture","model":"child",
            "usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,
                     "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":-1}}
        })).unwrap()).unwrap();
        view.receive_worker(json!({"type":"record","record":negative}), &mut args);
        assert_eq!(view.usage_cost, 3.0);
        assert_eq!(session.statistics().cost, None);
        view.restore_session(&args, &session).unwrap();
        assert_eq!(view.usage_cost, 3.0);
    }

    #[tokio::test]
    async fn usage_totals_include_billed_assistants_and_extensions_on_sibling_branches() {
        use super::*;
        use clap::Parser;
        use pi_rs::{ModelEvent, ModelMetadata, ResolvedModelIdentity, Usage};

        struct BilledModel;
        #[async_trait::async_trait]
        impl pi_rs::Model for BilledModel {
            async fn stream(&self, request: pi_rs::ModelRequest) -> Result<pi_rs::ModelStream> {
                let routed = request.model == "routed";
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Metadata(ModelMetadata {
                        resolved_model: (!routed).then(|| ResolvedModelIdentity {
                            provider: "fixture".into(),
                            model: request.model.clone(),
                        }),
                        replay_identity: routed.then(|| ResolvedModelIdentity {
                            provider: pi_rs::endpoint_replay_scope("llama.cpp", "http://fixture"),
                            model: request.model,
                        }),
                        cost_usd: json!(0.25).as_number().cloned(),
                        ..Default::default()
                    })),
                    Ok(ModelEvent::Text("answer".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: Some(Usage {input_tokens:4, output_tokens:6}),
                    }),
                ])))
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::parse_from(["pi", "--offline"]);
        args.session = directory.path().join("test.jsonl");
        let mut session = Session::open(&args.session).unwrap();
        let root = session.head();
        let registry = pi_rs::Registry::default();
        let mut view = View::default();
        let mut leaves = Vec::new();
        for (branch, provider, model) in [(1u64, "external", "child"), (2, "llama.cpp", "routed")] {
            if branch == 2 {
                session.checkout(root).unwrap();
                session.record_request_identity(provider, model).unwrap();
                view.restore_session(&args, &session).unwrap();
            }
            let agent = pi_rs::Agent {
                model: &BilledModel,
                model_name: if branch == 1 { "chat" } else { model },
                registry: &registry,
                system_prompt: "",
                limits: pi_rs::Limits::default(),
            };
            let (_sender, mut inputs) = tokio::sync::mpsc::channel(1);
            agent.run_with_events(
                &mut session, Some(format!("branch {branch}")), &mut inputs,
                &pi_rs::CancellationToken::new(), &mut |event| {
                    if let pi_rs::AgentEvent::Notification(pi_rs::Notification::Committed(record)) = event {
                        view.receive_worker(json!({"type":"record","record":record}), &mut args);
                    }
                },
            ).await.unwrap();
            let record = session.append_usage(serde_json::from_value(json!({
                "kind":"delegate","provider":provider,"model":model,"note":"accounting only",
                "usage":{"input":branch * 10,"output":branch * 20,"cacheRead":branch * 30,
                         "cacheWrite":branch * 40,"totalTokens":branch * 100,
                         "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":branch}}
            })).unwrap()).unwrap();
            leaves.push(record.id);
            view.receive_worker(json!({"type":"record","record":record}), &mut args);
            assert_eq!(view.tokens, if branch == 1 { 110 } else { 320 });
            assert_eq!(view.usage_cost, if branch == 1 { 1.25 } else { 3.5 });
        }

        let assert_session_totals = |view: &mut View, args: &mut Cli| {
            let rows = view.footer_lines(args, &Theme::system(), 100, 2, false);
            let footer: String = rows.into_iter().flat_map(|line| line.spans).map(|span| span.text).collect();
            assert!(footer.contains("320 tokens · $3.500"), "{footer}");
            let before = view.lines.len();
            slash("/session", args, view, None).unwrap();
            let Entry::Notice(summary) = &view.lines[before] else { panic!("missing session totals"); };
            let summary: Value = serde_json::from_str(summary).unwrap();
            assert_eq!(summary["input_tokens"], 248);
            assert_eq!(summary["output_tokens"], 72);
            assert_eq!(summary["cost"], 3.5);
            let Entry::Notice(breakdown) = &view.lines[before + 2] else { panic!("missing model totals"); };
            assert_eq!(serde_json::from_str::<Value>(breakdown).unwrap(), json!([
                {"key":"llama.cpp/routed","tokens":210,"cost":2.25},
                {"key":"external/child","tokens":100,"cost":1.0},
                {"key":"fixture/chat","tokens":10,"cost":0.25},
            ]));
        };
        assert_session_totals(&mut view, &mut args);
        let html = pi_rs_workbench::session_html::render(&session);
        assert!(html.contains("Input: 24 · Output: 46 · Cache read: 60 · Cache write: 80 · Cost: $2.250"), "{html}");
        assert!(html.contains("branch 2") && !html.contains("branch 1"));
        assert!(!html.contains("accounting only"));

        session.checkout(leaves[0]).unwrap();
        view.restore_session(&args, &session).unwrap();
        assert_session_totals(&mut view, &mut args);
        let html = pi_rs_workbench::session_html::render(&session);
        assert!(html.contains("Input: 14 · Output: 26 · Cache read: 30 · Cache write: 40 · Cost: $1.250"), "{html}");
        assert!(html.contains("branch 1") && !html.contains("branch 2"));
        drop(session);

        let mut resumed = View::default();
        resumed.restore(&args).unwrap();
        assert_session_totals(&mut resumed, &mut args);
    }

    #[cfg(unix)]
    #[test]
    fn regular_footer_keeps_the_model_prefix_at_25_columns_and_the_cost_when_it_fits() {
        use super::*;
        use clap::Parser;

        let mut args = Cli::parse_from(["pi", "--offline", "--tui-mode", "regular"]);
        args.provider = Provider::Ollama;
        args.thinking = None;
        let theme = Theme::parse(include_str!("../assets/themes/dark.json"), None).unwrap();
        let draw = |args: &Cli, width| {
            let mut view = View {
                tokens: 100,
                usage_cost: 0.250,
                ..View::default()
            };
            let mut output = Vec::new();
            view.draw_regular(args, &theme, false, &Keys::default(), (width, 16), || {
                &mut output
            })
            .unwrap();
            let output = String::from_utf8(output).unwrap();
            let plain = crate::ui::render::strip_shell_ansi(&output);
            plain.lines().last().unwrap().to_owned()
        };

        args.model = "fixture-model".into();
        assert_eq!(draw(&args, 25), "↑↓ 100 tokens · fixture-m");

        // The model and its thinking label occupy 70 cells, leaving exactly
        // 25 cells for the priced prefix and separator.
        args.model = "界".repeat(30);
        assert_eq!(
            draw(&args, 95),
            format!("↑↓ 100 tokens · $0.250 · {} · default", args.model)
        );
    }

    #[test]
    fn footer_preserves_codemode_billed_attempts_and_extension_compaction_on_resume() {
        use super::*;
        use clap::Parser;
        use pi_rs::{Invocation, ModelMetadata, Outcome, Record, ToolCall, Usage, UsageReport};

        let mut args = Cli::parse_from(["pi", "--offline"]);
        let mut records = Session::with_store(pi_rs::MemoryStore::default()).unwrap().records().to_vec();
        let mut view = View::default();
        let parent = uuid::Uuid::new_v4();
        let child = uuid::Uuid::new_v4();
        let invocation = |operation_id, name: &str| Invocation {
            operation_id,
            call: ToolCall { id: operation_id.to_string(), name: name.into(), arguments: "{}".into() },
        };
        for event in [
            pi_rs::Event::ModelFinished {
                request_id: uuid::Uuid::new_v4(),
                metadata: ModelMetadata { cost_usd: json!(0.25).as_number().cloned(), ..Default::default() },
                usage: UsageReport::Measured { usage: Usage { input_tokens:2, output_tokens:3 } },
                failure: None,
                partial: String::new(),
                reply: None,
            },
            pi_rs::Event::Assistant {
                content: String::new(),
                invocations: vec![invocation(parent, "codemode")],
                usage: None,
                request_id: None,
            },
            pi_rs::Event::ToolStarted { operation_id: parent, tool_execution: None },
            pi_rs::Event::ToolPlanned {
                invocation: invocation(child, super::super::operation_models::TOOL),
                parent_operation: parent,
            },
            pi_rs::Event::ToolStarted { operation_id: child, tool_execution: None },
            pi_rs::Event::ToolFinished {
                operation_id: child,
                outcome: Outcome::Structured {
                    data: json!({"usage":{"input":1,"output":3,"cacheRead":1,"cacheWrite":0,"totalTokens":9,
                                         "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0.125}}}),
                    attachments: Vec::new(),
                },
                states: Default::default(),
            },
            pi_rs::Event::ToolFinished {
                operation_id: parent,
                outcome: Outcome::Succeeded("done".into()),
                states: Default::default(),
            },
            pi_rs::Event::Compacted {
                summary: "extension summary".into(),
                system_prompt: None,
                retain_from: None,
                tokens_before: Some(100),
                states: Default::default(),
                usage: Some(Usage { input_tokens: 10, output_tokens: 2 }),
                usage_metadata: None,
            },
        ] {
            let last = records.last().unwrap();
            let record = Record {
                id: last.id + 1, parent: Some(last.id), version: last.version,
                timestamp: None, run_id: None, event,
            };
            view.receive_worker(json!({"type":"record","record":record}), &mut args);
            if matches!(record.event, pi_rs::Event::ModelFinished { .. }) {
                view.receive_worker(json!({"type":"record","record":record, "review_child_session":"child"}), &mut args);
            }
            records.push(record);
        }
        assert_eq!((view.tokens, view.usage_cost), (26, 0.375));
        let directory = tempfile::tempdir().unwrap();
        args.session = directory.path().join("native.jsonl");
        Session::from_records(records).unwrap().export_jsonl(&args.session).unwrap();
        view.restore(&args).unwrap();
        assert_eq!((view.tokens, view.usage_cost), (26, 0.375));

        let session = Session::snapshot(&args.session).unwrap();
        let summary = sessions::summary(&args.session, &session);
        assert_eq!(summary.operation_usage.as_ref().unwrap().total_tokens, 9);
        assert_eq!((summary.total_tokens, summary.cost), (26, 0.375));
    }

    #[test]
    fn cache_warming_notices_merge_imported_builtin_and_extension_usage_live_and_on_resume() {
        use super::*;
        use clap::Parser;
        use pi_rs::{ModelMetadata, Usage};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("upstream.jsonl");
        let mut args = Cli::parse_from(["pi", "--offline"]);
        args.session = directory.path().join("native.jsonl");
        let entries = [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"u","parentId":null,"message":{"role":"user","content":"hello"}}),
            json!({"type":"usage","id":"w","parentId":"u","kind":"cache_warm","provider":"fixture",
                   "model":"chat","note":"shared","usage":{"input":5,"output":1,"cacheRead":0,
                   "cacheWrite":0,"totalTokens":6,"cost":{"total":0.125}}}),
        ];
        std::fs::write(&path, entries.iter().map(|entry| format!("{entry}\n")).collect::<String>()).unwrap();
        super::super::session_import::read(&path).unwrap().export_jsonl(&args.session).unwrap();
        let mut session = Session::open(&args.session).unwrap();
        let mut view = View::default();
        let imported = session.records().iter().find(|record| {
            matches!(&record.event, pi_rs::Event::SourceEntry { entry, .. } if entry["id"] == "w")
        }).unwrap();
        view.receive_worker(json!({"type":"record","record":imported}), &mut args);
        assert!(!args.settings.notices().shows(NoticeKind::CacheWarming));
        view.regular.committed = view.lines.len();
        view.regular.redraw = false;

        let built_in = session.record_cache_warm_with_note(
            session.session_id(), session.head(),
            ModelMetadata { cost_usd: json!(0.25).as_number().cloned(), ..Default::default() },
            Usage { input_tokens: 5, output_tokens: 1 }, Some("shared".into()),
        ).unwrap().unwrap();
        view.receive_worker(json!({"type":"record","record":built_in}), &mut args);
        assert!(!view.regular.redraw);

        for (note, cost) in [("shared", 0.5), ("distinct", 0.25)] {
            let record = session.append_usage(serde_json::from_value(json!({
                "kind":"cache_warm","provider":"fixture","model":"chat","note":note,
                "usage":{"input":5,"output":1,"cacheRead":0,"cacheWrite":0,"totalTokens":6,
                         "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":cost}}
            })).unwrap()).unwrap();
            view.receive_worker(json!({"type":"record","record":record}), &mut args);
        }

        let assert_notices = |view: &View| {
            let warm: Vec<_> = view.lines.iter().filter_map(|entry| match entry {
                Entry::CacheWarm { cost, note } => Some((*cost, note.as_deref())),
                _ => None,
            }).collect();
            assert_eq!(warm, [(Some(0.875), Some("shared")), (Some(0.25), Some("distinct"))]);
        };
        assert_notices(&view);
        drop(session);
        view.restore(&args).unwrap();
        assert_notices(&view);
    }

    #[cfg(unix)]
    #[test]
    fn regular_cache_warming_notices_separate_known_and_unknown_costs_live_and_on_resume() {
        use super::*;
        use clap::Parser;
        use pi_rs::{ModelMetadata, Usage};

        let directory = tempfile::tempdir().unwrap();
        let settings = directory.path().join("settings.json");
        std::fs::write(
            &settings,
            r#"{"quietStartup":true,"notices":{"cacheWarming":true},"terminal":{"hyperlinks":false,"images":false}}"#,
        )
        .unwrap();
        let mut args = Cli::parse_from(["pi", "--offline", "--tui-mode", "regular"]);
        args.workspace = directory.path().to_owned();
        args.session = directory.path().join("native.jsonl");
        args.settings =
            crate::config::Settings::load_from_paths(&args.workspace, false, &settings).unwrap();

        let mut session = Session::open(&args.session).unwrap();
        let mut live = View::default();
        for cost in [None, None, Some(0.125), Some(0.25), None, Some(0.0)] {
            let metadata = ModelMetadata {
                cost_usd: cost.and_then(serde_json::Number::from_f64),
                ..ModelMetadata::default()
            };
            let record = session
                .record_cache_warm_with_note(
                    session.session_id(),
                    session.head(),
                    metadata,
                    Usage {
                        input_tokens: 5,
                        output_tokens: 1,
                    },
                    Some("shared".into()),
                )
                .unwrap()
                .unwrap();
            live.receive_worker(json!({"type":"record","record":record}), &mut args);
        }
        drop(session);

        let theme = Theme::parse(include_str!("../assets/themes/dark.json"), None).unwrap();
        let assert_rendered = |view: &mut View| {
            let mut output = Vec::new();
            view.draw_regular(&args, &theme, false, &Keys::default(), (31, 20), || {
                &mut output
            })
            .unwrap();
            let output = String::from_utf8(output).unwrap();
            let plain = crate::ui::render::strip_shell_ansi(&output);
            let rows: Vec<_> = plain.lines().collect();
            let notices: Vec<_> = rows
                .windows(2)
                .filter(|pair| pair[1].contains("Cache warmed"))
                .map(|pair| {
                    assert!(pair[0].trim().is_empty(), "{plain}");
                    pair[1]
                })
                .collect();
            assert_eq!(
                notices,
                [
                    " Cache warmed (shared)         ",
                    " Cache warmed (shared): $0.375 ",
                    " Cache warmed (shared)         ",
                    " Cache warmed (shared): $0.000 ",
                ],
                "{plain}"
            );
            let color_mode = ColorMode::resolve(args.settings.terminal_true_color());
            let dim = crossterm::style::SetForegroundColor(color_mode.encode(theme.color("dim")))
                .to_string();
            assert!(
                output
                    .lines()
                    .filter(|row| row.contains("Cache warmed"))
                    .all(|row| row.contains(&dim))
            );
        };
        assert_rendered(&mut live);

        let mut resumed = View::default();
        resumed.restore(&args).unwrap();
        assert_rendered(&mut resumed);
    }

    #[test]
    fn transcript_notice_settings_render_each_kind_independently() {
        use super::*;
        use clap::Parser;
        use pi_rs::{AssistantDiagnostic, ModelMetadata, Usage, UsageReport};

        let directory = tempfile::tempdir().unwrap();
        let user = directory.path().join("settings.json");
        let mut args = Cli::parse_from(["pi", "--offline"]);
        std::fs::write(&user, r#"{"showCacheMissNotices":true}"#).unwrap();
        args.settings =
            crate::config::Settings::load_from_paths(directory.path(), false, &user).unwrap();
        let mut view = View::default();
        let usage = Usage {
            input_tokens: 25_000,
            output_tokens: 1,
        };
        let request_id = uuid::Uuid::nil();
        let records = [
            pi_rs::Event::CacheWarm {
                metadata: ModelMetadata::default(),
                usage,
                note: Some("fixture warm".into()),
            },
            pi_rs::Event::ModelFinished {
                request_id,
                metadata: ModelMetadata {
                    diagnostics: AssistantDiagnostic::from_pi_diagnostics(&json!([{
                        "type":"anthropic_input_transformations", "timestamp":0,
                        "details":{"transformations":[{"type":"thinking_dropped"}]}
                    }])),
                    ..ModelMetadata::default()
                },
                usage: UsageReport::Measured { usage },
                failure: None,
                partial: String::new(),
                reply: None,
            },
            pi_rs::Event::Assistant {
                content: "fixture response".into(),
                invocations: vec![],
                usage: Some(usage),
                request_id: Some(request_id),
            },
            pi_rs::Event::Compacted {
                summary: "fixture summary".into(),
                system_prompt: None,
                retain_from: None,
                tokens_before: Some(25_000),
                states: Default::default(),
                usage: Some(Usage {
                    input_tokens: 10,
                    output_tokens: 2,
                }),
                usage_metadata: None,
            },
        ]
        .into_iter()
        .enumerate()
        .map(|(index, event)| pi_rs::Record {
            version: 1,
            id: (index + 1) as u64,
            parent: Some(index as u64),
            event,
            timestamp: None,
            run_id: None,
        });
        for record in records {
            view.receive_worker(json!({"type":"record","record":record}), &mut args);
        }
        let imported = pi_rs::Record {
            version: 1,
            id: 5,
            parent: Some(4),
            timestamp: None,
            run_id: None,
            event: pi_rs::Event::SourceEntry {
                format: "pi".into(),
                entry: json!({"type":"usage", "kind":"cache_warm", "note":"imported warm", "usage":{"input":2}}),
            },
        };
        view.observe_cache(&imported, &args);

        let cases = [
            (NoticeKind::CacheMisses, "25k tokens re-billed"),
            (NoticeKind::CacheWarming, "fixture warm"),
            (NoticeKind::CacheWarming, "imported warm"),
            (NoticeKind::CompactionCosts, "Compaction: 12 tokens billed"),
            (
                NoticeKind::ReasoningDrops,
                "Anthropic dropped 1 thinking block",
            ),
        ];
        let theme = Theme::system();
        for enabled in [
            None,
            Some(NoticeKind::CacheMisses),
            Some(NoticeKind::CacheWarming),
            Some(NoticeKind::CompactionCosts),
            Some(NoticeKind::ReasoningDrops),
        ] {
            let notices = enabled.map_or_else(|| json!({}), |kind| json!({(kind.key()):true}));
            std::fs::write(&user, json!({"notices":notices}).to_string()).unwrap();
            args.settings =
                crate::config::Settings::load_from_paths(directory.path(), false, &user).unwrap();
            let options = view.base_transcript_options(&args, false);
            let transcript = view
                .lines
                .iter()
                .flat_map(|entry| entry.render(&theme, 100, true, true, options))
                .flat_map(|line| line.spans)
                .map(|span| span.text)
                .collect::<Vec<_>>()
                .join(" ");
            for (kind, text) in cases {
                assert_eq!(
                    transcript.contains(text),
                    enabled == Some(kind),
                    "{text}: {transcript}"
                );
            }
        }
        assert_eq!(view.cache_stats.missed_tokens, 25_000);
    }

    #[test]
    fn cancelled_turn_partial_resets_reasoning_drop_baseline_live_and_on_restore() {
        use super::*;
        use clap::Parser;
        use pi_rs::{AssistantDiagnostic, Event, ModelFailure, ModelMetadata, UsageReport};

        let mut args = Cli::parse_from(["pi", "--offline"]);
        let mut initial = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        initial
            .append_user_with_images("question".into(), vec![], None)
            .unwrap();
        let answered = uuid::Uuid::new_v4();
        let aborted = uuid::Uuid::new_v4();
        let request = |id| Event::ModelRequested {
            model: "fixture".into(),
            messages: 1,
            tools: 0,
            max_output_tokens: 64,
            request_id: Some(id),
            context_head: None,
            context_sha256: None,
            context_transformed: None,
            context_configuration_sha256: None,
            tool_decision: None,
        };
        let diagnostics = AssistantDiagnostic::from_pi_diagnostics(&json!([{
            "type":"openai_input_transformations",
            "timestamp":17,
            "details":{"transformations":[{
                "type":"reasoning","id":"rs_prefix","action":"removed","reason":"prefix_mismatch"
            }]}
        }]));
        let events = [
            request(answered),
            Event::ModelFinished {
                request_id: answered,
                metadata: ModelMetadata {
                    diagnostics,
                    ..Default::default()
                },
                usage: UsageReport::Unconfirmed,
                failure: None,
                partial: String::new(),
                reply: None,
            },
            Event::Assistant {
                request_id: Some(answered),
                content: "answer".into(),
                invocations: vec![],
                usage: None,
            },
            request(aborted),
            Event::SourceEntry {
                format: "pi-rs:aborted-turn-partial".into(),
                entry: json!({"requestId":aborted}),
            },
            Event::ModelFinished {
                request_id: aborted,
                metadata: ModelMetadata::default(),
                usage: UsageReport::Unconfirmed,
                failure: Some(ModelFailure::Cancelled),
                partial: "partial answer".into(),
                reply: None,
            },
        ];
        let mut records = initial.records().to_vec();
        let mut live = View::default();
        for event in events {
            let parent = records.last().unwrap();
            let record = pi_rs::Record {
                version: parent.version,
                id: parent.id + 1,
                parent: Some(parent.id),
                event,
                timestamp: None,
                run_id: None,
            };
            live.receive_worker(json!({"type":"record","record":record}), &mut args);
            records.push(record);
        }
        assert!(live.previous_reasoning_drop.is_none());

        let complete = Session::from_records(records.clone()).unwrap();
        let mut reopened = View::default();
        reopened.restore_session(&args, &complete).unwrap();
        assert!(reopened.previous_reasoning_drop.is_none());

        // Cancelling without a displayable partial leaves the preceding reply as the baseline.
        let Event::ModelFinished { partial, .. } = &mut records.last_mut().unwrap().event else {
            unreachable!("last record is the cancelled completion");
        };
        partial.clear();
        reopened
            .restore_session(&args, &Session::from_records(records).unwrap())
            .unwrap();
        assert!(matches!(
            reopened.previous_reasoning_drop,
            Some((ReasoningDropKind::OpenAi, 1))
        ));
    }

    #[test]
    fn openai_reasoning_drop_notices_follow_the_previous_assistant_type() {
        use super::*;
        use clap::Parser;
        use pi_rs::{AssistantDiagnostic, ModelMetadata, UsageReport};

        let directory = tempfile::tempdir().unwrap();
        let settings = directory.path().join("settings.json");
        let mut args = Cli::parse_from(["pi", "--offline"]);
        let set_enabled = |args: &mut Cli, enabled| {
            std::fs::write(
                &settings,
                json!({"notices":{"reasoningDrops":enabled}}).to_string(),
            )
            .unwrap();
            args.settings =
                crate::config::Settings::load_from_paths(directory.path(), false, &settings)
                    .unwrap();
        };
        let prefix = json!({"type":"reasoning","id":"rs_prefix","action":"removed","reason":"prefix_mismatch"});
        let organization = json!({"type":"reasoning","id":"rs_org","action":"removed","reason":"organization_mismatch"});
        let openai = |transformations: Value| json!([{"type":"openai_input_transformations","timestamp":17,"details":{"transformations":transformations}}]);
        let mut next_record = 10;
        let mut receive = |view: &mut View, args: &mut Cli, diagnostics: Value| {
            let request_id = uuid::Uuid::new_v4();
            let events = [
                pi_rs::Event::ModelFinished {
                    request_id,
                    metadata: ModelMetadata {
                        diagnostics: AssistantDiagnostic::from_pi_diagnostics(&diagnostics),
                        ..Default::default()
                    },
                    usage: UsageReport::Unconfirmed,
                    failure: None,
                    partial: String::new(),
                    reply: None,
                },
                pi_rs::Event::Assistant {
                    request_id: Some(request_id),
                    content: "answer".into(),
                    invocations: vec![],
                    usage: None,
                },
            ];
            for event in events {
                let record = pi_rs::Record {
                    version: 2,
                    id: next_record,
                    parent: Some(next_record - 1),
                    event,
                    timestamp: None,
                    run_id: None,
                };
                next_record += 1;
                view.receive_worker(json!({"type":"record","record":record}), args);
            }
        };
        let notices = |view: &View| {
            view.lines
                .iter()
                .filter_map(|entry| match entry {
                    Entry::TranscriptNotice {
                        kind: NoticeKind::ReasoningDrops,
                        text,
                    } => Some(text.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        let single = "OpenAI dropped 1 reasoning item: prefix_mismatch (details in session)";
        let multiple = "OpenAI dropped 3 reasoning items: prefix_mismatch, organization_mismatch (details in session)";
        let mut view = View::default();
        set_enabled(&mut args, false);
        receive(&mut view, &mut args, openai(json!([prefix])));
        assert!(notices(&view).is_empty());
        set_enabled(&mut args, true);
        receive(&mut view, &mut args, openai(json!([prefix])));
        assert!(notices(&view).is_empty());
        receive(
            &mut view,
            &mut args,
            json!([{
                "type":"anthropic_input_transformations", "timestamp":18,
                "details":{"transformations":vec![json!({"type":"thinking_dropped","reason":"prefix_binding_mismatch"});4]}
            }]),
        );
        receive(&mut view, &mut args, openai(json!([prefix])));
        receive(
            &mut view,
            &mut args,
            openai(json!([prefix, organization, prefix])),
        );
        receive(&mut view, &mut args, openai(json!([prefix, organization])));
        receive(&mut view, &mut args, openai(json!([prefix, organization])));
        receive(&mut view, &mut args, json!([]));
        receive(&mut view, &mut args, openai(json!([prefix])));
        assert_eq!(
            notices(&view),
            [
                "Anthropic dropped 4 thinking blocks: prefix_binding_mismatch (details in session)",
                single,
                multiple,
                single,
            ]
        );

        let diagnostics = openai(json!([prefix, organization]));
        let pi_path = directory.path().join("pi.jsonl");
        std::fs::write(&pi_path, format!("{}\n{}\n", json!({"type":"session","version":3}),
            json!({"type":"message","id":"a","parentId":null,"message":{
                "role":"assistant","provider":"openai","api":"openai-responses","model":"gpt-6.2-sol",
                "content":[{"type":"text","text":"answer"}],"diagnostics":diagnostics
            }}))).unwrap();
        let imported = crate::session_import::read(&pi_path).unwrap();
        let native_path = directory.path().join("native.jsonl");
        imported.export_jsonl(&native_path).unwrap();
        let reopened = Session::open(&native_path).unwrap();
        let context = reopened.model_conversation_at(reopened.head()).unwrap();
        assert!(!json!(context).to_string().contains("rs_prefix"));
        let share = crate::rpc_entries::Entries::new(&reopened)
            .write_share_branch(&reopened, directory.path())
            .unwrap();
        std::fs::write(&pi_path, share).unwrap();
        let reimported = crate::session_import::read(&pi_path).unwrap();
        let (messages, _) = crate::rpc_messages::snapshot(&reimported);
        assert_eq!(messages[0]["diagnostics"], diagnostics);
        view.restore_session(&args, &reopened).unwrap();
        assert!(notices(&view).is_empty());
        receive(&mut view, &mut args, openai(json!([prefix, organization])));
        assert!(notices(&view).is_empty());
        receive(
            &mut view,
            &mut args,
            openai(json!([prefix, organization, prefix])),
        );
        assert_eq!(notices(&view), [multiple]);
    }

    #[test]
    fn subscription_warning_respects_settings_and_only_appears_once() {
        use clap::Parser;

        let mut args = super::Cli::parse_from(["pi"]);
        args.provider = super::Provider::Anthropic;
        args.model = "claude-sonnet-4-6".into();
        args.endpoint = args.provider.default_endpoint().into();
        args.settings = super::super::config::Settings::default();
        args.model_keys = super::super::model_auth::Keys::parse(&serde_json::json!({
            "anthropic": {"type": "api_key", "key": "sk-ant-api-fixture"}
        }));
        let mut view = super::View::default();
        view.maybe_warn_about_anthropic_subscription(&args);
        assert!(view.lines.is_empty());

        args.model_keys = super::super::model_auth::Keys::parse(&serde_json::json!({
            "anthropic": {"type": "oauth", "access": "sk-ant-oat-fixture", "refresh": "fixture", "expires": 123}
        }));
        view.maybe_warn_about_anthropic_subscription(&args);
        view.maybe_warn_about_anthropic_subscription(&args);
        assert!(matches!(&view.lines[..], [super::Entry::Warning(text)]
            if text.contains("paid extra usage") && !text.contains("sk-ant-oat")));

        let workspace = tempfile::tempdir().unwrap();
        let settings_dir = workspace.path().join(".pi");
        std::fs::create_dir_all(&settings_dir).unwrap();
        std::fs::write(
            settings_dir.join("settings.json"),
            r#"{"warnings":{"anthropicExtraUsage":false}}"#,
        )
        .unwrap();
        args.settings = super::super::config::Settings::load(workspace.path(), true).unwrap();
        let mut view = super::View::default();
        view.maybe_warn_about_anthropic_subscription(&args);
        assert!(view.lines.is_empty());
    }

    #[test]
    fn cloudflare_login_preserves_key_entry_for_fixed_routes() {
        use clap::Parser;
        let mut args = Cli::try_parse_from(["pi", "--offline"]).unwrap();
        for id in ["cloudflare-workers-ai", "cloudflare-ai-gateway"] {
            let provider = super::super::Provider::named(id).unwrap();
            assert!(uses_cloudflare_login(&provider, &args));
        }
        args.model_profiles =
            super::super::model_profiles::Profiles::parse(&serde_json::json!({"providers":{
                "cloudflare-workers-ai":{"baseUrl":"http://127.0.0.1:31415/v1"},
                "cloudflare-ai-gateway":{"baseUrl":"http://127.0.0.1:31416/v1"},
            }}))
            .unwrap();
        for id in ["cloudflare-workers-ai", "cloudflare-ai-gateway"] {
            let provider = super::super::Provider::named(id).unwrap();
            assert!(!uses_cloudflare_login(&provider, &args));
        }
        args.model_profiles = super::super::model_profiles::Profiles::parse(
            &serde_json::json!({"providers":{
                "cloudflare-workers-ai":{"baseUrl":"https://api.cloudflare.com/client/v4/accounts/fixture/ai/v1"},
                "cloudflare-ai-gateway":{"baseUrl":"https://gateway.ai.cloudflare.com/v1/fixture/gateway/compat"},
            }}),
        ).unwrap();
        for id in ["cloudflare-workers-ai", "cloudflare-ai-gateway"] {
            let provider = super::super::Provider::named(id).unwrap();
            assert!(!uses_cloudflare_login(&provider, &args));
        }
        args.model_profiles = super::super::model_profiles::Profiles::parse_with_cloudflare_routes(
            &serde_json::json!({}),
            Some("storedworker"),
            super::super::cloudflare_gateway::Route::new("storedaccount", "storedgateway"),
        )
        .unwrap();
        for id in ["cloudflare-workers-ai", "cloudflare-ai-gateway"] {
            let provider = super::super::Provider::named(id).unwrap();
            assert!(!args.model_profiles.endpoint(&provider).is_empty());
            assert!(uses_cloudflare_login(&provider, &args));
        }
    }

    #[cfg(unix)]
    #[test]
    fn signal_listener_survives_interrupt_during_editor() {
        use std::sync::atomic::Ordering;
        use std::time::{Duration, Instant};
        const CHILD: &str = "PI_RS_EDITOR_SIGNAL_REARM_TEST";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "interactive::tests::signal_listener_survives_interrupt_during_editor",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        super::EXTERNAL_EDITOR_ACTIVE.store(true, Ordering::SeqCst);
        super::TERMINAL_SIGNAL_READER_PAUSED.store(true, Ordering::SeqCst);
        super::install_terminal_signal(std::sync::Arc::new(tokio::sync::Notify::new())).unwrap();
        unsafe {
            libc::kill(libc::getpid(), libc::SIGINT);
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while super::TERMINAL_SIGNAL_DELIVERIES.load(Ordering::SeqCst) < 1 {
            assert!(Instant::now() < deadline, "editor signal was not received");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!crate::process::TERMINAL_INTERRUPTED.load(Ordering::SeqCst));
        super::EXTERNAL_EDITOR_ACTIVE.store(false, Ordering::SeqCst);
        super::TERMINAL_SIGNAL_READER_PAUSED.store(false, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !crate::process::TERMINAL_INTERRUPTED.load(Ordering::SeqCst),
            "editor SIGINT was processed after the editor closed"
        );
        unsafe {
            libc::kill(libc::getpid(), libc::SIGINT);
        }
        while !crate::process::TERMINAL_INTERRUPTED.load(Ordering::SeqCst) {
            assert!(
                Instant::now() < deadline,
                "signal listener did not survive editor interrupt"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[cfg(windows)]
    #[test]
    fn console_signal_uses_editor_state_at_delivery() {
        use std::sync::atomic::Ordering;
        const CHILD: &str = "PI_RS_EDITOR_CONSOLE_SIGNAL_TEST";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "interactive::tests::console_signal_uses_editor_state_at_delivery",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        super::EXTERNAL_EDITOR_ACTIVE.store(true, Ordering::SeqCst);
        assert_eq!(
            unsafe {
                super::terminal_console_signal(windows_sys::Win32::System::Console::CTRL_C_EVENT)
            },
            1
        );
        super::EXTERNAL_EDITOR_ACTIVE.store(false, Ordering::SeqCst);
        assert!(!crate::process::TERMINAL_INTERRUPTED.load(Ordering::SeqCst));
        assert_eq!(
            unsafe {
                super::terminal_console_signal(windows_sys::Win32::System::Console::CTRL_C_EVENT)
            },
            1
        );
        assert!(crate::process::TERMINAL_INTERRUPTED.load(Ordering::SeqCst));
    }

    #[cfg(unix)]
    #[test]
    fn inherited_editor_follows_shell_job_control() {
        inherited_editor_shell_case(false);
    }

    #[cfg(unix)]
    #[test]
    fn inherited_editor_follows_wrapped_shell_job_control() {
        inherited_editor_shell_case(true);
    }

    #[cfg(unix)]
    fn wait_for_editor_job_stop(
        deadline: std::time::Instant,
        mut read_jobs: impl FnMut(std::time::Instant) -> String,
    ) -> std::result::Result<(), String> {
        let mut last_jobs = String::new();
        while std::time::Instant::now() < deadline {
            let jobs = read_jobs(deadline);
            if !jobs.contains("PI_TEST_PROMPT> ") {
                break;
            }
            if jobs.lines().any(|line| {
                line.trim_start().strip_prefix("[1]").is_some_and(|state| {
                    state
                        .trim_start_matches(['+', '-'])
                        .split_whitespace()
                        .next()
                        == Some("Stopped")
                })
            }) {
                return Ok(());
            }
            last_jobs = jobs;
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        Err(last_jobs)
    }

    #[cfg(unix)]
    #[test]
    fn inherited_editor_timeout_keeps_the_last_complete_jobs_response() {
        use std::time::{Duration, Instant};

        let running = "jobs %1\r\n[1]+  Running  editor\r\nPI_TEST_PROMPT> ";
        for incomplete in ["", "jobs %1\r\n[1]+  Stopped  editor\r\n"] {
            let mut responses = [running, incomplete].into_iter();
            let result = wait_for_editor_job_stop(Instant::now() + Duration::from_secs(5), |_| {
                responses.next().unwrap().to_owned()
            });
            assert_eq!(result, Err(running.to_owned()));
            assert!(responses.next().is_none());
        }
    }

    #[cfg(unix)]
    fn inherited_editor_shell_case(wrapped: bool) {
        use std::io::{Read, Write};
        use std::os::fd::{AsRawFd, FromRawFd};
        use std::os::unix::{fs::PermissionsExt, process::CommandExt};
        use std::process::Stdio;
        use std::time::{Duration, Instant};
        let name = if wrapped {
            "interactive::tests::inherited_editor_follows_wrapped_shell_job_control"
        } else {
            "interactive::tests::inherited_editor_follows_shell_job_control"
        };
        const CHILD: &str = "PI_RS_INHERITED_EDITOR_SHELL";
        if let Some(program) = std::env::var_os(CHILD) {
            let mut editor = super::RunningExternalEditor::start(
                program.to_str().unwrap(),
                "draft",
                super::ExternalEditorTarget::Main,
            )
            .unwrap();
            assert_eq!(
                unsafe { libc::getpgid(editor.child.id() as libc::pid_t) },
                unsafe { libc::getpgrp() }
            );
            while editor.poll().unwrap().is_none() {
                std::thread::sleep(Duration::from_millis(5));
            }
            drop(editor);
            println!("RUNNER_FINISHED");
            return;
        }
        let directory = tempfile::tempdir().unwrap();
        let program = directory.path().join("editor");
        std::fs::write(&program, "#!/bin/sh\nprintf 'EDITOR_READY\\n'\ntrap 'printf x >> \"${0}.signals\"' CONT\nwhile :; do IFS= read -r line; [ \"$line\" = finish ] && break; done\nprintf done > \"$1\"\n").unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let (mut master, mut slave) = (-1, -1);
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master,
                    &mut slave,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                )
            },
            0
        );
        let mut master = unsafe { std::fs::File::from_raw_fd(master) };
        let slave = unsafe { std::fs::File::from_raw_fd(slave) };
        let mut command = std::process::Command::new("/bin/bash");
        command
            .args(["--noprofile", "--norc", "-i"])
            .env("PS1", "PI_TEST_PROMPT> ")
            .env("TERM", "dumb")
            .env("LC_ALL", "C")
            .env("HISTFILE", "/dev/null")
            .env(CHILD, &program)
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave));
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as libc::c_ulong, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut shell = command.spawn().unwrap();
        unsafe {
            libc::fcntl(master.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK);
        }
        fn read_until(master: &mut std::fs::File, expected: &str, deadline: Instant) -> String {
            let mut output = Vec::new();
            while Instant::now() < deadline {
                let mut bytes = [0; 2048];
                if let Ok(n) = master.read(&mut bytes) {
                    output.extend_from_slice(&bytes[..n]);
                }
                if output
                    .windows(expected.len())
                    .any(|part| part == expected.as_bytes())
                {
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            String::from_utf8_lossy(&output).into_owned()
        }
        fn wait_for(master: &mut std::fs::File, expected: &str) -> String {
            let output = read_until(master, expected, Instant::now() + Duration::from_secs(10));
            assert!(
                output.contains(expected),
                "waiting for {expected}: {output}"
            );
            output
        }
        wait_for(&mut master, "PI_TEST_PROMPT> ");
        let invocation = format!(
            "{} --exact {} --nocapture",
            shell_words::quote(&std::env::current_exe().unwrap().to_string_lossy()),
            name
        );
        if wrapped {
            writeln!(master, "sh -c {}", shell_words::quote(&invocation)).unwrap();
        } else {
            writeln!(master, "{invocation}").unwrap();
        }
        wait_for(&mut master, "EDITOR_READY");
        master.write_all(&[26]).unwrap();
        let stopped = wait_for(&mut master, "PI_TEST_PROMPT> ");
        assert!(stopped.contains("Stopped"), "{stopped}");
        for count in 1..=2 {
            master.write_all(b"bg\n").unwrap();
            wait_for(&mut master, "PI_TEST_PROMPT> ");
            let deadline = Instant::now() + Duration::from_secs(5);
            while std::fs::read(program.with_extension("signals")).map_or(0, |v| v.len()) < count {
                assert!(
                    Instant::now() < deadline,
                    "editor did not resume after bg {count}"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            // The SIGCONT trap runs before the editor's next background read can stop the job.
            let stopped =
                wait_for_editor_job_stop(Instant::now() + Duration::from_secs(5), |deadline| {
                    master.write_all(b"jobs %1\n").unwrap();
                    read_until(&mut master, "PI_TEST_PROMPT> ", deadline)
                });
            stopped.unwrap_or_else(|jobs| {
                panic!("job %1 did not stop after bg {count}; last jobs output:\n{jobs}")
            });
        }
        master.write_all(b"fg\n").unwrap();
        std::thread::sleep(Duration::from_millis(150));
        master.write_all(b"finish\n").unwrap();
        let finished = wait_for(&mut master, "PI_TEST_PROMPT> ");
        assert!(finished.contains("RUNNER_FINISHED"), "{finished}");
        master.write_all(b"exit\n").unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let mut bytes = [0; 1024];
            let _ = master.read(&mut bytes);
            if let Some(status) = shell.try_wait().unwrap() {
                assert!(status.success());
                break;
            }
            if Instant::now() >= deadline {
                let _ = shell.kill();
                let _ = shell.wait();
                panic!("interactive shell did not exit");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[cfg(unix)]
    #[test]
    fn inherited_editor_orphan_group_ignores_terminal_stop() {
        use std::io::{Read, Write};
        use std::os::fd::{AsRawFd, FromRawFd};
        use std::os::unix::{fs::PermissionsExt, process::CommandExt};
        use std::process::Stdio;
        const CHILD: &str = "PI_RS_INHERITED_EDITOR_ORPHAN";
        if let Some(program) = std::env::var_os(CHILD) {
            let mut editor = super::RunningExternalEditor::start(
                program.to_str().unwrap(),
                "draft",
                super::ExternalEditorTarget::Main,
            )
            .unwrap();
            assert_eq!(
                unsafe { libc::getpgid(editor.child.id() as libc::pid_t) },
                unsafe { libc::getpgrp() }
            );
            while editor.poll().unwrap().is_none() {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            drop(editor);
            println!("RUNNER_FINISHED");
            return;
        }
        let directory = tempfile::tempdir().unwrap();
        let program = directory.path().join("editor");
        std::fs::write(&program, "#!/bin/sh\ntrap '' TSTP\nprintf 'EDITOR_READY\\n'\nIFS= read -r line\nprintf done > \"$1\"\n").unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut master = -1;
        let mut slave = -1;
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master,
                    &mut slave,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                )
            },
            0
        );
        let mut master = unsafe { std::fs::File::from_raw_fd(master) };
        let slave = unsafe { std::fs::File::from_raw_fd(slave) };
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "interactive::tests::inherited_editor_orphan_group_ignores_terminal_stop",
                "--nocapture",
            ])
            .env(CHILD, &program)
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave));
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as libc::c_ulong, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = command.spawn().unwrap();
        unsafe {
            libc::fcntl(master.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK);
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut output = Vec::new();
        let mut sent = false;
        let status = loop {
            let mut bytes = [0; 1024];
            if let Ok(n) = master.read(&mut bytes) {
                output.extend_from_slice(&bytes[..n]);
            }
            if !sent
                && output
                    .windows(b"EDITOR_READY".len())
                    .any(|part| part == b"EDITOR_READY")
            {
                master.write_all(&[26]).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(100));
                master.write_all(b"finish\n").unwrap();
                sent = true;
            }
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if std::time::Instant::now() >= deadline {
                // The child is the unreaped session/group leader, so its PID
                // remains reserved while cleaning up its editor on timeout.
                unsafe { libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL) };
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "orphan editor test timed out: {}",
                    String::from_utf8_lossy(&output)
                );
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        let mut bytes = [0; 1024];
        if let Ok(n) = master.read(&mut bytes) {
            output.extend_from_slice(&bytes[..n]);
        }
        assert!(
            sent && status.success(),
            "{}",
            String::from_utf8_lossy(&output)
        );
        assert!(String::from_utf8_lossy(&output).contains("RUNNER_FINISHED"));
    }

    #[cfg(unix)]
    #[test]
    fn foreground_editor_receives_interrupt_without_killing_parent() {
        use std::io::{Read, Write};
        use std::os::fd::{AsRawFd, FromRawFd};
        use std::os::unix::{fs::PermissionsExt, process::CommandExt};
        use std::process::Stdio;
        const CHILD: &str = "PI_RS_FOREGROUND_EDITOR_TEST";
        if let Some(program) = std::env::var_os(CHILD) {
            let mut baseline: libc::termios = unsafe { std::mem::zeroed() };
            assert_eq!(unsafe { libc::tcgetattr(0, &mut baseline) }, 0);
            super::EXTERNAL_EDITOR_ACTIVE.store(true, std::sync::atomic::Ordering::SeqCst);
            super::install_terminal_signal(std::sync::Arc::new(tokio::sync::Notify::new()))
                .unwrap();
            let mut editor = super::RunningExternalEditor::start(
                program.to_str().unwrap(),
                "draft",
                super::ExternalEditorTarget::Main,
            )
            .unwrap();
            assert_eq!(
                unsafe { libc::getpgid(editor.child.id() as libc::pid_t) },
                unsafe { libc::getpgrp() }
            );
            let status = editor.child.wait().unwrap();
            assert!(!status.success());
            drop(editor);
            let mut restored: libc::termios = unsafe { std::mem::zeroed() };
            assert_eq!(unsafe { libc::tcgetattr(0, &mut restored) }, 0);
            assert_eq!(
                restored.c_lflag & (libc::ECHO | libc::ICANON),
                baseline.c_lflag & (libc::ECHO | libc::ICANON)
            );
            println!("PARENT_SURVIVED");
            return;
        }
        let directory = tempfile::tempdir().unwrap();
        let program = directory.path().join("editor");
        std::fs::write(
            &program,
            "#!/bin/sh\nstty -echo -icanon\ntrap 'exit 130' INT\nprintf 'EDITOR_READY\\n'\nwhile :; do sleep 1; done\n",
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut master = -1;
        let mut slave = -1;
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master,
                    &mut slave,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                )
            },
            0
        );
        let mut master = unsafe { std::fs::File::from_raw_fd(master) };
        let slave = unsafe { std::fs::File::from_raw_fd(slave) };
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "interactive::tests::foreground_editor_receives_interrupt_without_killing_parent",
                "--nocapture",
            ])
            .env(CHILD, &program)
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave));
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as libc::c_ulong, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = command.spawn().unwrap();
        unsafe {
            libc::fcntl(master.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK);
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut output = Vec::new();
        let mut sent = false;
        let status = loop {
            let mut bytes = [0; 1024];
            if let Ok(n) = master.read(&mut bytes) {
                output.extend_from_slice(&bytes[..n]);
            }
            if !sent
                && output
                    .windows(b"EDITOR_READY".len())
                    .any(|part| part == b"EDITOR_READY")
            {
                master.write_all(&[3]).unwrap();
                sent = true;
            }
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if std::time::Instant::now() >= deadline {
                // The child is the unreaped session/group leader, so its PID
                // remains reserved while cleaning up its editor on timeout.
                unsafe { libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL) };
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "editor test timed out: {}",
                    String::from_utf8_lossy(&output)
                );
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        let mut bytes = [0; 1024];
        if let Ok(n) = master.read(&mut bytes) {
            output.extend_from_slice(&bytes[..n]);
        }
        assert!(
            sent && status.success(),
            "{}",
            String::from_utf8_lossy(&output)
        );
        assert!(String::from_utf8_lossy(&output).contains("PARENT_SURVIVED"));
    }
    #[cfg(unix)]
    #[test]
    fn running_external_editor_is_cancelled_only_by_its_request() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let program = directory.path().join("editor");
        std::fs::write(
            &program,
            "#!/bin/sh\nprintf started > \"$1\"\nexec sleep 30\n",
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let id = uuid::Uuid::new_v4();
        let mut editor = super::RunningExternalEditor::start_with_terminal(
            program.to_str().unwrap(),
            "draft",
            super::ExternalEditorTarget::Extension(id),
            None,
        )
        .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::fs::read(editor.file.path()).unwrap() != b"started" {
            assert!(std::time::Instant::now() < deadline, "editor did not start");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(!editor.cancelled_by(
            &serde_json::json!({"type":"extension_ui_cancelled", "id":uuid::Uuid::new_v4()})
        ));
        assert!(editor.child.try_wait().unwrap().is_none());
        assert!(
            editor.cancelled_by(&serde_json::json!({"type":"extension_ui_cancelled", "id":id}))
        );
        let started = std::time::Instant::now();
        editor.cancel();
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert!(editor.child.try_wait().unwrap().is_some());
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn suspended_extension_editor_returns_to_dialog() {
        let mut editor = super::RunningExternalEditor::start_with_terminal(
            "/bin/sh -c 'kill -STOP $$'",
            "draft",
            super::ExternalEditorTarget::Extension(uuid::Uuid::new_v4()),
            None,
        )
        .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let error = loop {
            match editor.poll() {
                Err(error) => break error,
                Ok(None) => {}
                Ok(Some(status)) => panic!("editor exited before stopping: {status}"),
            }
            assert!(std::time::Instant::now() < deadline, "editor did not stop");
            std::thread::sleep(std::time::Duration::from_millis(5));
        };
        assert!(error.to_string().contains("External editor suspended"));
        assert_eq!(std::fs::read(editor.file.path()).unwrap(), b"draft");
    }

    #[cfg(unix)]
    #[test]
    fn worker_exit_cancels_only_extension_editor_and_removes_tempfile() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let program = directory.path().join("editor");
        std::fs::write(&program, "#!/bin/sh\nexec sleep 30\n").unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let id = uuid::Uuid::new_v4();
        let editor = super::RunningExternalEditor::start_with_terminal(
            program.to_str().unwrap(),
            "draft",
            super::ExternalEditorTarget::Extension(id),
            None,
        )
        .unwrap();
        let pid = editor.child.id() as libc::pid_t;
        let path = editor.file.path().to_owned();
        let mut running = Some(editor);
        super::cancel_running_extension_editor(
            &mut running,
            Some(&json!({"type":"extension_ui_cancelled", "id":uuid::Uuid::new_v4()})),
        );
        assert!(!running.as_ref().unwrap().cancelled);
        super::cancel_running_extension_editor(&mut running, None);
        assert!(running.as_ref().unwrap().cancelled);
        assert!(running.as_mut().unwrap().poll().unwrap().is_some());
        drop(running.take());
        assert!(!path.exists());
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );

        let main = super::RunningExternalEditor::start(
            program.to_str().unwrap(),
            "draft",
            super::ExternalEditorTarget::Main,
        )
        .unwrap();
        let mut running = Some(main);
        super::cancel_running_extension_editor(&mut running, None);
        assert!(!running.as_ref().unwrap().cancelled);
    }

    #[test]
    fn external_editor_dialog_cancellation_removes_only_correlated_request() {
        let id = uuid::Uuid::new_v4();
        let next = uuid::Uuid::new_v4();
        let mut view = super::View::default();
        view.ui_request(&json!({"type":"extension_ui_request","id":id,"method":"editor","title":"Edit","prefill":"original"})).unwrap();
        view.ui_request(
            &json!({"type":"extension_ui_request","id":next,"method":"editor","title":"Next"}),
        )
        .unwrap();
        view.dialog_mut().unwrap().external_edit(|draft| {
            draft.replace("edited".into());
            Ok(())
        });
        view.cancel_extension_dialog(&json!(id));
        assert_eq!(view.dialogs.len(), 1);
        assert_eq!(view.dialogs.front().unwrap().id, next);
    }

    #[cfg(unix)]
    #[test]
    fn external_editor_round_trip_from_extension_dialog() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("editor");
        std::fs::write(
            &program,
            "#!/bin/sh\nprintf '\\357\\273\\277dialog\\n' > \"$1\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut dialog = super::super::ui::dialog::Dialog::new(
            uuid::Uuid::new_v4(),
            pi_rs::UiRequest::Editor {
                title: "Edit".into(),
                initial_value: Some("initial".into()),
                timeout: None,
            },
        );
        dialog
            .external_edit(|editor| super::run_external_editor(program.to_str().unwrap(), editor));
        std::fs::write(&program, "#!/bin/sh\nprintf bad > \"$1\"\nexit 1\n").unwrap();
        dialog
            .external_edit(|editor| super::run_external_editor(program.to_str().unwrap(), editor));
        let keys = super::Keys::default();
        assert_eq!(
            dialog.input(
                KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL),
                &keys
            ),
            Some(pi_rs::UiResponse::Text("dialog".into()))
        );
        assert_eq!(
            dialog.input(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE), &keys),
            Some(pi_rs::UiResponse::Cancelled)
        );
    }

    #[test]
    fn read_image_model_warning_renders_when_collapsed_or_expanded() {
        use super::{Theme, View, json};
        let operation_id = uuid::Uuid::new_v4();
        let mut view = View::default();
        view.add_tool(
            &pi_rs::Invocation {
                operation_id,
                call: pi_rs::ToolCall {
                    id: "fixture".into(),
                    name: "read".into(),
                    arguments: r#"{"path":"image.png"}"#.into(),
                },
            },
            None,
        );
        view.finish_tool(
            &operation_id.to_string(),
            &pi_rs::Outcome::StructuredWithDetails {
                attachments: vec![],
                data: json!({"content":[{"type":"text", "text":"Read image file [image/png]"}]}),
                details: json!({"imageUnsupportedByModel":"text-only"}),
            },
            None,
        );
        let theme = Theme::system();
        let entry = view.lines.last().unwrap();
        for expanded in [false, true] {
            let lines = entry.render(&theme, 96, expanded, true, Default::default());
            assert!(lines.iter().flat_map(|line| &line.spans).any(|span| {
                span.text == "[text-only does not support images; it saw a placeholder instead]"
                    && span.color == theme.color("warning")
            }));
            assert_eq!(
                lines
                    .iter()
                    .flat_map(|line| &line.spans)
                    .any(|span| span.text.contains("Read image file")),
                expanded
            );
        }
    }

    #[test]
    fn restored_unattributed_result_renders_image_parts_when_graphics_enabled() {
        use super::*;
        use base64::Engine;
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let image = image::DynamicImage::ImageRgba8(image::RgbaImage::from_pixel(
            1,
            1,
            image::Rgba([255, 0, 0, 255]),
        ));
        let mut bytes = Vec::new();
        image
            .write_to(
                &mut std::io::Cursor::new(&mut bytes),
                image::ImageFormat::Png,
            )
            .unwrap();
        let initial = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let mut records = initial.records().to_vec();
        records.push(pi_rs::Record {
            timestamp: None,
            run_id: None,
            version: records[0].version,
            id: 2,
            parent: Some(1),
            event: pi_rs::Event::ImportedUnattributedToolResult {
                call_id: "reused".into(),
                tool_name: "read".into(),
                is_error: false,
                details: None,
                content: pi_rs::ContextContent::Blocks(vec![
                    pi_rs::ContentBlock::Text {
                        text: "before".into(),
                        text_signature: None,
                    },
                    pi_rs::ContentBlock::Image {
                        data: base64::engine::general_purpose::STANDARD.encode(bytes),
                        mime_type: "image/png".into(),
                    },
                    pi_rs::ContentBlock::Text {
                        text: "after".into(),
                        text_signature: None,
                    },
                ]),
            },
        });
        Session::from_records(records)
            .unwrap()
            .export_jsonl(&path)
            .unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.session = path;
        for enabled in [true, false] {
            let mut view = View {
                graphics: Renderer::test_with_protocol(enabled.then_some(images::Protocol::Kitty)),
                ..View::default()
            };
            view.restore(&args).unwrap();
            let entry = view.lines.iter().find(|entry| matches!(entry, Entry::Tool { name, .. } if name.contains("unattributed"))).unwrap();
            let Entry::Tool {
                parts,
                output,
                finished,
                ..
            } = entry
            else {
                unreachable!()
            };
            assert!(*finished);
            assert!(
                matches!(parts.as_slice(), [ToolPart::Text(a), ToolPart::Image(_), ToolPart::Text(b)] if a == "before" && b == "after")
            );
            assert!(output.contains("[image · image/png]"));
            let render = |view: &View| {
                entry
                    .render(
                        &Theme::system(),
                        96,
                        true,
                        true,
                        view.transcript_options(&args, false),
                    )
                    .iter()
                    .any(|line| line.image.is_some())
            };
            assert_eq!(render(&view), enabled);
            view.graphics
                .set_protocol(Some(images::Protocol::Kitty), true, &mut Vec::new())
                .unwrap();
            assert!(render(&view));
        }
    }

    #[test]
    fn unattributed_text_block_result_displays_patch_details() {
        let content = pi_rs::ContextContent::Blocks(vec![pi_rs::ContentBlock::Text {
            text: "applied".into(),
            text_signature: None,
        }]);
        let outcome = super::sessions::unattributed_outcome(
            &content,
            false,
            &Some(serde_json::json!({"patch":"+new line"})),
        );
        assert_eq!(super::display_tool_result(&outcome), "applied\n+new line");
    }

    #[test]
    fn indexed_delta_append_handles_interleaving_and_legacy_text() {
        let mut items = std::collections::BTreeMap::new();
        let mut combined = String::new();
        let mut consistent = false;
        for (index, delta, expected) in [
            (0, "a", "a"),
            (1, "b", "ab"),
            (0, "c", "acb"),
            (1, "d", "acbd"),
        ] {
            super::append_indexed(&mut items, &mut combined, &mut consistent, index, delta);
            assert_eq!(combined, expected);
        }
        combined.push_str("legacy");
        consistent = false;
        super::append_indexed(&mut items, &mut combined, &mut consistent, 1, "e");
        assert_eq!(combined, "acbde");
    }
    #[test]
    fn indexed_text_finalization_keeps_item_order() {
        let mut view = super::View::default();
        for event in [
            serde_json::json!({"type":"text_item_start","index":0}),
            serde_json::json!({"type":"text_item_delta","index":0,"delta":"a"}),
            serde_json::json!({"type":"text_item_start","index":2}),
            serde_json::json!({"type":"text_item_delta","index":2,"delta":"b"}),
            serde_json::json!({"type":"text_item_end","index":0,"content":"A"}),
        ] {
            view.receive(&event);
        }
        assert_eq!(view.streaming, "Ab");
        view.settle();
        assert!(view.text_items.is_empty());
    }

    #[test]
    fn indexed_reasoning_finalization_replaces_streamed_text() {
        let mut view = super::View::default();
        for event in [
            serde_json::json!({"type":"reasoning_item_start","index":0}),
            serde_json::json!({"type":"reasoning_delta","reasoningIndex":0,"delta":"raw"}),
            serde_json::json!({"type":"reasoning_delta","reasoningIndex":0,"delta":"summary"}),
            serde_json::json!({"type":"reasoning_item_end","index":0,"content":"summary"}),
            serde_json::json!({"type":"reasoning_item_start","index":2}),
            serde_json::json!({"type":"reasoning_item_end","index":2,"content":"other"}),
        ] {
            view.receive(&event);
        }
        assert_eq!(view.thinking, "summaryother");
        view.settle();
        assert!(view.thinking_items.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn regular_scrollback_keeps_prefix_between_assistant_record_and_settle() {
        use super::*;
        use clap::Parser;

        const HEAD: &str = "Scrolled answer head";
        const TAIL: &str = "Visible answer tail";
        const PURGE: &str = "\x1b[3J";

        let directory = tempfile::tempdir().unwrap();
        let settings_path = directory.path().join("settings.json");
        std::fs::write(
            &settings_path,
            r#"{"quietStartup":true,"terminal":{"clearOnShrink":true,"hyperlinks":false,"images":false}}"#,
        )
        .unwrap();
        let mut args = Cli::parse_from(["pi", "--offline", "--tui-mode", "regular"]);
        args.workspace = directory.path().to_owned();
        args.settings =
            crate::config::Settings::load_from_paths(&args.workspace, false, &settings_path)
                .unwrap();
        assert!(args.settings.clear_terminal_on_shrink());
        let theme = Theme::parse(include_str!("../assets/themes/dark.json"), None).unwrap();
        let keys = Keys::default();
        let size = (96, 18);
        let draw = |view: &mut View, busy, size| {
            let mut output = Vec::new();
            view.draw_regular(&args, &theme, busy, &keys, size, || &mut output)
                .unwrap();
            String::from_utf8(output).unwrap()
        };
        let mut view = View::default();
        let paragraphs: String = (0..20)
            .map(|index| format!("Terminal paragraph {index}\n\n"))
            .collect();
        let answer = format!("{HEAD}\n\n{paragraphs}{TAIL}");
        view.receive(&json!({"type":"text_delta","delta":answer}));
        let streamed = draw(&mut view, true, size);
        assert!(streamed.contains(HEAD) && streamed.contains(TAIL));
        assert!(!view.regular.live_prefix.is_empty());
        let streamed_rows = view.regular.max_rows;

        view.receive(&json!({"type":"record","record":{"event":{
            "type":"assistant","content":answer,"invocations":[]
        }}}));
        assert!(view.streaming.is_empty());
        // Force a frame after the assistant record and before agent_settled.
        let recorded = draw(&mut view, true, size);
        let recorded_rows = view.regular.max_rows;
        view.settle();
        let settled = draw(&mut view, false, size);

        for (stage, frame) in [("recorded", recorded), ("settled", settled)] {
            assert!(frame.contains(TAIL), "{stage}: {frame:?}");
            assert!(!frame.contains(PURGE), "{stage}: {frame:?}");
            assert!(!frame.contains(HEAD), "{stage}: {frame:?}");
        }
        assert_eq!(recorded_rows, streamed_rows);
        assert_eq!(view.regular.max_rows, streamed_rows);
        assert!(view.regular.live_prefix.is_empty());
        assert_eq!(view.regular.committed, 1);

        // Real shrink and subsequent resize still rebuild the retained transcript.
        view.editor.insert("Draft line one\nDraft line two");
        draw(&mut view, false, size);
        view.editor = Editor::default();
        let shrunk = draw(&mut view, false, size);
        assert!(shrunk.split_once(PURGE).unwrap().1.contains(HEAD));
        let resized = draw(&mut view, false, (78, 12));
        assert!(resized.split_once(PURGE).unwrap().1.contains(HEAD));
    }

    #[test]
    fn streaming_markdown_isolated_by_role_and_cleared_on_session_restore() {
        use clap::Parser;

        let args = Cli::parse_from(["pi", "--offline"]);
        let theme = Theme::parse(include_str!("../assets/themes/dark.json"), None).unwrap();
        let mut view = View::default();
        let prefix = "First *stable* paragraph\n\n\nSecond *stable* paragraph\n\n\nTail";
        view.receive(&json!({"type": "text_delta", "delta": prefix}));
        view.receive(&json!({"type": "reasoning_delta", "delta": prefix}));
        view.render_live_markdown(&args, &theme, 80, false);
        view.render_live_markdown(&args, &theme, 80, true);
        assert_eq!(view.assistant_markdown_cache.borrow().retained_blocks(), 2);
        assert_eq!(view.thinking_markdown_cache.borrow().retained_blocks(), 2);
        view.render_live_markdown(&args, &theme, 80, false);
        view.render_live_markdown(&args, &theme, 80, true);
        assert_eq!(view.assistant_markdown_cache.borrow().hits, 2);
        assert_eq!(view.thinking_markdown_cache.borrow().hits, 2);
        view.receive(&json!({"type": "text_delta", "delta": " continues"}));
        view.receive(&json!({"type": "reasoning_delta", "delta": " develops"}));
        view.render_live_markdown(&args, &theme, 80, false);
        view.render_live_markdown(&args, &theme, 80, true);
        assert_eq!(view.assistant_markdown_cache.borrow().hits, 2);
        assert_eq!(view.thinking_markdown_cache.borrow().hits, 2);

        view.receive(&json!({"type": "text_item_end", "index": 0, "content": "Replacement"}));
        assert_eq!(view.assistant_markdown_cache.borrow().retained_blocks(), 0);
        assert_eq!(view.thinking_markdown_cache.borrow().retained_blocks(), 2);

        let directory = tempfile::tempdir().unwrap();
        let session = Session::open(directory.path().join("another.jsonl")).unwrap();
        view.restore_session(&args, &session).unwrap();
        assert_eq!(view.assistant_markdown_cache.borrow().retained_blocks(), 0);
        assert_eq!(view.thinking_markdown_cache.borrow().retained_blocks(), 0);
    }

    #[test]
    fn markdown_rendering_uses_restored_metadata_and_rejects_stale_stream_chunks() {
        use super::TranscriptMarkdownKind;
        use crate::ui::render::{Entry, TranscriptMarkdown};

        assert_eq!(
            super::markdown_input("\u{feff}", TranscriptMarkdownKind::Assistant),
            None
        );
        assert_eq!(
            super::markdown_input("\u{0085}", TranscriptMarkdownKind::Assistant),
            Some("\u{0085}")
        );
        assert_eq!(
            super::markdown_input("  ", TranscriptMarkdownKind::User),
            Some("  ")
        );
        let mut view = super::View::default();
        view.lines.push(Entry::user_markdown(TranscriptMarkdown {
            record: Some((24, Some("2026-11-21T07:00:00Z".into()))),
            .."<skill name=\"tool\" location=\"SKILL.md\">\ninstructions\n</skill>\n\nOriginal prompt".into()
        }));
        let (target, context, original) = view.markdown_candidate(32, true, None).unwrap();
        assert_eq!(original, "Original prompt");
        assert_eq!(context.message_type, TranscriptMarkdownKind::User);
        assert!(!context.is_streaming);
        assert_eq!(context.message_id, Some(24));
        assert_eq!(context.timestamp.as_deref(), Some("2026-11-21T07:00:00Z"));
        let request = uuid::Uuid::new_v4();
        view.markdown_pending = Some(super::MarkdownPending {
            request,
            target,
            context,
            original,
        });
        assert!(view.receive_markdown_transform(&serde_json::json!({
            "id": request, "transformed": "Display text"
        })));
        let (_, markdown) = view.lines[0].markdown(false).unwrap();
        assert_eq!(markdown.original, "Original prompt");
        assert_eq!(markdown.rendering, Some((32, Some("Display text".into()))));
        assert!(view.markdown_candidate(32, true, None).is_none());
        assert_eq!(
            view.markdown_candidate(80, true, None)
                .unwrap()
                .1
                .available_width,
            80
        );

        view.streaming = "partial".into();
        let (target, context, original) = view.markdown_candidate(32, true, None).unwrap();
        assert_eq!(context.message_type, TranscriptMarkdownKind::Assistant);
        assert!(context.is_streaming);
        assert_eq!(context.message_id, None);
        assert_eq!(context.timestamp, None);
        view.markdown_pending = Some(super::MarkdownPending {
            request,
            target,
            context,
            original,
        });
        view.streaming.push_str(" text");
        assert!(!view.receive_markdown_transform(&serde_json::json!({
            "id": request, "transformed": "Stale"
        })));
        assert_eq!(
            view.markdown_candidate(32, true, None).unwrap().2,
            "partial text"
        );
    }

    #[test]
    fn thinking_visibility_overrides_survive_settle_and_reset_globally() {
        use crate::ui::render::Entry;
        let mut view = super::View::default();
        view.lines.push(Entry::Thinking {
            text: "first".into(),
            expanded: None,
        });
        view.lines.push(Entry::Thinking {
            text: "second".into(),
            expanded: None,
        });
        *view
            .panel_expansion(super::TranscriptPanel::Thinking(0))
            .unwrap() = Some(false);
        assert!(matches!(
            &view.lines[0],
            Entry::Thinking {
                expanded: Some(false),
                ..
            }
        ));
        assert!(matches!(
            &view.lines[1],
            Entry::Thinking { expanded: None, .. }
        ));
        view.thinking = "streamed".into();
        *view
            .panel_expansion(super::TranscriptPanel::StreamingThinking)
            .unwrap() = Some(false);
        view.settle();
        assert!(
            matches!(&view.lines[2], Entry::Thinking { text, expanded: Some(false) } if text.original == "streamed")
        );
        assert!(
            view.panel_expansion(super::TranscriptPanel::StreamingThinking)
                .is_none()
        );
        view.set_hide_thinking(true);
        assert!(view.hide_thinking);
        assert!(
            view.lines
                .iter()
                .all(|e| matches!(e, Entry::Thinking { expanded: None, .. }))
        );
        assert!(view.thinking_expanded.is_none());
    }

    #[test]
    fn thinking_mouse_click_toggles_only_the_pressed_panel() {
        use crate::ui::render::Entry;
        use clap::Parser;
        use crossterm::event::{KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
        let args = super::Cli::parse_from(["pi"]);
        let mut view = super::View::default();
        view.lines.push(Entry::Thinking {
            text: "first".into(),
            expanded: None,
        });
        view.lines.push(Entry::Thinking {
            text: "second".into(),
            expanded: None,
        });
        view.panel_rows
            .push((2..3, super::TranscriptPanel::Thinking(0)));
        view.panel_rows
            .push((4..5, super::TranscriptPanel::Thinking(1)));
        let event = |kind, row| MouseEvent {
            kind,
            column: 2,
            row,
            modifiers: KeyModifiers::NONE,
        };
        view.fullscreen_mouse(event(MouseEventKind::Down(MouseButton::Left), 2), &args);
        view.fullscreen_mouse(event(MouseEventKind::Up(MouseButton::Left), 2), &args);
        assert!(matches!(
            &view.lines[0],
            Entry::Thinking {
                expanded: Some(false),
                ..
            }
        ));
        assert!(matches!(
            &view.lines[1],
            Entry::Thinking { expanded: None, .. }
        ));
        view.fullscreen_mouse(event(MouseEventKind::Down(MouseButton::Left), 4), &args);
        view.fullscreen_mouse(event(MouseEventKind::Drag(MouseButton::Left), 5), &args);
        view.fullscreen_mouse(event(MouseEventKind::Up(MouseButton::Left), 5), &args);
        assert!(matches!(
            &view.lines[1],
            Entry::Thinking { expanded: None, .. }
        ));
        view.set_hide_thinking(true);
        view.fullscreen_mouse(event(MouseEventKind::Down(MouseButton::Left), 4), &args);
        view.fullscreen_mouse(event(MouseEventKind::Up(MouseButton::Left), 4), &args);
        assert!(matches!(
            &view.lines[1],
            Entry::Thinking {
                expanded: Some(true),
                ..
            }
        ));
    }
    #[test]
    fn external_editor_selects_first_nonempty_command() {
        assert_eq!(
            super::external_editor_command(
                Some("  \u{feff}"),
                Some("visual --wait"),
                Some("editor")
            ),
            "visual --wait"
        );
        assert_eq!(
            super::external_editor_command(
                Some("configured --wait"),
                Some("visual"),
                Some("editor")
            ),
            "configured --wait"
        );
        assert_eq!(
            super::external_editor_command(None, Some(""), Some("editor")),
            "editor"
        );
        assert_eq!(
            super::external_editor_command(None, Some(""), Some("")),
            if cfg!(windows) { "notepad" } else { "nano" }
        );
        assert_eq!(
            super::external_editor_command(Some("\u{0085}"), None, None),
            "\u{0085}"
        );
    }

    #[test]
    fn external_editor_strips_one_bom_and_one_final_lf() {
        assert_eq!(
            super::external_editor_text(b"\xef\xbb\xbfprompt\n\n"),
            "prompt\n"
        );
        assert_eq!(super::external_editor_text(b"prompt\r\n"), "prompt\r");
        assert_eq!(
            super::external_editor_text(b"\xef\xbb\xbf\xef\xbb\xbftext"),
            "\u{feff}text"
        );
        assert_eq!(super::external_editor_text(b"bad\xff\n"), "bad\u{fffd}");
        assert_eq!(super::external_editor_text(b""), "");
    }

    #[cfg(unix)]
    #[test]
    fn external_editor_directory_is_private() {
        use std::os::unix::fs::PermissionsExt;
        let directory = super::external_editor_directory().unwrap();
        let mode = std::fs::metadata(directory.path())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o077, 0);
    }

    #[cfg(unix)]
    #[test]
    fn external_editor_round_trip_updates_only_after_success() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("editor");
        std::fs::write(
            &program,
            "#!/bin/sh\nprintf '\\357\\273\\277edited\\n\\n' > \"$1\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut editor = super::Editor::default();
        editor.replace("original".into());
        super::run_external_editor(program.to_str().unwrap(), &mut editor).unwrap();
        assert_eq!(editor.text, "edited\n");
        assert_eq!(editor.cursor, editor.text.len());
        std::fs::write(&program, "#!/bin/sh\nprintf corrupted > \"$1\"\nexit 1\n").unwrap();
        assert!(super::run_external_editor(program.to_str().unwrap(), &mut editor).is_err());
        assert_eq!(editor.text, "edited\n");
    }

    #[cfg(windows)]
    #[test]
    fn external_editor_allows_exclusive_open_and_cleans_up() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("editor test.ps1");
        let marker = dir.path().join("draft-path.txt");
        let command = format!(
            "powershell.exe -NoProfile -NonInteractive -File \"{}\" \"{}\"",
            script.display(),
            marker.display()
        );
        let mut editor = super::Editor::default();
        editor.replace("original".into());
        for (exit, replacement) in [(0, "edited"), (1, "corrupted")] {
            std::fs::write(
                &script,
                format!(
                    r#"param([string]$marker, [string]$draft)
$ErrorActionPreference = 'Stop'
[System.IO.File]::WriteAllText($marker, $draft)
$file = [System.IO.File]::Open($draft, [System.IO.FileMode]::Open, [System.IO.FileAccess]::ReadWrite, [System.IO.FileShare]::None)
try {{
    $file.SetLength(0)
    $bytes = [System.Text.Encoding]::UTF8.GetBytes("{replacement}`n")
    $file.Write($bytes, 0, $bytes.Length)
}} finally {{ $file.Dispose() }}
exit {exit}
"#
                ),
            )
            .unwrap();
            let result = super::run_external_editor(&command, &mut editor);
            assert_eq!(result.is_ok(), exit == 0);
            assert_eq!(editor.text, "edited");
            let path = std::path::PathBuf::from(std::fs::read_to_string(&marker).unwrap());
            assert!(!path.exists(), "temporary draft survived editor exit");
            assert!(
                !path.parent().unwrap().exists(),
                "temporary directory survived editor exit"
            );
        }
    }

    #[test]
    fn live_frame_flushes_text_before_console_side_effects() {
        use std::io::Write;
        let output = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        struct Sink(std::rc::Rc<std::cell::RefCell<Vec<u8>>>);
        impl Write for Sink {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.borrow_mut().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut frame = super::FrameWriter::new(Sink(output.clone()), false, true).unwrap();
        write!(frame, "preceding text").unwrap();
        // Crossterm flushes the writer immediately before a WinAPI command.
        frame.flush().unwrap();
        assert!(output.borrow().ends_with(b"preceding text"));
        frame.finish().unwrap();
        assert!(output.borrow().ends_with(b"\x1b[?2026l"));
    }

    #[test]
    fn frame_without_ansi_never_emits_synchronization_sequences() {
        use std::io::Write;
        let mut output = Vec::new();
        {
            let mut frame = super::FrameWriter::new(&mut output, false, false).unwrap();
            write!(frame, "first").unwrap();
            frame.flush().unwrap();
            write!(frame, "second").unwrap();
            frame.finish().unwrap();
        }
        assert_eq!(output, b"firstsecond");
        {
            let mut frame = super::FrameWriter::new(&mut output, false, false).unwrap();
            write!(frame, "aborted").unwrap();
        }
        assert_eq!(output, b"firstsecondaborted");
    }

    #[test]
    fn failed_frame_write_attempts_to_end_synchronized_update() {
        use std::io::Write;
        for buffered in [false, true] {
            let output = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
            struct FailOnce {
                output: std::rc::Rc<std::cell::RefCell<Vec<u8>>>,
                remaining: usize,
                failed: bool,
            }
            impl Write for FailOnce {
                fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                    if self.remaining == 0 && !self.failed {
                        self.failed = true;
                        return Err(std::io::Error::other("injected write failure"));
                    }
                    let count = if self.failed {
                        bytes.len()
                    } else {
                        bytes.len().min(self.remaining)
                    };
                    self.output.borrow_mut().extend_from_slice(&bytes[..count]);
                    self.remaining = self.remaining.saturating_sub(count);
                    Ok(count)
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }
            let mut frame = super::FrameWriter::new(
                FailOnce {
                    output: output.clone(),
                    remaining: 10,
                    failed: false,
                },
                buffered,
                true,
            )
            .unwrap();
            let result = write!(frame, "some frame content").and_then(|()| frame.finish());
            assert!(result.is_err());
            let bytes = output.borrow();
            assert!(bytes.starts_with(b"\x1b[?2026h"));
            assert!(bytes.ends_with(b"\x1b[?2026l"));
        }
    }

    #[test]
    fn cancelled_logout_reload_keeps_removed_key_unavailable() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("auth.json");
        std::fs::write(&path, "{}").unwrap();
        let held = super::super::auth_lock::acquire(&path).unwrap();
        let endpoint = super::super::Provider::named("openrouter")
            .unwrap()
            .default_endpoint();
        let mut keys = super::super::model_auth::Keys::parse(&serde_json::json!({
            "openrouter": {"type":"oauth", "access":"old", "endpoint":endpoint}
        }));
        assert!(
            keys.operation_credential("openrouter", endpoint, true)
                .is_some()
        );
        keys.forget("openrouter");
        let reload = super::AuthReload::start_path(keys.revision().to_owned(), path);
        assert!(
            reload
                .receiver
                .recv_timeout(std::time::Duration::from_millis(150))
                .is_err()
        );
        drop(reload);
        drop(held);
        assert!(
            keys.operation_credential("openrouter", endpoint, true)
                .is_none()
        );
    }

    fn chatgpt_logout_fixture(directory: &std::path::Path) {
        let credential = pi_rs::openai::oauth::Credential {
            client_id: "client".into(),
            subject: "subject".into(),
            email: None,
            id_token: "id".into(),
            access_token: "access".into(),
            refresh_token: "refresh".into(),
            expires_at: 4_000_000_000,
            scopes: vec!["chatgpt.tokens.use.direct".into()],
        };
        std::fs::write(
            directory.join("auth.json"),
            serde_json::json!({"openai-chatgpt":{"type":"oauth","credential":credential}})
                .to_string(),
        )
        .unwrap();
        std::fs::write(
            directory.join("chatgpt-sessions.json"),
            serde_json::json!({"client":credential}).to_string(),
        )
        .unwrap();
    }

    #[test]
    fn device_code_action_is_one_shot_and_cancelled_with_its_task() {
        let keys = super::Keys::default();
        let enter = crossterm::event::KeyEvent::new(
            crossterm::event::KeyCode::Enter,
            crossterm::event::KeyModifiers::NONE,
        );
        let other = crossterm::event::KeyEvent::new(
            crossterm::event::KeyCode::Char('x'),
            crossterm::event::KeyModifiers::NONE,
        );
        let make_task = || {
            super::RemoteTask::start("Signing in to xAI", "xAI login cancelled", |_| async {
                std::future::pending::<pi_rs::Result<Vec<String>>>().await
            })
        };
        let mut task = make_task();
        task.device_code = Some(("https://auth.x.ai/activate".into(), "CODE".into()));
        let mut view = super::View {
            remote_task: Some(task),
            ..Default::default()
        };
        assert!(super::take_device_code_action(&mut view, other, &keys).is_none());
        let (url, code) = super::take_device_code_action(&mut view, enter, &keys).unwrap();
        assert_eq!(url, "https://auth.x.ai/activate");
        assert_eq!(code, "CODE");
        assert!(super::take_device_code_action(&mut view, enter, &keys).is_none());
        let (sender, receiver) = std::sync::mpsc::channel();
        view.remote_task.as_mut().unwrap().device_copy = Some(receiver);
        super::interrupt_remote_task(&mut view);
        assert!(view.remote_task.is_none());
        assert!(
            sender.send(true).is_err(),
            "late clipboard results must not reach another login"
        );
        assert!(super::take_device_code_action(&mut view, enter, &keys).is_none());

        let mut task = make_task();
        task.device_code = Some(("https://auth.x.ai/activate".into(), "OTHER".into()));
        view.remote_task = Some(task);
        super::interrupt_remote_task(&mut view);
        assert!(
            super::take_device_code_action(&mut view, enter, &keys).is_none(),
            "cancellation discards an unused action"
        );
    }

    #[tokio::test]
    async fn paused_device_side_effects_stop_on_cancel_and_login_replacement() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let make_task = || {
            super::RemoteTask::start("Signing in to xAI", "xAI login cancelled", |_| async {
                std::future::pending::<pi_rs::Result<Vec<String>>>().await
            })
        };
        for replace in [false, true] {
            let mut view = super::View {
                remote_task: Some(make_task()),
                ..Default::default()
            };
            let cancel = view.remote_task.as_ref().unwrap().device_cancel.clone();
            let effects = Arc::new(AtomicUsize::new(0));
            let mut releases = Vec::new();
            let mut started = Vec::new();
            let mut jobs = Vec::new();
            for _ in 0..2 {
                let (started_tx, started_rx) = tokio::sync::oneshot::channel();
                let (release_tx, release_rx) = tokio::sync::oneshot::channel();
                releases.push(release_tx);
                started.push(started_rx);
                let effects = effects.clone();
                jobs.push(tokio::spawn(super::run_device_side_effect(
                    cancel.clone(),
                    async move {
                        let _ = started_tx.send(());
                        let _ = release_rx.await;
                        effects.fetch_add(1, Ordering::SeqCst);
                    },
                )));
            }
            for ready in started {
                ready.await.unwrap();
            }
            if replace {
                view.remote_task = Some(make_task());
            } else {
                super::interrupt_remote_task(&mut view);
            }
            for release in releases {
                let _ = release.send(());
            }
            for job in jobs {
                assert!(job.await.unwrap().is_none());
            }
            assert_eq!(effects.load(Ordering::SeqCst), 0);
            if replace {
                assert!(view.remote_task.is_some());
            }
        }
    }

    #[test]
    fn radius_redirect_dialog_shows_url_masks_paste_and_clears_on_escape() {
        let url = reqwest::Url::parse("https://radius.example/authorize?state=fixture").unwrap();
        let keys = super::Keys::default();
        let theme = super::Theme::system();
        let mut view = super::View::default();

        for _ in 0..2 {
            let attempt_url = url.clone();
            view.remote_task = Some(super::radius_login_task(move |_, events| async move {
                let (input, manual) = tokio::sync::oneshot::channel();
                events
                    .send(super::RemoteEvent::RadiusRedirect(attempt_url, input))
                    .unwrap();
                let _ = manual.await;
                Ok(())
            }));
            let super::RemoteEvent::RadiusRedirect(url, input) = view
                .remote_task
                .as_ref()
                .unwrap()
                .receiver
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap()
            else {
                panic!("expected Radius redirect prompt");
            };
            super::show_radius_redirect(&mut view, url.clone(), input);

            // Full-screen mode renders these dialog rows in place of the transcript.
            let render = |dialog: &crate::ui::dialog::Dialog| -> String {
                dialog
                    .render(&theme, 80, 20, &keys)
                    .into_iter()
                    .flat_map(|line| line.spans.into_iter().map(|span| span.text))
                    .collect()
            };
            let dialog = view.dialog_mut().unwrap();
            let rendered = render(dialog);
            assert!(rendered.contains(url.as_str()));
            assert!(rendered.contains(super::radius_auth::MANUAL_REDIRECT_PROMPT));
            let pasted = "http://127.0.0.1:1456/oauth/callback?code=fixture-code&state=fixture";
            dialog.paste(pasted);
            let rendered = render(dialog);
            assert!(rendered.contains(url.as_str()));
            assert!(rendered.contains(&"•".repeat(pasted.len())));
            assert!(!rendered.contains("fixture-code"));

            super::interrupt_remote_task(&mut view);
            assert!(view.dialog().is_none());
            assert!(view.remote_task.is_none());
            assert!(matches!(view.lines.last(), Some(super::Entry::Notice(text))
                if text == "Radius login cancelled"));
        }
    }

    #[test]
    fn radius_redirect_small_dialog_copies_full_authorization_url_only_on_request() {
        let url = reqwest::Url::parse(&format!(
            "https://radius.example/authorize?response_type=code&state={}",
            "fixture-state-".repeat(20)
        ))
        .unwrap();
        let pasted = "http://127.0.0.1:1456/oauth/callback?code=private-fixture&state=fixture";
        let keys = super::Keys::default();
        let copy = keys.first_binding("app.message.copy").unwrap();
        let copy_hint = format!("{} copy URL", crate::ui::keys::binding_hint(Some(copy)));
        let input_hint = "Enter send · Esc cancel";

        for source in [
            include_str!("../assets/themes/dark.json"),
            include_str!("../assets/themes/light.json"),
        ] {
            let theme = super::Theme::parse(source, None).unwrap();
            let mut view = super::View::default();
            let (input, mut manual) = tokio::sync::oneshot::channel();
            super::show_radius_redirect(&mut view, url.clone(), input);
            view.dialog_mut().unwrap().paste(pasted);
            assert!(super::handle_radius_redirect_key(
                &mut view,
                super::KeyEvent::new(super::KeyCode::Left, super::KeyModifiers::NONE),
                &keys,
                |_| panic!("navigation must not copy"),
            ));
            assert!(matches!(
                manual.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ));

            // A short full-screen window can leave just three rows for the modal.
            for width in [24, 40, 80] {
                let rows = view.dialog().unwrap().render(&theme, width, 3, &keys);
                assert_eq!(rows.len(), 3);
                assert!(
                    rows[0]
                        .spans
                        .iter()
                        .any(|span| { span.text == copy_hint && span.color == theme.color("dim") })
                );
                assert_eq!(rows[2].spans[0].text, input_hint);
                assert_eq!(rows[2].spans[0].color, theme.color("dim"));
                let mut terminal = Vec::new();
                for row in &rows {
                    row.draw(&mut terminal, width, super::ColorMode::TrueColor)
                        .unwrap();
                }
                let terminal = String::from_utf8(terminal).unwrap();
                assert!(terminal.contains(&copy_hint));
                assert!(terminal.contains(input_hint));
                assert!(!terminal.contains(url.as_str()));
                assert!(!terminal.contains("private-fixture"));
                assert!(!terminal.contains("127.0.0.1"));
            }

            let mut copied = None;
            let (send_result, copy_result) = tokio::sync::oneshot::channel();
            assert!(super::handle_radius_redirect_key(
                &mut view,
                copy,
                &keys,
                |value| {
                    copied = Some(value);
                    copy_result
                }
            ));
            assert_eq!(copied.as_deref(), Some(url.as_str()));
            assert!(
                !view
                    .dialog_mut()
                    .unwrap()
                    .poll_authorization_url_copy(true, true)
            );
            assert!(super::handle_radius_redirect_key(
                &mut view,
                copy,
                &keys,
                |_| panic!("only one copy can be in progress"),
            ));
            send_result.send(false).unwrap();
            assert!(
                view.dialog_mut()
                    .unwrap()
                    .poll_authorization_url_copy(true, true)
            );
            let rows = view.dialog().unwrap().render(&theme, 40, 3, &keys);
            assert!(
                rows[0]
                    .spans
                    .iter()
                    .any(|span| span.text == " · OSC 52 sent")
            );
            assert_eq!(rows[2].spans[0].text, input_hint);
            let rows = view.dialog().unwrap().render(&theme, 80, 12, &keys);
            assert!(
                rows[1].spans[0]
                    .text
                    .starts_with("https://radius.example/authorize")
            );
            assert_eq!(rows[1].spans[0].color, theme.color("accent"));
        }
    }

    #[test]
    fn radius_redirect_guides_and_copy_feedback_fit_compact_terminal() {
        let keys = super::Keys::default();
        let theme = super::Theme::system();
        let url = reqwest::Url::parse("https://radius.example/authorize?state=fixture").unwrap();
        for (width, guide) in [(20, "↵ send · Esc cancel"), (24, "Enter send · Esc cancel")] {
            let mut view = super::View::default();
            let (input, _manual) = tokio::sync::oneshot::channel();
            super::show_radius_redirect(&mut view, url.clone(), input);
            let dialog = view.dialog_mut().unwrap();
            let draw = |dialog: &crate::ui::dialog::Dialog| {
                let mut terminal = Vec::new();
                let rows = dialog.render(&theme, width, 3, &keys);
                assert_eq!(rows.len(), 3);
                for row in rows {
                    row.draw(&mut terminal, width, super::ColorMode::TrueColor)
                        .unwrap();
                }
                String::from_utf8(terminal).unwrap()
            };
            let idle = draw(dialog);
            assert!(idle.contains("Ctrl+X copy URL"));
            assert!(idle.contains(guide));
            for (copied_natively, terminal, feedback) in [
                (false, true, "OSC 52 sent"),
                (false, false, "Copy failed"),
                (true, true, "Copied"),
            ] {
                let (sender, receiver) = tokio::sync::oneshot::channel();
                dialog.start_authorization_url_copy(|_| receiver);
                let copying = draw(dialog);
                assert!(copying.contains("Copying…"));
                assert!(copying.contains(guide));

                sender.send(copied_natively).unwrap();
                assert!(dialog.poll_authorization_url_copy(terminal, false));
                let copied = draw(dialog);
                assert!(copied.contains("Ctrl+X"));
                assert!(copied.contains(feedback));
                assert!(copied.contains(guide));
                assert!(!copied.contains(url.as_str()));
                let _ = dialog.take_authorization_url_osc52();
            }
            dialog.wait_for_browser_sign_in();
            let submitted = draw(dialog);
            assert!(submitted.contains("Signing in…"));
            assert!(submitted.contains("Esc cancel"));
        }
    }

    #[test]
    fn radius_redirect_remapped_copy_failure_shows_retry_key_at_compact_widths() {
        let mut keys = super::Keys::default();
        let theme = super::Theme::system();
        let url = reqwest::Url::parse("https://radius.example/authorize?state=fixture").unwrap();
        let mut view = super::View::default();
        let (input, _manual) = tokio::sync::oneshot::channel();
        super::show_radius_redirect(&mut view, url, input);
        let dialog = view.dialog_mut().unwrap();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        dialog.start_authorization_url_copy(|_| receiver);
        sender.send(false).unwrap();
        assert!(dialog.poll_authorization_url_copy(false, false));

        for (binding, width, label) in [
            ("ctrl+shift+x", 20, "✗ Ctrl+Shift+X retry"),
            ("ctrl+shift+x", 24, "✗ Ctrl+Shift+X retry"),
            ("ctrl+shift+delete", 17, "Copy failed"),
            ("ctrl+shift+delete", 18, "Copy failed"),
            ("ctrl+shift+delete", 19, "✗ Ctrl+Shift+Delete"),
            ("ctrl+shift+delete", 20, "✗ Ctrl+Shift+Delete"),
            ("ctrl+shift+delete", 24, "✗ Ctrl+Shift+Delete"),
            ("ctrl+shift+delete", 25, "✗ Ctrl+Shift+Delete retry"),
        ] {
            keys.set_test_binding("app.message.copy", binding);
            let mut frame = Vec::new();
            for row in dialog.render(&theme, width, 3, &keys) {
                row.draw(&mut frame, width, super::ColorMode::TrueColor)
                    .unwrap();
            }
            let frame = String::from_utf8(frame).unwrap();
            assert!(frame.contains(label), "{binding} at {width}: {frame:?}");
            let guide = match width {
                17 => "↵ · Esc cancel",
                18 => "↵ send  Esc cancel",
                19 | 20 => "↵ send · Esc cancel",
                _ => "Enter send · Esc cancel",
            };
            assert!(frame.contains(guide), "{binding} at {width}: {frame:?}");
        }
    }

    #[test]
    fn radius_redirect_osc52_is_written_once_in_the_frame_after_native_completion() {
        use std::io::Write;

        let url = reqwest::Url::parse("https://radius.example/authorize?state=fixture").unwrap();
        let osc52 = crate::clipboard::osc52_sequence(url.as_str()).unwrap();
        assert!(osc52.starts_with("\x1b]52;c;"));
        assert!(osc52.ends_with('\x07'));
        for buffered in [false, true] {
            for (copied, terminal, remote, sends_osc52) in [
                (true, true, true, true),
                (false, true, true, true),
                (false, true, false, true),
                (true, true, false, false),
                (false, false, true, false),
            ] {
                let mut view = super::View::default();
                let (input, _manual) = tokio::sync::oneshot::channel();
                super::show_radius_redirect(&mut view, url.clone(), input);
                let (sender, receiver) = tokio::sync::oneshot::channel();
                view.dialog_mut()
                    .unwrap()
                    .start_authorization_url_copy(|_| receiver);
                let mut output = Vec::new();
                view.write_radius_url_copy(&mut output).unwrap();
                assert!(output.is_empty());
                sender.send(copied).unwrap();
                assert!(
                    view.dialog_mut()
                        .unwrap()
                        .poll_authorization_url_copy(terminal, remote)
                );

                let mut frame = super::FrameWriter::new(&mut output, buffered, false).unwrap();
                frame.write_all(b"content").unwrap();
                view.write_radius_url_copy(&mut frame).unwrap();
                view.write_radius_url_copy(&mut frame).unwrap();
                frame.finish().unwrap();
                let expected = if sends_osc52 { osc52.as_str() } else { "" };
                assert_eq!(output.as_slice(), format!("content{expected}").as_bytes());
            }
        }
    }

    #[test]
    fn radius_redirect_discards_copy_on_submission_escape_or_sign_in_result() {
        let keys = super::Keys::default();
        let copy = keys.first_binding("app.message.copy").unwrap();
        let enter = keys.first_binding("tui.select.confirm").unwrap();
        let escape = keys.first_binding("tui.select.cancel").unwrap();
        let url = reqwest::Url::parse("https://radius.example/authorize?state=fixture").unwrap();
        for end in [Some(enter), Some(escape), None] {
            for completed in [false, true] {
                let mut view = super::View::default();
                if end == Some(escape) {
                    view.remote_task =
                        Some(super::radius_login_task(|_, _| std::future::pending()));
                }
                let (input, mut manual) = tokio::sync::oneshot::channel();
                super::show_radius_redirect(&mut view, url.clone(), input);
                let (sender, receiver) = tokio::sync::oneshot::channel();
                assert!(super::handle_radius_redirect_key(
                    &mut view,
                    copy,
                    &keys,
                    |_| receiver
                ));
                let pending = if completed {
                    sender.send(false).unwrap();
                    assert!(
                        view.dialog_mut()
                            .unwrap()
                            .poll_authorization_url_copy(true, true)
                    );
                    None
                } else {
                    Some(sender)
                };

                let pasted = "http://127.0.0.1:1456/oauth/callback?code=fixture&state=fixture";
                if end == Some(enter) {
                    view.dialog_mut().unwrap().paste(pasted);
                }
                if let Some(key) = end {
                    assert!(super::handle_radius_redirect_key(
                        &mut view,
                        key,
                        &keys,
                        |_| { panic!("submission and cancellation must not copy") }
                    ));
                } else {
                    super::finish_remote_task(&mut view, Ok(vec!["Signed in to Radius".into()]));
                }

                assert!(pending.is_none_or(|sender| sender.send(false).is_err()));
                if end == Some(enter) {
                    assert_eq!(manual.try_recv().unwrap().unwrap(), pasted);
                    assert!(view.dialog().unwrap().cursor(40, 3).is_none());
                    assert!(super::handle_radius_redirect_key(
                        &mut view,
                        copy,
                        &keys,
                        |_| { panic!("a submitted redirect must not start a copy") }
                    ));
                } else {
                    assert!(view.dialog().is_none());
                }
                let mut output = Vec::new();
                view.write_radius_url_copy(&mut output).unwrap();
                assert!(output.is_empty());
            }
        }
    }

    #[test]
    fn radius_redirect_submit_keeps_safe_progress_until_result() {
        let url = reqwest::Url::parse("https://radius.example/authorize?state=fixture").unwrap();
        let pasted = "http://127.0.0.1:1456/oauth/callback?code=private-fixture&state=fixture";
        let keys = super::Keys::default();
        let enter = super::KeyEvent::new(super::KeyCode::Enter, super::KeyModifiers::NONE);
        let theme = super::Theme::system();
        for (result, expected) in [
            (
                Ok(vec!["Signed in to Radius".into()]),
                "Signed in to Radius",
            ),
            (
                Err(pi_rs::Error::Config("fixture save failed".into())),
                "fixture save failed",
            ),
        ] {
            let mut view = super::View::default();
            let (input, mut manual) = tokio::sync::oneshot::channel();
            super::show_radius_redirect(&mut view, url.clone(), input);
            view.dialog_mut().unwrap().paste(pasted);
            assert!(super::handle_radius_redirect_key(
                &mut view,
                enter,
                &keys,
                |_| { panic!("submission must not copy") }
            ));
            assert_eq!(manual.try_recv().unwrap().unwrap(), pasted);

            view.dialog_mut().unwrap().paste("ignored-while-waiting");
            let dialog = view.dialog().expect("keep the pending dialog");
            assert!(dialog.external_editor_text().is_empty());
            assert!(dialog.cursor(40, 3).is_none());
            let rows = dialog.render(&theme, 40, 3, &keys);
            assert_eq!(rows[1].spans[0].text, "Signing in…");
            assert_eq!(rows[1].spans[0].color, theme.color("dim"));
            let mut terminal = Vec::new();
            for row in &rows {
                row.draw(&mut terminal, 40, super::ColorMode::TrueColor)
                    .unwrap();
            }
            let terminal = String::from_utf8(terminal).unwrap();
            assert!(terminal.contains("Signing in…"));
            assert!(!terminal.contains("127.0.0.1"));
            assert!(!terminal.contains("private-fixture"));
            assert!(!terminal.contains("ignored-while-waiting"));
            assert!(view.lines.is_empty());

            super::finish_remote_task(&mut view, result);
            assert!(view.dialog().is_none());
            assert!(matches!(view.lines.last(), Some(super::Entry::Notice(text))
                if text.contains(expected)));
        }
    }

    #[test]
    fn radius_login_escape_preserves_the_result_after_commit_begins() {
        for fails in [false, true] {
            let (started, committing) = std::sync::mpsc::channel();
            let (release, resume) = tokio::sync::oneshot::channel();
            let task = super::radius_login_task(move |control, _| async move {
                control.begin_commit()?;
                started.send(()).unwrap();
                resume.await.unwrap();
                if fails {
                    Err(pi_rs::Error::Config("fixture save failed".into()))
                } else {
                    Ok(())
                }
            });
            let mut view = super::View {
                remote_task: Some(task),
                ..Default::default()
            };

            committing
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            let (input, _manual) = tokio::sync::oneshot::channel();
            super::show_radius_redirect(
                &mut view,
                reqwest::Url::parse("https://radius.example/authorize").unwrap(),
                input,
            );
            let escape = super::KeyEvent::new(super::KeyCode::Esc, super::KeyModifiers::NONE);
            assert!(super::handle_radius_redirect_key(
                &mut view,
                escape,
                &super::Keys::default(),
                |_| panic!("cancellation must not copy"),
            ));
            let pending = view.dialog().expect("keep the committing dialog");
            assert!(pending.cursor(80, 3).is_none());
            assert!(view.lines.is_empty());
            let task = view
                .remote_task
                .as_ref()
                .expect("committing task must stay observed");
            release.send(()).unwrap();
            let super::RemoteEvent::Finished(result) = task
                .receiver
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap()
            else {
                panic!("expected final Radius result");
            };
            super::finish_remote_task(&mut view, result);
            assert!(view.remote_task.is_none());
            assert!(view.dialog().is_none());
            let expected = if fails {
                "fixture save failed"
            } else {
                "Signed in to Radius"
            };
            assert!(matches!(view.lines.last(), Some(super::Entry::Notice(text))
                if text.contains(expected)));
        }
    }

    #[test]
    fn blocked_meta_login_commit_remains_observed_after_escape() {
        use super::super::meta_auth::{Credential, LoginControl};
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("auth.json");
        std::fs::write(&path, "{}").unwrap();
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.with_extension("lock"))
            .unwrap();
        lock.lock().unwrap();
        let control = LoginControl::default();
        let worker_control = control.clone();
        let worker_path = path.clone();
        let mut task = super::RemoteTask::start(
            "Signing in to Meta",
            "Meta login cancelled",
            move |_| async move {
                super::super::meta_auth::save_login(
                    &worker_path,
                    None,
                    Credential {
                        kind: "oauth".into(),
                        access: "key".into(),
                        refresh: "identity".into(),
                        expires: 1,
                    },
                    worker_control,
                )
                .await?;
                Ok(vec!["Signed in to Meta".into()])
            },
        );
        task.meta_login_control = Some(control.clone());
        let mut view = super::View {
            remote_task: Some(task),
            ..Default::default()
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !control.is_committing() {
            assert!(std::time::Instant::now() < deadline, "commit never started");
            std::thread::yield_now();
        }
        super::interrupt_remote_task(&mut view);
        let task = view
            .remote_task
            .take()
            .expect("commit must remain observed");
        assert!(
            task.receiver.try_recv().is_err(),
            "save must still be blocked"
        );
        lock.unlock().unwrap();
        assert!(matches!(
            task.receiver
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap(),
            super::RemoteEvent::Finished(Ok(_))
        ));
        let auth: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(auth["meta"]["access"], "key");
    }

    #[test]
    fn committed_chatgpt_logout_remains_observed_after_escape() {
        for success in [true, false] {
            let directory = tempfile::tempdir().unwrap();
            chatgpt_logout_fixture(directory.path());
            let path = directory.path().to_owned();
            let lock = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path.join("chatgpt-refresh.lock"))
                .unwrap();
            lock.lock().unwrap();
            let (started_tx, started_rx) = std::sync::mpsc::channel();
            let (cleanup_tx, cleanup_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let session_lock_path = path.join("chatgpt-sessions.lock");
            let control = super::super::chatgpt_auth::LogoutControl::default();
            let task = super::chatgpt_logout_task(control, move |control| async move {
                super::super::chatgpt_auth::logout_with_cleanup_hook(
                    path,
                    lock,
                    control,
                    move |_| async move {
                        started_tx.send(()).unwrap();
                        release_rx.await.unwrap();
                        if success {
                            Ok(())
                        } else {
                            Err(pi_rs::Error::Config("fixture failure".into()))
                        }
                    },
                    move || {
                        let probe = std::fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(session_lock_path)
                            .unwrap();
                        let blocked =
                            matches!(probe.try_lock(), Err(std::fs::TryLockError::WouldBlock));
                        cleanup_tx.send(blocked).unwrap();
                    },
                )
                .await
            });
            let mut view = super::View {
                remote_task: Some(task),
                ..Default::default()
            };
            started_rx
                .recv_timeout(std::time::Duration::from_secs(3))
                .unwrap();
            super::interrupt_remote_task(&mut view);
            assert!(
                view.remote_task.is_some(),
                "committed logout must remain observed"
            );
            // Hold the session-store lock so the post-revocation cleanup is
            // deterministically still in progress when the gate is released.
            let session_lock = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(directory.path().join("chatgpt-sessions.lock"))
                .unwrap();
            session_lock.lock().unwrap();
            release_tx.send(()).unwrap();
            assert!(
                cleanup_rx
                    .recv_timeout(std::time::Duration::from_secs(3))
                    .unwrap(),
                "cleanup did not encounter the held session-store lock"
            );
            assert!(matches!(
                view.remote_task.as_ref().unwrap().receiver.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ));
            drop(session_lock);
            let task = view.remote_task.take().unwrap();
            // Dropping the session-store lock lets cleanup proceed. Wait for
            // its notification before reading the credentials again.
            assert!(matches!(
                task.receiver
                    .recv_timeout(std::time::Duration::from_secs(15))
                    .unwrap(),
                super::RemoteEvent::ForgetModelKey("openai-chatgpt")
            ));
            assert!(matches!(
                task.receiver
                    .recv_timeout(std::time::Duration::from_secs(3))
                    .unwrap(),
                super::RemoteEvent::RefreshModelKeys
            ));
            match task
                .receiver
                .recv_timeout(std::time::Duration::from_secs(3))
                .unwrap()
            {
                super::RemoteEvent::Finished(Ok(lines)) if success => {
                    assert!(lines.iter().any(|line| line.contains("Signed out")))
                }
                super::RemoteEvent::Finished(Err(error)) if !success => assert!(
                    error
                        .to_string()
                        .contains("remote revocation was not confirmed")
                ),
                _ => panic!("logout did not report its final result"),
            }
            let auth =
                super::super::config::read_object(&directory.path().join("auth.json")).unwrap();
            assert!(auth.get("openai-chatgpt").is_none());
        }
    }

    #[test]
    fn uncommitted_chatgpt_logout_is_cancelled_by_escape() {
        let directory = tempfile::tempdir().unwrap();
        chatgpt_logout_fixture(directory.path());
        let path = directory.path().to_owned();
        let shared = super::super::auth_lock::acquire(&path.join("auth.json")).unwrap();
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.join("chatgpt-refresh.lock"))
            .unwrap();
        lock.lock().unwrap();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let control = super::super::chatgpt_auth::LogoutControl::default();
        let task = super::chatgpt_logout_task(control, move |control| async move {
            super::super::chatgpt_auth::logout_with(path, lock, control, move |_| async move {
                let _ = started_tx.send(());
                Ok(())
            })
            .await
        });
        let mut view = super::View {
            remote_task: Some(task),
            ..Default::default()
        };
        super::interrupt_remote_task(&mut view);
        assert!(view.remote_task.is_none());
        drop(shared);
        assert!(
            started_rx
                .recv_timeout(std::time::Duration::from_secs(3))
                .is_err()
        );
        let auth = super::super::config::read_object(&directory.path().join("auth.json")).unwrap();
        assert!(auth.get("openai-chatgpt").is_some());
    }

    #[test]
    fn pending_share_keeps_extension_dialog_and_response_correlated() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let share_id = uuid::Uuid::new_v4();
        let ui_id = uuid::Uuid::new_v4();
        let mut view = super::View {
            pending_share: Some(super::PendingShare {
                id: share_id,
                destination: super::sessions::ShareDestination::Gist,
                path: Default::default(),
                workspace: Default::default(),
                started: std::time::Instant::now(),
            }),
            ..Default::default()
        };
        assert!(view.share_blocks_input());
        assert!(view.take_share_response(&json!({"type":"response","command":"get_share_context","id":uuid::Uuid::new_v4(),"success":true})).is_none());
        assert!(view.ui_request(&json!({"type":"extension_ui_request","id":ui_id,"method":"input","title":"Startup question"})).unwrap().is_none());
        assert!(!view.share_blocks_input());
        let dialog = view.dialogs.front_mut().unwrap();
        assert_eq!(dialog.id, ui_id);
        dialog.paste("answer");
        let response = dialog.input(
            KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
            &super::Keys::default(),
        );
        assert!(matches!(response, Some(pi_rs::UiResponse::Text(value)) if value == "answer"));
        view.dialogs.pop_front();
        assert!(view.share_blocks_input());
        let (pending, snapshot) = view.take_share_response(&json!({"type":"response","command":"get_share_context","id":share_id,"success":false})).unwrap();
        assert_eq!(pending.id, share_id);
        assert!(snapshot.is_none());
        assert!(view.pending_share.is_none());
    }

    #[test]
    fn thinking_level_typeahead_waits_for_discovery_and_escape_discards_it() {
        use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
        use std::collections::VecDeque;
        let mut pending = VecDeque::new();
        let typed = [
            Event::Key(KeyEvent::new(KeyCode::Char('C'), KeyModifiers::NONE)),
            Event::Paste("lear".into()),
            Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
        ];
        for event in &typed {
            assert!(super::buffer_thinking_level_input(
                &mut pending,
                event,
                false
            ));
        }
        assert_eq!(pending.iter().cloned().collect::<Vec<_>>(), typed);
        assert_eq!(
            super::next_thinking_level_input(&mut pending, true, false, false),
            None
        );
        assert_eq!(
            super::next_thinking_level_input(&mut pending, false, true, true),
            None
        );
        for event in &typed {
            assert_eq!(
                super::next_thinking_level_input(&mut pending, false, true, false),
                Some(event.clone())
            );
        }
        assert!(super::buffer_thinking_level_input(
            &mut pending,
            &typed[0],
            false
        ));
        let escape = Event::Key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
        assert!(!super::buffer_thinking_level_input(
            &mut pending,
            &escape,
            true
        ));
        assert!(pending.is_empty());
        assert!(super::buffer_thinking_level_input(
            &mut pending,
            &typed[0],
            false
        ));
        let ctrl_c = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
        assert!(super::Keys::default().matches("tui.select.cancel", ctrl_c));
        assert!(!super::buffer_thinking_level_input(
            &mut pending,
            &Event::Key(ctrl_c),
            true
        ));
        assert!(pending.is_empty());
        assert!(!super::buffer_thinking_level_input(
            &mut pending,
            &Event::Resize(80, 24),
            false
        ));
    }

    #[test]
    fn thinking_typeahead_does_not_escape_an_abandoned_picker() {
        use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
        use std::collections::VecDeque;
        let enter = Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        let extra = Event::Key(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE));
        let mut pending = VecDeque::from([enter.clone(), extra.clone()]);
        // Enter selects a level and closes the level picker.
        assert_eq!(
            super::next_thinking_level_input(&mut pending, false, true, false),
            Some(enter)
        );
        assert_eq!(
            super::next_thinking_level_input(&mut pending, false, false, false),
            None
        );
        assert!(pending.is_empty());
        // A new picker must never receive input left by a cancelled discovery.
        pending.push_back(extra);
        assert_eq!(
            super::next_thinking_level_input(&mut pending, false, false, false),
            None
        );
        assert_eq!(
            super::next_thinking_level_input(&mut pending, false, true, false),
            None
        );
    }

    #[test]
    fn explicit_dequeue_reports_empty_and_restored_queues_without_losing_draft() {
        let mut view = View::default();
        view.editor.replace("draft".to_owned());
        view.editor.cursor = 2;

        let empty = uuid::Uuid::new_v4();
        let restored = uuid::Uuid::new_v4();
        view.queue_restores.insert(empty, true);
        view.queue_restores.insert(restored, true);
        view.complete_queue_restore(
            json!({"id":empty,"success":true,"data":{"messages":[]}}),
            Some(TuiMode::Fullscreen),
        );

        assert_eq!(view.editor.text, "draft");
        assert_eq!(view.editor.cursor, 2);
        assert!(matches!(
            view.lines.last(),
            Some(Entry::Status(text)) if text == "No queued messages to restore"
        ));

        let image = pi_rs::ImageContent {
            data: "AA==".into(),
            mime_type: "image/png".into(),
        };
        let message = |kind, content: &str, images| pi_rs::QueuedMessage {
            input: pi_rs::QueuedInput {
                id: uuid::Uuid::new_v4(),
                kind,
                content: content.to_owned(),
            },
            images,
        };
        let messages = [
            message(pi_rs::InputKind::FollowUp, "follow-up", vec![]),
            message(pi_rs::InputKind::Steer, "steer", vec![image.clone()]),
        ];
        view.complete_queue_restore(
            json!({"id":restored,"success":true,"data":{"messages":messages}}),
            Some(TuiMode::Fullscreen),
        );
        assert_eq!(view.editor.text, "steer\n\nfollow-up\n\ndraft");
        assert_eq!(view.draft_images, [image]);
        assert!(view.queue_restores.is_empty());
        assert!(matches!(
            view.lines.as_slice(),
            [Entry::Status(text)] if text == "Restored 2 queued messages to editor"
        ));
    }

    #[test]
    fn queued_escape_wins_over_ready_new_session() {
        use clap::Parser;
        use std::collections::VecDeque;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("new.jsonl");
        let mut next = super::Cli::parse_from(["pi"]);
        next.session = path.clone();
        next.session_transition = Some(pi_rs::SessionStartReason::New);
        let (sender, receiver) = std::sync::mpsc::channel();
        sender.send(Ok::<_, pi_rs::Error>(next)).unwrap();
        let ready = receiver.try_recv().unwrap().unwrap();
        let mut input = VecDeque::from([crate::ui::input::InputEvent::Event(
            crossterm::event::Event::Key(crossterm::event::KeyEvent::new(
                crossterm::event::KeyCode::Esc,
                crossterm::event::KeyModifiers::NONE,
            )),
        )]);
        let mut preserved = VecDeque::new();
        let cancelled =
            super::queued_transition_cancel(&mut preserved, |_| Ok(input.pop_front())).unwrap();
        if !cancelled {
            super::apply_session(
                &mut super::Cli::parse_from(["pi"]),
                &mut super::View::default(),
                ready,
            )
            .unwrap();
        }
        assert!(cancelled);
        assert!(!path.exists());
    }

    #[test]
    fn cancelled_new_session_does_not_create_a_journal_after_discovery() {
        use clap::Parser;
        use std::io::{Read, Write};
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("work");
        std::fs::create_dir_all(workspace.join(".pi")).unwrap();
        std::fs::write(
            workspace.join(".pi/settings.json"),
            r#"{"enabledModels":["ollama/dynamic"]}"#,
        )
        .unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let (accepted, ready) = std::sync::mpsc::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut buf = [0; 2048];
            let _ = socket.read(&mut buf).unwrap();
            accepted.send(()).unwrap();
            gate.recv_timeout(Duration::from_secs(5)).unwrap();
            let body = r#"{"data":[{"id":"dynamic"}]}"#;
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });
        let mut args = super::Cli::parse_from(["pi", "--offline"]);
        args.workspace = workspace.clone();
        args.session = root.path().join("current.jsonl");
        args.session_dir = Some(root.path().join("sessions"));
        args.trust = true;
        args.settings = super::super::config::Settings::load(&workspace, true).unwrap();
        args.model_profiles = super::super::model_profiles::Profiles::parse(&serde_json::json!({"providers":{"ollama":{"baseUrl":endpoint,"models":[{"id":"alpha"}]}}})).unwrap();
        args.endpoint = args
            .model_profiles
            .endpoint(&super::super::Provider::Ollama)
            .into();
        args.model = "alpha".into();
        args.remember_initial_selection();
        args.selection_discovery_pending = true;
        let mut view = super::View {
            async_transitions: true,
            ..Default::default()
        };
        super::slash("/new", &mut args, &mut view, None).unwrap();
        ready.recv_timeout(Duration::from_secs(3)).unwrap();
        let cancelled = view.pending_transition.take().unwrap();
        release.send(()).unwrap();
        let prepared = cancelled
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap();
        assert!(!prepared.session.exists());
        assert!(!root.path().join("sessions").exists());
        assert_eq!(args.session, root.path().join("current.jsonl"));
        server.join().unwrap();
    }

    #[test]
    fn interactive_workspace_switch_prepares_in_background_before_applying_scope() {
        use clap::Parser;
        use std::io::{Read, Write};
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let launch = root.path().join("launch");
        let target = root.path().join("target");
        std::fs::create_dir_all(&launch).unwrap();
        std::fs::create_dir_all(target.join(".pi")).unwrap();
        std::fs::write(
            target.join(".pi/settings.json"),
            r#"{"enabledModels":["ollama/dynamic"]}"#,
        )
        .unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let (accepted, ready) = std::sync::mpsc::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut buf = [0; 2048];
            let _ = socket.read(&mut buf).unwrap();
            accepted.send(()).unwrap();
            gate.recv_timeout(Duration::from_secs(10)).unwrap();
            let body = r#"{"data":[{"id":"dynamic"}]}"#;
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });
        let path = root.path().join("target.jsonl");
        pi_rs::Session::open(&path)
            .unwrap()
            .set_working_directory(&target)
            .unwrap();
        let mut args = super::Cli::parse_from(["pi", "--offline"]);
        args.workspace = launch;
        args.session = root.path().join("launch.jsonl");
        args.trust = true;
        args.model_profiles = super::super::model_profiles::Profiles::parse(&serde_json::json!({"providers":{"ollama":{"baseUrl":endpoint,"models":[{"id":"alpha"}]}}})).unwrap();
        args.endpoint = args
            .model_profiles
            .endpoint(&super::super::Provider::Ollama)
            .into();
        args.model = "alpha".into();
        args.remember_initial_selection();
        let mut view = super::View {
            async_transitions: true,
            ..Default::default()
        };
        super::switch_session(&mut args, &mut view, path.clone()).unwrap();
        ready.recv_timeout(Duration::from_secs(3)).unwrap();
        assert_eq!(args.model, "alpha");
        assert_ne!(args.session, path);
        assert!(matches!(
            view.pending_transition.as_ref().unwrap().try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        release.send(()).unwrap();
        let next = view
            .pending_transition
            .take()
            .unwrap()
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap();
        super::apply_session(&mut args, &mut view, next).unwrap();
        assert_eq!(args.session, path);
        assert_eq!(args.model, "dynamic");
        server.join().unwrap();
    }

    #[test]
    fn startup_loads_saved_workspace_settings_before_recording_selection() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let launch = directory.path().join("launch");
        let target = directory.path().join("target");
        for (path, level) in [(&launch, "low"), (&target, "high")] {
            std::fs::create_dir_all(path.join(".pi")).unwrap();
            std::fs::write(
                path.join(".pi/settings.json"),
                format!(r#"{{"defaultThinkingLevel":"{level}"}}"#),
            )
            .unwrap();
        }
        let session_path = directory.path().join("session.jsonl");
        let mut session = pi_rs::Session::open(&session_path).unwrap();
        session.set_working_directory(&target).unwrap();
        drop(session);
        let mut args = super::Cli::parse_from(["pi"]);
        args.session = session_path.clone();
        args.workspace = launch.clone();
        args.settings = super::super::config::Settings::load(&launch, true).unwrap();
        args.trust = true;
        args.model = "fixture".into();
        args.thinking = Some("low".into());
        args.remember_initial_selection();
        super::prepare_initial_session(&mut args).unwrap();
        assert_eq!(
            args.workspace.canonicalize().unwrap(),
            target.canonicalize().unwrap()
        );
        assert_eq!(args.thinking.as_deref(), Some("high"));
        let session = pi_rs::Session::open(&session_path).unwrap();
        assert_eq!(
            session.model_selection(),
            Some(("fixture".into(), Some("high".into())))
        );
    }
    #[test]
    fn restore_hides_empty_pi_branch_summaries_without_losing_billing() {
        use super::{Cli, Entry, NoticeKind, SummaryKind, View};
        use clap::Parser;
        use pi_rs::{Event, Session};
        use serde_json::json;

        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("pi.jsonl");
        let entries = [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"root","parentId":null,"message":{"role":"user","content":"root"}}),
            json!({"type":"message","id":"away","parentId":"root","message":{"role":"user","content":"away"}}),
            json!({"type":"branch_summary","id":"billed","parentId":"root","fromId":"away","summary":"","usage":{"input":2,"output":1,"cost":{"total":0.125}}}),
            json!({"type":"branch_summary","id":"empty","parentId":"billed","fromId":"away","summary":""}),
            json!({"type":"branch_summary","id":"sibling","parentId":"root","fromId":"away","summary":" ","usage":{"input":4,"output":2,"cost":{"total":0.25}}}),
            json!({"type":"message","id":"leaf","parentId":"empty","message":{"role":"user","content":"continuation"}}),
        ];
        std::fs::write(
            &source,
            entries
                .iter()
                .map(|entry| format!("{entry}\n"))
                .collect::<String>(),
        )
        .unwrap();
        let imported = super::super::session_import::read(&source).unwrap();
        let path = directory.path().join("native.jsonl");
        imported.export_jsonl(&path).unwrap();
        let mut session = Session::open(&path).unwrap();
        let leaf = session.head();
        let branch = session.branch();
        let summaries: Vec<_> = branch
            .into_iter()
            .filter(|record| matches!(&record.event, Event::BranchSummary { summary, .. } if summary.is_empty()))
            .collect();
        assert_eq!(summaries.len(), 2);
        let billed = summaries[0];
        let (usage, metadata) = billed.summary_usage(session.records()).unwrap();
        assert_eq!((usage.input_tokens, usage.output_tokens), (2, 1));
        assert_eq!(
            metadata
                .and_then(|details| details.metadata.cost_usd)
                .and_then(|cost| cost.as_f64()),
            Some(0.125)
        );
        assert_eq!(session.statistics().cost, Some(0.375));

        let native_summary = summaries[1].clone();
        let args = Cli::parse_from(["pi", "--offline"]);
        let mut view = View::default();
        let summary_count = |view: &View| {
            view.lines
                .iter()
                .filter(|entry| {
                    matches!(
                        entry,
                        Entry::Summary {
                            kind: SummaryKind::Branch,
                            ..
                        }
                    )
                })
                .count()
        };
        let billing_count = |view: &View| {
            view.lines
                .iter()
                .filter(|entry| {
                    matches!(
                        entry,
                        Entry::TranscriptNotice {
                            kind: NoticeKind::CompactionCosts,
                            ..
                        }
                    )
                })
                .count()
        };
        view.restore_session(&args, &session).unwrap();
        assert_eq!((summary_count(&view), billing_count(&view)), (0, 0));

        let sibling = session.records().iter().find(|record| {
            matches!(&record.event, Event::BranchSummary { summary, .. } if summary == " ")
        }).unwrap().id;
        session.checkout(sibling).unwrap();
        view.restore_session(&args, &session).unwrap();
        assert_eq!((summary_count(&view), billing_count(&view)), (1, 1));

        session.checkout(leaf).unwrap();
        view.restore_session(&args, &session).unwrap();
        assert_eq!((summary_count(&view), billing_count(&view)), (0, 0));
        assert_eq!(session.statistics().cost, Some(0.375));

        session.checkout(native_summary.parent.unwrap()).unwrap();
        let mut records = session.records().to_vec();
        let metadata = records
            .iter()
            .filter_map(|record| {
                session
                    .record_metadata(record.id)
                    .cloned()
                    .map(|metadata| (record.id, metadata))
            })
            .collect();
        let native_id = records.len() as u64 + 1;
        records.push(pi_rs::Record {
            id: native_id,
            version: records.last().unwrap().version,
            ..native_summary
        });
        let mixed = Session::from_records_with_metadata(records, metadata).unwrap();
        view.restore_session(&args, &mixed).unwrap();
        assert_eq!((summary_count(&view), billing_count(&view)), (1, 0));
    }

    #[test]
    fn imported_branch_checkout_fork_and_switch_restore_selection() {
        use clap::Parser;
        use serde_json::json;

        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("pi.jsonl");
        let entries = [
            json!({"type":"session","version":3}),
            json!({"type":"model_change","id":"a","parentId":null,"provider":"ollama","modelId":"model-a"}),
            json!({"type":"message","id":"u1","parentId":"a","message":{"role":"user","content":"first"}}),
            json!({"type":"message","id":"b","parentId":"u1","message":{"role":"assistant","provider":"ollama","model":"model-b","content":[]}}),
            json!({"type":"message","id":"u2","parentId":"b","message":{"role":"user","content":"second"}}),
        ];
        std::fs::write(
            &source,
            entries.iter().map(|e| format!("{e}\n")).collect::<String>(),
        )
        .unwrap();
        let imported = super::super::session_import::read(&source).unwrap();
        let first = imported
            .records()
            .iter()
            .find(|r| matches!(&r.event, pi_rs::Event::User { content, .. } if content == "first"))
            .unwrap()
            .id;
        let second = imported
            .records()
            .iter()
            .find(|r| matches!(&r.event, pi_rs::Event::User { content, .. } if content == "second"))
            .unwrap()
            .id;
        let session_path = directory.path().join("native.jsonl");
        imported.export_jsonl(&session_path).unwrap();

        let mut args = super::Cli::parse_from(["pi"]);
        args.workspace = directory.path().into();
        args.session_dir = Some(directory.path().into());
        args.session = session_path;
        args.model = "initial".into();
        args.discovered_models = vec![
            ("ollama".into(), "model-a".into()),
            ("ollama".into(), "model-b".into()),
        ];
        args.no_trust = true;
        args.remember_initial_selection();
        let mut view = super::View::default();
        super::slash(&format!("/checkout {second}"), &mut args, &mut view, None).unwrap();
        assert_eq!(args.model, "model-b");
        super::slash(&format!("/checkout {first}"), &mut args, &mut view, None).unwrap();
        assert_eq!(args.model, "model-a");
        super::slash(&format!("/checkout {second}"), &mut args, &mut view, None).unwrap();
        super::slash(&format!("/fork {first}"), &mut args, &mut view, None).unwrap();
        assert_eq!(args.model, "model-a");

        let invalid_source = directory.path().join("invalid-pi.jsonl");
        let invalid = [
            json!({"type":"session","version":3}),
            json!({"type":"thinking_level_change","id":"t","parentId":null,"thinkingLevel":"high"}),
            json!({"type":"message","id":"m","parentId":"t","message":{"role":"assistant","model":"missing-provider","content":[]}}),
        ];
        std::fs::write(
            &invalid_source,
            invalid.iter().map(|e| format!("{e}\n")).collect::<String>(),
        )
        .unwrap();
        let invalid_session = directory.path().join("invalid-native.jsonl");
        super::super::session_import::read(&invalid_source)
            .unwrap()
            .export_jsonl(&invalid_session)
            .unwrap();
        super::switch_session(&mut args, &mut view, invalid_session).unwrap();
        assert_eq!(args.model, "initial");
        assert_eq!(args.thinking.as_deref(), Some("high"));
    }
    #[test]
    fn native_autocomplete_stacks_catalogs_applies_values_and_restores_fallback() {
        use super::*;
        use clap::Parser;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

        fn register(view: &mut View, key: &str, provider: Value) {
            view.ui_request(&json!({
                "id": uuid::Uuid::new_v4(),
                "method": "setAutocompleteProvider",
                "key": key,
                "provider": provider,
            }))
            .unwrap();
        }

        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("example.txt"), "").unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        let mut view = View::default();
        register(
            &mut view,
            "first",
            json!({"trigger":"#", "items":[
                {"value":"#123", "label":"Issue 123", "description":"First provider"},
                {"value":"#456"},
            ]}),
        );
        register(
            &mut view,
            "second",
            json!({"trigger":"#", "items":[{"value":"#124"}]}),
        );

        // Replacing the first provider leaves the second provider on top.
        register(
            &mut view,
            "first",
            json!({"trigger":"#", "items":[
                {"value":"#123", "label":"Issue 123"},
                {"value":"#456"},
            ]}),
        );

        view.editor.replace("日本 #1 tail".into());
        view.editor.cursor = "日本 #1".len();
        assert!(complete_extension_input(&args, &mut view, false));
        let Input::Select(Selection::Completion { range, text, .. }) =
            view.picker.take().unwrap().input(
                KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE),
                &Keys::default(),
            )
        else {
            panic!("expected extension completion");
        };
        assert_eq!(text, "#124");
        insert_completion(&mut view, range, &text);
        assert_eq!(view.editor.text, "日本 #124 tail");
        assert_eq!(view.editor.cursor, "日本 #124".len());

        view.editor.replace("#4".into());
        complete_input(&args, &mut view);
        assert_eq!(view.editor.text, "#456");

        view.editor.replace("#".into());
        assert!(complete_extension_input(&args, &mut view, false));
        register(&mut view, "second", Value::Null);
        assert!(view.picker.is_none());
        view.editor.replace("#1".into());
        complete_input(&args, &mut view);
        assert_eq!(view.editor.text, "#123");

        view.editor.replace("/hotk".into());
        complete_input(&args, &mut view);
        assert_eq!(view.editor.text, "/hotkeys");
        view.editor.replace("@exa".into());
        complete_input(&args, &mut view);
        assert_eq!(view.editor.text, "@example.txt");

        assert!(view.clear_extension_chrome());
        view.editor.replace("#".into());
        assert!(!complete_extension_input(&args, &mut view, false));
    }

    #[test]
    fn prompt_completion_displays_argument_hint_without_inserting_it() {
        use super::*;
        use clap::Parser;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let directory = tempfile::tempdir().unwrap();
        let prompts = directory.path().join("prompts");
        std::fs::create_dir(&prompts).unwrap();
        std::fs::write(
            prompts.join("audit.md"),
            "---\ndescription: Inspect changes\nargument-hint: |-\n  <path>\n  [focus]\n---\nReview $1",
        )
        .unwrap();
        std::fs::write(prompts.join("author.md"), "Write text").unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-prompt-templates",
            "--prompt-template",
            prompts.to_str().unwrap(),
        ]);
        args.workspace = directory.path().to_owned();
        let mut view = View {
            resources: super::super::resources::Resources::load(&args).unwrap(),
            ..View::default()
        };
        view.editor.replace("/au".into());
        complete_input(&args, &mut view);
        let picker = view.picker.as_mut().expect("multiple matching commands");
        let keys = crate::ui::keys::Keys::default();
        let lines = picker.render(&crate::ui::theme::Theme::system(), 100, 20, &keys);
        let rendered = lines
            .iter()
            .flat_map(|line| line.spans.iter().map(|span| span.text.as_str()))
            .collect::<String>();
        assert!(
            rendered.contains("<path> [focus] — Inspect changes"),
            "{rendered}"
        );
        let input = picker.input(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), &keys);
        assert!(
            matches!(input, crate::ui::picker::Input::Select(crate::ui::picker::Selection::Completion { text, .. }) if text == "/audit")
        );
    }

    #[test]
    fn builtin_completion_covers_every_upstream_command() {
        use super::*;
        use clap::Parser;
        let args = Cli::parse_from(["pi"]);
        let mut view = View::default();
        view.editor.replace("/".into());
        let (_, suggestions) = builtin_candidates(&args, &view.editor, &view.resources, true)
            .expect("built-in command suggestions");
        // Upstream's BUILTIN_SLASH_COMMANDS at 8d3d0b452.
        for command in [
            "/settings",
            "/model",
            "/tree",
            "/thinking",
            "/scoped-models",
            "/export",
            "/import",
            "/share",
            "/bug",
            "/copy",
            "/name",
            "/session",
            "/changelog",
            "/hotkeys",
            "/fork",
            "/clone",
            "/trust",
            "/login",
            "/logout",
            "/new",
            "/compact",
            "/resume",
            "/reload",
            "/quit",
        ] {
            let found = suggestions
                .iter()
                .find(|item| item.value == command)
                .unwrap_or_else(|| panic!("missing built-in command {command}"));
            assert!(
                found
                    .description
                    .as_deref()
                    .is_some_and(|text| !text.is_empty())
            );
        }

        view.editor.replace("/think".into());
        complete_input(&args, &mut view);
        assert_eq!(view.editor.text, "/thinking");
    }

    #[test]
    fn builtin_completion_never_uses_same_named_template_metadata() {
        use super::*;
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let prompts = directory.path().join("prompts");
        std::fs::create_dir(&prompts).unwrap();
        std::fs::write(
            prompts.join("model.md"),
            "---\ndescription: Wrong template\nargument-hint: '<wrong>'\n---\nText",
        )
        .unwrap();
        std::fs::write(prompts.join("models.md"), "Other").unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-prompt-templates",
            "--prompt-template",
            prompts.to_str().unwrap(),
        ]);
        args.workspace = directory.path().to_owned();
        let mut view = View {
            resources: super::super::resources::Resources::load(&args).unwrap(),
            ..View::default()
        };
        view.editor.replace("/mo".into());
        complete_input(&args, &mut view);
        let picker = view.picker.as_mut().unwrap();
        let keys = crate::ui::keys::Keys::default();
        let lines = picker.render(&crate::ui::theme::Theme::system(), 100, 20, &keys);
        let rendered = lines
            .iter()
            .flat_map(|line| line.spans.iter().map(|span| span.text.as_str()))
            .collect::<String>();
        assert!(rendered.contains("/model"));
        assert!(rendered.contains("<provider/model> — Select a model"));
        assert!(!rendered.contains("<wrong>"));
        assert!(!rendered.contains("Wrong template"));
        let input = picker.input(
            crossterm::event::KeyEvent::new(
                crossterm::event::KeyCode::Enter,
                crossterm::event::KeyModifiers::NONE,
            ),
            &keys,
        );
        assert!(
            matches!(input, crate::ui::picker::Input::Select(crate::ui::picker::Selection::Completion { text, .. }) if text == "/model")
        );
    }

    #[cfg(unix)]
    #[test]
    fn skill_completion_wins_over_same_named_template_metadata() {
        use super::*;
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let prompts = directory.path().join("prompts");
        let skill = directory.path().join("skills/review");
        std::fs::create_dir_all(&prompts).unwrap();
        std::fs::create_dir_all(&skill).unwrap();
        std::fs::write(
            skill.join("SKILL.md"),
            "---\nname: review\ndescription: Review skill\n---\nSkill body",
        )
        .unwrap();
        std::fs::write(
            prompts.join("skill:review.md"),
            "---\ndescription: Wrong template\nargument-hint: '<wrong>'\n---\nWrong body",
        )
        .unwrap();
        std::fs::write(prompts.join("skill:reviewer.md"), "Other").unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-prompt-templates",
            "--no-skills",
            "--prompt-template",
            prompts.to_str().unwrap(),
            "--skill",
            skill.to_str().unwrap(),
        ]);
        args.workspace = directory.path().to_owned();
        let mut view = View {
            resources: super::super::resources::Resources::load(&args).unwrap(),
            ..View::default()
        };
        assert!(
            view.resources
                .expand("/skill:review")
                .unwrap()
                .contains("Skill body")
        );
        view.editor.replace("/skill:rev".into());
        complete_input(&args, &mut view);
        let picker = view.picker.as_mut().unwrap();
        let keys = crate::ui::keys::Keys::default();
        let lines = picker.render(&crate::ui::theme::Theme::system(), 100, 20, &keys);
        let rendered = lines
            .iter()
            .flat_map(|line| line.spans.iter().map(|span| span.text.as_str()))
            .collect::<String>();
        assert!(rendered.contains("/skill:review"));
        assert!(!rendered.contains("<wrong>"));
        assert!(!rendered.contains("Wrong template"));
        let input = picker.input(
            crossterm::event::KeyEvent::new(
                crossterm::event::KeyCode::Enter,
                crossterm::event::KeyModifiers::NONE,
            ),
            &keys,
        );
        assert!(
            matches!(input, crate::ui::picker::Input::Select(crate::ui::picker::Selection::Completion { text, description: None, .. }) if text == "/skill:review")
        );
    }

    #[test]
    fn shell_progress_warns_without_hiding_output_and_replaces_stale_paths() {
        use super::*;

        for (tool_name, tracked) in [("bash", true), ("powershell", false)] {
            let mut view = View::default();
            let operation_id = uuid::Uuid::new_v4();
            let operation = operation_id.to_string();
            view.add_tool(
                &pi_rs::Invocation {
                    operation_id,
                    call: pi_rs::ToolCall {
                        id: "shell-call".into(),
                        name: tool_name.into(),
                        arguments: "{}".into(),
                    },
                },
                tracked.then_some(1),
            );
            if tracked {
                view.track_tool_render(&operation, 2, true);
            }
            let update = |details| {
                json!({
                    "type":"tool_execution_update",
                    "toolCallId":"shell-call",
                    "toolName":tool_name,
                    "partialResult":{"content":[{"type":"text","text":"working"}],"details":details}
                })
            };
            let text = |view: &View, expanded| {
                view.lines[0]
                    .render(&Theme::system(), 120, expanded, true, Default::default())
                    .into_iter()
                    .flat_map(|line| line.spans)
                    .map(|span| span.text)
                    .collect::<String>()
            };
            view.receive(&update(json!({
                "fullOutputPath":"/tmp/spill",
                "truncation":{"truncated":true,"truncatedBy":"lines","outputLines":10,"totalLines":14}
            })));
            for expanded in [false, true] {
                let rendered = text(&view, expanded);
                assert!(rendered.contains("working"), "{rendered}");
                assert!(
                    rendered
                        .contains("[Full output: /tmp/spill. Truncated: showing 10 of 14 lines]"),
                    "{rendered}"
                );
            }
            view.receive(&update(json!({
                "fullOutputError":"missing file",
                "truncation":{"truncated":true,"truncatedBy":"bytes","outputLines":10,"maxBytes":51200}
            })));
            let rendered = text(&view, false);
            assert!(rendered.contains("[Could not save the full output: missing file. Truncated: 10 lines shown (50.0KB limit)]"), "{rendered}");
            assert!(!rendered.contains("/tmp/spill"), "{rendered}");

            let Entry::Tool { rendered, .. } = &mut view.lines[0] else {
                unreachable!("the progress update belongs to the shell row");
            };
            *rendered = Some(std::sync::Arc::new(pi_rs::RenderedTool {
                result: Some(pi_rs::RenderedExtensionRows {
                    lines: vec![vec![pi_rs::UiComponentSpan {
                        text: "missing file (custom renderer)".into(),
                        ..Default::default()
                    }]],
                    ..Default::default()
                }),
                ..Default::default()
            }));
            assert_eq!(text(&view, false).matches("missing file").count(), 1);

            let Entry::Tool { rendered, .. } = &mut view.lines[0] else {
                unreachable!("the custom result belongs to the shell row");
            };
            *rendered = None;
            view.finish_tool(&operation, &pi_rs::Outcome::Succeeded("done".into()), None);
            let finished = text(&view, false);
            assert!(finished.contains("done"), "{finished}");
            assert!(!finished.contains("missing file"), "{finished}");
        }
    }

    #[test]
    fn mcp_tool_progress_renders_in_pending_row_until_final_result() {
        use super::*;

        let mut view = View::default();
        view.receive(&json!({"type":"record","record":{"event":{"type":"assistant","content":"","invocations":[
            {"operation_id":"run","call":{"id":"call","name":"mcp__fixture__work","arguments":"{}"}},
            {"operation_id":"other","call":{"id":"other","name":"mcp__fixture__work","arguments":"{}"}}
        ]}}}));
        let update = json!({
            "type": "tool_execution_update",
            "toolCallId": "call",
            "toolName": "mcp__fixture__work",
            "partialResult": {"content": [{"type":"text","text":"working\u{1b}[31m"}]},
        });
        view.receive(&update);
        let theme = crate::ui::theme::Theme::system();
        let pending = view.lines[0].render(&theme, 80, false, true, Default::default());
        assert!(
            pending
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.text == "working")
        );
        assert!(matches!(view.lines[1], Entry::Tool { ref output, .. } if output.is_empty()));
        view.receive(&json!({"type":"record","record":{"event":{
            "type":"tool_finished","operation_id":"run","outcome":{"status":"succeeded","detail":"done"}
        }}}));
        view.receive(&update);
        assert!(
            matches!(view.lines[0], Entry::Tool { ref output, finished: true, .. } if output == "done")
        );
    }

    #[test]
    fn edit_preview_releases_on_a_visible_row_or_when_a_modal_covers_it() {
        use super::*;

        let operation = uuid::Uuid::new_v4();
        let mut view = View::default();
        view.receive(&json!({"type":"record","record":{"event":{"type":"assistant","invocations":[
            {"operation_id":operation.to_string(),"call":{"id":"call","name":"edit","arguments":"{}"}}
        ]}}}));
        view.receive(&json!({
            "type":"internal_edit_preview","operationId":operation.to_string(),
            "text":"-1 before\n+1 after","awaitFrame":true
        }));
        let theme = crate::ui::theme::Theme::system();
        let render =
            |view: &View| view.lines[0].render(&theme, 80, false, true, Default::default());
        let mut active = render(&view);
        assert!(
            active
                .iter()
                .any(|line| line.edit_preview_frame == Some(operation))
        );
        let overlay = vec![Line::default(); active.len()];
        View::apply_regular_overlay(&mut active, overlay, 80);
        assert!(View::take_ready_edit_previews(&mut view.lines, &active, false).is_empty());

        let uncovered = render(&view);
        assert_eq!(
            View::take_ready_edit_previews(&mut view.lines, &uncovered, false),
            BTreeSet::from([operation])
        );
        view.receive(&json!({
            "type":"internal_edit_preview","operationId":operation.to_string(),
            "text":"-1 before\n+1 after","awaitFrame":true
        }));
        assert_eq!(
            View::take_ready_edit_previews(&mut view.lines, &active, true),
            BTreeSet::from([operation])
        );
        let next = render(&view);
        assert!(View::take_ready_edit_previews(&mut view.lines, &next, false).is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn four_row_fullscreen_keeps_focused_controls_visible() {
        use super::*;
        use clap::Parser;

        let args = Cli::parse_from(["pi", "--offline", "--tui-mode", "fullscreen"]);
        let theme = Theme::system();
        let keys = Keys::default();
        let moves = regex::Regex::new(r"\x1b\[(\d+);\d+H").unwrap();
        let draw = |view: &mut View| {
            let mut output = Vec::new();
            view.draw_fullscreen(&args, &theme, false, &keys, || Ok((80, 4)), || &mut output)
                .unwrap();
            let output = String::from_utf8(output).unwrap();
            assert!(
                moves.captures_iter(&output).all(|position| {
                    (1..=4).contains(&position[1].parse::<u16>().unwrap())
                }),
                "{output:?}"
            );
            crate::ui::render::strip_shell_ansi(&output)
        };
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        let mut view = View::default();
        view.editor.replace("saved draft".into());
        let id = uuid::Uuid::new_v4();
        let request = json!({
            "type": "extension_ui_request", "id": id, "method": "confirm",
            "title": "Continue?", "message": "Overwrite sample.txt?"
        });
        assert!(view.ui_request(&request).unwrap().is_none());

        let frame = draw(&mut view);
        assert!(frame.contains("Continue?"), "{frame:?}");
        assert!(frame.contains("Overwrite sample.txt?"), "{frame:?}");
        let mut spaced = View::default();
        let mut spaced_request = request.clone();
        spaced_request["message"] = json!("\n   \nOverwrite sample.txt?");
        assert!(spaced.ui_request(&spaced_request).unwrap().is_none());
        let spaced_frame = draw(&mut spaced);
        assert!(
            spaced_frame.contains("Overwrite sample.txt?"),
            "{spaced_frame:?}"
        );
        assert!(spaced_frame.contains("› Yes    No"), "{spaced_frame:?}");
        assert!(frame.contains("› Yes    No"), "{frame:?}");
        assert!(!frame.contains("Enter confirm"), "{frame:?}");
        assert!(
            view.dialog_mut()
                .unwrap()
                .input(key(KeyCode::Right), &keys)
                .is_none()
        );
        let frame = draw(&mut view);
        assert!(frame.contains("Yes  › No"), "{frame:?}");
        assert_eq!(
            view.dialog_mut().unwrap().input(key(KeyCode::Enter), &keys),
            Some(pi_rs::UiResponse::Confirmed(false))
        );
        view.cancel_extension_dialog(&request["id"]);

        view.picker = Some(Picker::new(
            "Report",
            vec![Item {
                label: "Cancel report".into(),
                selection: Selection::CancelBugReport,
            }],
        ));
        let frame = draw(&mut view);
        assert!(frame.contains("Cancel report"), "{frame:?}");
        view.picker = None;

        view.search = Some(Search::default());
        let frame = draw(&mut view);
        assert!(frame.contains("Find in transcript"), "{frame:?}");
        assert!(frame.contains("┘"), "{frame:?}");
        view.search = None;

        let frame = draw(&mut view);
        assert!(frame.contains("saved draft"), "{frame:?}");
    }

    #[cfg(unix)]
    #[test]
    fn fullscreen_edit_preview_waits_for_a_visible_frame_after_a_resize() {
        use super::*;
        use clap::Parser;

        let args = Cli::parse_from(["pi", "--offline", "--tui-mode", "fullscreen"]);
        let theme = Theme::system();
        let keys = Keys::default();
        let operation = uuid::Uuid::new_v4();
        let mut view = View::default();
        view.receive(&json!({"type":"record","record":{"event":{"type":"assistant","invocations":[
            {"operation_id":operation,"call":{"id":"call","name":"edit","arguments":"{}"}}
        ]}}}));
        view.receive(&json!({
            "type":"internal_edit_preview","operationId":operation,
            "authorizedArgs":true,"path":"sample.txt","awaitFrame":true,
            "text":"-1 before\n+1 after"
        }));

        let size = Cell::new((80, 4));
        let draw = |view: &mut View, resize_before_output| {
            let mut output = Vec::new();
            let size_queries = Cell::new(0);
            let frame = view
                .draw_fullscreen(
                    &args,
                    &theme,
                    true,
                    &keys,
                    || {
                        size_queries.set(size_queries.get() + 1);
                        Ok(size.get())
                    },
                    || {
                        // The layout is complete, but the frame has yet to be written.
                        if let Some(new_size) = resize_before_output {
                            size.set(new_size);
                        }
                        &mut output
                    },
                )
                .unwrap();
            (frame, String::from_utf8(output).unwrap(), size_queries.get())
        };

        let (stale, output, _) = draw(&mut view, Some((80, 1)));
        assert!(output.contains("sample.txt"));
        assert!(stale.ready_edit_previews.is_empty());
        assert!(stale.redraw);

        for height in [1, 2] {
            size.set((80, height));
            let (too_short, output, _) = draw(&mut view, None);
            assert!(!output.contains("sample.txt"));
            assert!(too_short.ready_edit_previews.is_empty());
            assert!(!too_short.redraw);
        }

        size.set((80, 3));
        let (visible, output, _) = draw(&mut view, None);
        assert!(output.contains("sample.txt"));
        assert_eq!(visible.ready_edit_previews, BTreeSet::from([operation]));
        assert!(!visible.redraw);

        let (next, _, size_queries) = draw(&mut view, None);
        assert!(next.ready_edit_previews.is_empty());
        assert_eq!(size_queries, 1);
    }

    #[test]
    fn fullscreen_edit_preview_acknowledges_the_best_frame_even_at_one_column() {
        use super::*;

        let operation = uuid::Uuid::new_v4();
        let mut view = View::default();
        view.receive(&json!({"type":"record","record":{"event":{"type":"assistant","invocations":[
            {"operation_id":operation,"call":{"id":"call","name":"edit","arguments":"{}"}}
        ]}}}));
        let theme = Theme::system();
        for (width, heading) in [(10, "sample.txt"), (1, "…")] {
            view.receive(&json!({
                "type":"internal_edit_preview","operationId":operation,
                "authorizedArgs":true,"path":"sample.txt","awaitFrame":true,
                "isError":true,"text":"stream did not contain valid UTF-8"
            }));
            let lines = view.lines[0].render(
                &theme,
                width,
                false,
                true,
                TranscriptOptions {
                    edit_preview_height: Some(1),
                    ..Default::default()
                },
            );
            let top = View::fullscreen_edit_preview_top(&lines, lines.len() - 1, 1);
            let row: String = lines[top]
                .spans
                .iter()
                .map(|span| span.text.as_str())
                .collect();
            assert_eq!(row, heading);
            assert_eq!(
                View::take_ready_edit_previews(&mut view.lines, &lines[top..top + 1], false),
                BTreeSet::from([operation])
            );
        }
    }

    #[test]
    fn fullscreen_edit_preview_acks_the_standard_heading_when_the_custom_call_is_blank() {
        use super::*;

        let theme = Theme::system();
        for call in [
            json!({"lines":[]}),
            json!({"lines":[[]]}),
            json!({"lines":[[{"text":" \t\u{3000}"}]]}),
        ] {
            let operation = uuid::Uuid::new_v4();
            let mut view = View::default();
            view.receive(&json!({"type":"record","record":{"event":{"type":"assistant","invocations":[
                {"operation_id":operation,"call":{"id":"call","name":"edit","arguments":"{}"}}
            ]}}}));
            view.receive(&json!({
                "type":"internal_edit_preview","operationId":operation,
                "authorizedArgs":true,"path":"sample.txt","awaitFrame":true,
                "text":"-1 before\n+1 after"
            }));
            let Entry::Tool { rendered, .. } = &mut view.lines[0] else {
                panic!("expected an edit tool entry");
            };
            *rendered = Some(std::sync::Arc::new(pi_rs::RenderedTool {
                call: Some(serde_json::from_value(call).unwrap()),
                ..Default::default()
            }));
            let render = |height| {
                view.lines[0].render(
                    &theme,
                    80,
                    false,
                    true,
                    TranscriptOptions {
                        edit_preview_height: Some(height),
                        ..Default::default()
                    },
                )
            };

            let lines = render(4);
            let first = lines
                .iter()
                .position(|line| line.edit_preview_frame == Some(operation))
                .unwrap();
            // The spacer between the heading and the diff carries no frame ID.
            assert_eq!(lines[first + 1].edit_preview_frame, None);
            assert_eq!(lines[first + 3].edit_preview_frame, Some(operation));
            assert_eq!(
                View::fullscreen_edit_preview_top(&lines, first - 1, 4),
                first
            );

            let lines = render(1);
            let top = View::fullscreen_edit_preview_top(&lines, lines.len() - 1, 1);
            let row: String = lines[top]
                .spans
                .iter()
                .map(|span| span.text.as_str())
                .collect();
            assert_eq!(row, "edit sample.txt");
            assert_eq!(
                View::take_ready_edit_previews(&mut view.lines, &lines[top..top + 1], false),
                BTreeSet::from([operation])
            );
        }
    }

    #[test]
    fn settled_edit_only_reuses_a_matching_preview_from_its_execution() {
        use super::*;

        // Both executions can produce the same display excerpt.
        let preview = "-1 old\n+1 new\n[Output truncated at 50 KiB]";
        let same = "preview-full-diff-digest";
        let different = "changed-full-diff-digest";
        for (operation, tool, digest, final_diff, keep_preview) in [
            ("edit-op", "edit", Some(same), None, true),
            ("edit-op", "edit", Some(different), None, false),
            ("other", "edit", Some(same), None, false),
            ("edit-op", "replacement", Some(same), None, false),
            ("edit-op", "edit", None, None, false),
            ("edit-op", "edit", Some(same), Some(""), false),
            ("edit-op", "edit", Some(same), Some("+2 final-diff"), false),
        ] {
            let mut view = View::default();
            view.receive(&json!({"type":"record","record":{"event":{"type":"assistant","invocations":[
                {"operation_id":"edit-op","call":{"id":"duplicate","name":tool,"arguments":"{}"}},
                {"operation_id":"other","call":{"id":"duplicate","name":"edit","arguments":"{}"}}
            ]}}}));
            view.receive(&json!({
                "type":"internal_edit_preview","operationId":"edit-op",
                "authorizedArgs":true,"path":"sample.txt","text":preview,"diffSha256":same,
            }));
            if let Some(digest) = digest {
                view.receive(&json!({
                    "type":"internal_edit_execution_diff","operationId":operation,"diffSha256":digest,
                }));
            }
            let outcome = final_diff.map_or_else(
                || pi_rs::Outcome::Succeeded("hook success".into()),
                |diff| pi_rs::Outcome::SucceededWithDetails {
                    output: "hook success".into(),
                    details: json!({"diff":diff}),
                },
            );
            view.finish_tool("edit-op", &outcome, None);
            for expanded in [false, true] {
                let rows =
                    view.lines[0].render(&Theme::system(), 80, expanded, true, Default::default());
                let text: String = rows
                    .iter()
                    .flat_map(|line| &line.spans)
                    .map(|span| span.text.as_str())
                    .collect();
                assert_eq!(
                    text.matches("+1 new").count(),
                    usize::from(keep_preview),
                    "{text}"
                );
                assert_eq!(
                    text.contains("+2 final-diff"),
                    final_diff == Some("+2 final-diff"),
                    "{text}"
                );
                if final_diff.is_none() {
                    assert!(text.contains("hook success"), "{text}");
                }
            }
        }
    }

    #[test]
    fn edit_preview_rewrites_identical_scrollback_for_a_new_frame() {
        use super::*;

        let diff = Line::themed("+1 updated", &Theme::system(), "toolDiffAdded");
        let first = uuid::Uuid::new_v4();
        let second = uuid::Uuid::new_v4();
        let mut regular = RegularState {
            live_prefix: vec![diff.clone()],
            ..Default::default()
        };
        let mut preview = diff.clone();
        preview.edit_preview_frame = Some(first);
        assert!(!regular.live_prefix_matches(std::slice::from_ref(&preview)));

        regular.live_prefix[0] = preview.clone();
        assert!(regular.live_prefix_matches(std::slice::from_ref(&preview)));
        assert!(regular.live_prefix_matches(&[diff]));

        preview.edit_preview_frame = Some(second);
        assert!(!regular.live_prefix_matches(&[preview]));
    }

    #[test]
    fn authorized_edit_preview_falls_back_for_stale_and_unavailable_rendering() {
        use super::*;

        let operation_id = uuid::Uuid::new_v4();
        let operation = operation_id.to_string();
        let mut view = View::default();
        view.add_tool(
            &pi_rs::Invocation {
                operation_id,
                call: pi_rs::ToolCall {
                    id: "call".into(),
                    name: "edit".into(),
                    arguments: r#"{"path":"a.txt"}"#.into(),
                },
            },
            Some(1),
        );
        let (_, _, original) = view.next_journal_tool_render().unwrap();
        let request = uuid::Uuid::new_v4();
        view.tool_render_attempted
            .insert(operation.clone(), original);
        view.tool_render_pending = Some(PendingToolRender {
            request,
            operation: operation.clone(),
            records: original,
            retried: false,
        });
        if let Entry::Tool { rendered, .. } = &mut view.lines[0] {
            *rendered = Some(Default::default());
        }
        view.receive(&json!({
            "type":"internal_edit_preview", "operationId":operation,
            "authorizedArgs":true, "path":"b.txt", "shell":"self", "text":"+1 new", "awaitFrame":true
        }));
        assert!(matches!(&view.lines[0], Entry::Tool { rendered: None, .. }));
        assert!(!view.receive_tool_render(json!({
            "id":request, "rendered":pi_rs::RenderedTool::default(),
        })));
        let (_, _, authorized) = view.next_journal_tool_render().unwrap();
        assert_eq!(
            authorized,
            crate::backend::ToolRenderRecords {
                authorized_edit: true,
                ..original
            }
        );
        let render = |view: &View| {
            view.lines[0].render(
                &Theme::system(),
                80,
                false,
                true,
                TranscriptOptions {
                    padding: 1,
                    ..Default::default()
                },
            )
        };
        let text = |rows: &[Line]| {
            rows.iter()
                .flat_map(|row| &row.spans)
                .map(|span| span.text.as_str())
                .collect::<String>()
        };
        let assert_heading = |view: &View| {
            let rows = render(view);
            assert!(rows.iter().all(|row| row.background.is_none()));
            let heading = rows
                .iter()
                .map(|row| text(std::slice::from_ref(row)))
                .find(|row| row.contains("edit b.txt"))
                .expect("authorized heading");
            assert!(heading.starts_with("edit b.txt"), "{heading}");
            assert!(!text(&rows).contains("a.txt"));
        };
        assert_heading(&view);
        assert!(
            render(&view)
                .iter()
                .any(|row| row.edit_preview_frame == Some(operation_id))
        );

        view.finish_tool(
            &operation,
            &pi_rs::Outcome::Succeeded("committed".into()),
            None,
        );
        view.track_tool_render(&operation, 2, false);
        assert_heading(&view);
        let request_render = |view: &mut View| {
            let (_, _, records) = view.next_journal_tool_render().unwrap();
            assert!(records.authorized_edit && records.result == Some(2));
            let request = uuid::Uuid::new_v4();
            view.tool_render_attempted
                .insert(operation.clone(), records);
            view.tool_render_pending = Some(PendingToolRender {
                request,
                operation: operation.clone(),
                records,
                retried: false,
            });
            request
        };
        let request = request_render(&mut view);
        let custom = pi_rs::RenderedTool {
            shell: pi_rs::ToolRenderShell::SelfFramed,
            call: Some(pi_rs::RenderedExtensionRows {
                lines: vec![vec![pi_rs::UiComponentSpan {
                    text: "custom edit b.txt".into(),
                    ..Default::default()
                }]],
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(view.receive_tool_render(json!({"id":request,"rendered":custom})));
        assert!(text(&render(&view)).contains("custom edit b.txt"));

        view.invalidate_tool_renderings();
        let request = request_render(&mut view);
        let shell_only = pi_rs::RenderedTool {
            shell: pi_rs::ToolRenderShell::SelfFramed,
            ..Default::default()
        };
        assert!(view.receive_tool_render(json!({"id":request,"rendered":shell_only})));
        assert_heading(&view);

        view.invalidate_tool_renderings();
        let request = request_render(&mut view);
        assert!(!view.receive_tool_render(json!({
            "id":request,"available":false,"rendered":null
        })));
        assert!(view.next_journal_tool_render().is_none());
        assert_heading(&view);
        assert!(text(&render(&view)).contains("committed"));
    }

    #[test]
    fn edit_preview_is_complete_in_both_expansion_states_and_settles_once() {
        use super::*;

        let mut view = View::default();
        view.receive(
            &json!({"type":"record","record":{"event":{"type":"assistant","invocations":[
                {"operation_id":"edit-op","call":{"id":"duplicate","name":"edit","arguments":"{}"}},
                {"operation_id":"other","call":{"id":"duplicate","name":"edit","arguments":"{}"}}
            ]}}}),
        );
        let diff = (1..=12)
            .map(|i| format!("+{i:2} preview-{i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let preview = json!({"type":"internal_edit_preview","operationId":"edit-op","text":diff});
        view.receive(&preview);
        let theme = crate::ui::theme::Theme::system();
        let text = |view: &View, index: usize, expanded| {
            view.lines[index]
                .render(&theme, 80, expanded, true, Default::default())
                .iter()
                .flat_map(|line| &line.spans)
                .map(|span| span.text.as_str())
                .collect::<Vec<_>>()
                .join(" ")
        };
        view.receive(
            &json!({"type":"internal_edit_preview","operationId":"other",
            "text":"Edit preview omitted: preview exceeded the time limit.",
            "omitted":true}),
        );
        assert!(text(&view, 1, false).contains("preview exceeded the time limit"));
        assert!(
            matches!(&view.lines[1], Entry::Tool { parts, .. } if matches!(
                parts.as_slice(), [ToolPart::EditPreview { omitted: true, is_error: false, .. }]
            ))
        );
        let collapsed = text(&view, 0, false);
        assert!(collapsed.contains("preview-12"));
        assert_eq!(collapsed, text(&view, 0, true));
        assert!(!text(&view, 1, false).contains("preview-12"));

        view.finish_tool(
            "edit-op",
            &pi_rs::Outcome::SucceededWithDetails {
                output: "done".into(),
                details: json!({"diff":"+1 final-diff"}),
            },
            None,
        );
        view.receive(&preview);
        let finished = text(&view, 0, false);
        assert_eq!(finished.matches("final-diff").count(), 1);
        assert!(!finished.contains("preview-"));

        view.receive(
            &json!({"type":"internal_edit_preview","operationId":"other",
            "text":"match failed","isError":true}),
        );
        view.finish_tool(
            "other",
            &pi_rs::Outcome::Failed("match failed".into()),
            None,
        );
        assert_eq!(text(&view, 1, false).matches("match failed").count(), 1);
    }

    #[test]
    fn edit_result_hides_only_a_verified_equivalent_patch() {
        use super::*;

        let built_in = "@@ -1 +1 @@\n-old\n+updated";
        let rewritten = "@@ -1 +1 @@\n-old\n+rewritten";
        let newline = "@@ -1 +1 @@\n-old\n\\ No newline at end of file\n+old";
        let numbered = "-1 old\n+1 updated";
        let built_in_digest = format!("{:x}", Sha256::digest(built_in.as_bytes()));
        let numbered_digest = format!("{:x}", Sha256::digest(numbered.as_bytes()));
        let equivalent = Some(built_in_digest.as_str());
        let matching = Some(numbered_digest.as_str());
        for (preview_digest, final_diff, patch_digest, patch, keep_preview, keep_patch) in [
            (matching, None, equivalent, built_in, true, false),
            (Some("stale"), None, equivalent, built_in, false, true),
            (None, None, equivalent, built_in, false, true),
            (matching, None, equivalent, rewritten, true, true),
            (matching, None, None, newline, true, true),
            (matching, None, None, built_in, true, true),
            (None, Some(numbered), equivalent, built_in, false, false),
            (matching, Some(numbered), equivalent, rewritten, false, true),
            (matching, Some(numbered), None, newline, false, true),
            (matching, Some("+1 hook-diff"), equivalent, built_in, false, true),
        ] {
            let mut view = View::default();
            view.receive(
                &json!({"type":"record","record":{"event":{"type":"assistant","invocations":[
                    {"operation_id":"op","call":{"id":"edit","name":"edit","arguments":"{}"}}
                ]}}}),
            );
            view.receive(&json!({
                "type":"internal_edit_preview","operationId":"op",
                "text":preview_digest.map(|_| numbered),
                "authorizedArgs":true,"path":"sample.txt","diffSha256":preview_digest,
            }));
            view.receive(&json!({
                "type":"internal_edit_execution_diff","operationId":"op","diffSha256":numbered_digest,
                "equivalentPatchSha256":patch_digest,
            }));
            let mut details = json!({"patch":patch});
            if let Some(diff) = final_diff {
                details["diff"] = json!(diff);
            }
            view.finish_tool(
                "op",
                &pi_rs::Outcome::SucceededWithDetails {
                    output: "committed".into(),
                    details,
                },
                None,
            );
            let Entry::Tool { output, parts, .. } = &view.lines[0] else {
                panic!("expected edit entry");
            };
            assert_eq!(output, final_diff.unwrap_or("committed"));
            let lines = view.lines[0].render(
                &Theme::system(),
                80,
                false,
                true,
                Default::default(),
            );
            let visible: String = lines
                .iter()
                .flat_map(|line| &line.spans)
                .map(|span| span.text.as_str())
                .collect();
            assert_eq!(visible.contains("@@ -"), keep_patch, "{visible}");
            assert_eq!(
                parts
                    .iter()
                    .any(|part| matches!(part, ToolPart::EditPreview { .. })),
                keep_preview
            );
        }
    }

    #[test]
    fn edit_preview_error_is_shown_once_with_call_only_or_result_only_renderer() {
        use super::*;

        let rows = |text: &str| pi_rs::RenderedExtensionRows {
            lines: vec![vec![pi_rs::UiComponentSpan {
                text: text.into(),
                ..Default::default()
            }]],
            ..Default::default()
        };
        let visible = |view: &View, expanded| {
            view.lines[0]
                .render(&Theme::system(), 80, expanded, true, Default::default())
                .iter()
                .flat_map(|line| &line.spans)
                .map(|span| span.text.as_str())
                .collect::<Vec<_>>()
                .join(" ")
        };
        for (shell, call_only, result_only) in [
            (pi_rs::ToolRenderShell::Default, false, false),
            (pi_rs::ToolRenderShell::Default, true, false),
            (pi_rs::ToolRenderShell::Default, false, true),
            (pi_rs::ToolRenderShell::SelfFramed, false, false),
        ] {
            let mut view = View::default();
            view.receive(
                &json!({"type":"record","record":{"event":{"type":"assistant","invocations":[
                    {"operation_id":"edit-op","call":{"id":"call","name":"edit","arguments":"{}"}}
                ]}}}),
            );
            view.receive(
                &json!({"type":"internal_edit_preview","operationId":"edit-op",
                "text":"edit match failed","isError":true,
                    "authorizedArgs":true,"path":"example.txt","shell":shell}),
            );
            assert_eq!(
                visible(&view, false).matches("edit match failed").count(),
                1
            );
            view.finish_tool(
                "edit-op",
                &pi_rs::Outcome::Failed("edit match failed".into()),
                None,
            );
            assert_eq!(
                visible(&view, false).matches("edit match failed").count(),
                1
            );
            let Entry::Tool { rendered, .. } = &mut view.lines[0] else {
                panic!("expected edit entry")
            };
            *rendered = Some(std::sync::Arc::new(pi_rs::RenderedTool {
                shell,
                call: call_only.then(|| rows("custom call")),
                result: result_only.then(|| rows("custom result: edit match failed")),
            }));
            for expanded in [false, true] {
                let text = visible(&view, expanded);
                assert_eq!(text.contains("custom result:"), result_only, "{text}");
                assert_eq!(text.contains("custom call"), call_only, "{text}");
                assert_eq!(text.matches("edit match failed").count(), 1, "{text}");
            }
        }
    }

    #[test]
    fn structured_edit_error_shows_the_preview_diagnostic_once_and_keeps_the_image() {
        use super::*;
        use base64::Engine;

        let mut png = std::io::Cursor::new(Vec::new());
        image::RgbaImage::from_pixel(1, 1, image::Rgba([255, 0, 0, 255]))
            .write_to(&mut png, image::ImageFormat::Png)
            .unwrap();
        let mut view = View::default();
        view.receive(
            &json!({"type":"record","record":{"event":{"type":"assistant","invocations":[
                {"operation_id":"edit-op","call":{"id":"edit-call","name":"edit","arguments":"{}"}}
            ]}}}),
        );
        view.receive(&json!({
            "type":"internal_edit_preview","operationId":"edit-op",
            "text":"edit match failed","isError":true,
        }));
        view.finish_tool(
            "edit-op",
            &pi_rs::Outcome::Structured {
                data: json!({"isError":true,"content":[
                    {"type":"text","text":"edit match failed"},
                    {"type":"image","mimeType":"image/png",
                     "data":base64::engine::general_purpose::STANDARD.encode(png.into_inner())},
                ]}),
                attachments: Vec::new(),
            },
            None,
        );

        for expand_tools in [false, true] {
            let rows = view.lines[0].render(
                &Theme::system(),
                80,
                expand_tools,
                true,
                TranscriptOptions {
                    inline_images: Some((crate::ui::images::Protocol::Kitty, 60)),
                    ..Default::default()
                },
            );
            let text: String = rows
                .iter()
                .flat_map(|line| &line.spans)
                .map(|span| span.text.as_str())
                .collect();
            assert_eq!(text.matches("edit match failed").count(), 1, "{text}");
            assert_eq!(rows.iter().any(|line| line.image.is_some()), expand_tools);
            assert_eq!(
                text.contains("[image · image/png]"),
                !expand_tools,
                "{text}"
            );
        }
    }

    #[test]
    fn structured_edit_error_compares_the_joined_text_like_pi() {
        use super::*;

        for (preview, repeats) in [("no match\ntry again", 1), ("no match", 2)] {
            let mut view = View::default();
            view.receive(
                &json!({"type":"record","record":{"event":{"type":"assistant","invocations":[
                    {"operation_id":"edit-op","call":{"id":"edit-call","name":"edit","arguments":"{}"}}
                ]}}}),
            );
            view.receive(&json!({
                "type":"internal_edit_preview","operationId":"edit-op",
                "text":preview,"isError":true,
            }));
            view.finish_tool(
                "edit-op",
                &pi_rs::Outcome::Structured {
                    data: json!({"isError":true,"content":[
                        {"type":"text","text":"no match"},
                        {"type":"text","text":"try again"},
                    ]}),
                    attachments: Vec::new(),
                },
                None,
            );
            let rows = view.lines[0].render(&Theme::system(), 80, true, true, Default::default());
            let text: String = rows
                .iter()
                .flat_map(|line| &line.spans)
                .map(|span| span.text.as_str())
                .collect();
            assert_eq!(text.matches("no match").count(), repeats, "{text}");
            assert_eq!(text.matches("try again").count(), 1, "{text}");
        }
    }

    #[test]
    fn omitted_edit_preview_survives_custom_renderer_and_completion() {
        use super::*;

        for fail in [false, true] {
            let mut view = View::default();
            view.receive(
                &json!({"type":"record","record":{"event":{"type":"assistant","invocations":[
                    {"operation_id":"edit-op","call":{"id":"call","name":"edit","arguments":"{}"}}
                ]}}}),
            );
            view.receive(
                &json!({"type":"internal_edit_preview","operationId":"edit-op",
                "text":"Edit preview omitted: preview exceeded the time limit.","omitted":true}),
            );
            let rows = || pi_rs::RenderedExtensionRows {
                lines: vec![vec![pi_rs::UiComponentSpan {
                    text: "custom renderer".into(),
                    ..Default::default()
                }]],
                ..Default::default()
            };
            if let Entry::Tool { rendered, .. } = &mut view.lines[0] {
                *rendered = Some(std::sync::Arc::new(pi_rs::RenderedTool {
                    shell: pi_rs::ToolRenderShell::SelfFramed,
                    call: Some(rows()),
                    result: Some(rows()),
                }));
            }
            let visible = |view: &View| {
                view.lines[0]
                    .render(&Theme::system(), 80, false, true, Default::default())
                    .iter()
                    .flat_map(|line| &line.spans)
                    .map(|span| span.text.as_str())
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            assert!(visible(&view).contains("preview exceeded the time limit"));
            let outcome = if fail {
                pi_rs::Outcome::Failed("edit failed".into())
            } else {
                pi_rs::Outcome::Succeeded("done".into())
            };
            view.finish_tool("edit-op", &outcome, None);
            let after = visible(&view);
            assert_eq!(after.matches("preview exceeded the time limit").count(), 1);
            assert!(after.contains("custom renderer"));
        }
    }

    #[test]
    fn patched_results_render_status_and_details_from_record_events() {
        use super::*;
        let mut view = View::default();
        for (id, is_error) in [("one", false), ("two", true)] {
            view.receive(&json!({"type":"record","record":{"event":{"type":"assistant","content":"","invocations":[{"operation_id":id,"call":{"name":"edit","arguments":"{}"}}]}}}));
            view.receive(&json!({"type":"record","record":{"event":{"type":"tool_finished","operation_id":id,"outcome":{"status":"text_result","detail":{"output":"exact", "details":{"diff":"diff output"}, "is_error":is_error}}}}}));
        }
        assert!(
            matches!(&view.lines[0], Entry::Tool { failed: false, finished: true, output, numbered_diff: true, .. } if output == "diff output")
        );
        assert!(
            matches!(&view.lines[1], Entry::Tool { failed: true, finished: true, output, numbered_diff: false, .. } if output == "exact")
        );
    }

    #[test]
    fn imported_and_live_shell_display_output_without_context_framing() {
        use super::*;
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("pi.jsonl");
        let entries = [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"a","parentId":null,"message":{"role":"bashExecution","command":"echo hi","output":"hi\n","exitCode":0,"cancelled":false,"truncated":false}}),
            json!({"type":"message","id":"b","parentId":"a","message":{"role":"bashExecution","command":"false","output":"bad","exitCode":1,"cancelled":false,"truncated":true,"fullOutputPath":"/tmp/output","excludeFromContext":true}}),
            json!({"type":"message","id":"c","parentId":"b","message":{"role":"bashExecution","command":"sleep","output":"","exitCode":null,"cancelled":true,"truncated":false}}),
        ];
        std::fs::write(
            &source,
            entries.iter().map(|e| format!("{e}\n")).collect::<String>(),
        )
        .unwrap();
        let imported = super::super::session_import::read(&source).unwrap();
        let journal = directory.path().join("native.jsonl");
        imported.export_jsonl(&journal).unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.session = journal;
        let mut view = View::default();
        view.restore(&args).unwrap();
        let shells: Vec<_> = view
            .lines
            .iter()
            .filter_map(|entry| match entry {
                Entry::Tool {
                    name,
                    output,
                    failed,
                    ..
                } => Some((name.as_str(), output.as_str(), *failed)),
                _ => None,
            })
            .collect();
        assert_eq!(
            shells,
            [
                ("bash", "hi\n", false),
                ("bash (excluded)", "bad\n(exit 1)", true),
                ("bash", "(cancelled)", true)
            ]
        );
        let rendered = view
            .lines
            .iter()
            .flat_map(|entry| {
                entry.render(
                    &Theme::system(),
                    100,
                    true,
                    true,
                    TranscriptOptions::default(),
                )
            })
            .flat_map(|line| line.spans.into_iter().map(|span| span.text))
            .collect::<String>();
        assert!(rendered.contains("echo hi") && rendered.contains("hi"));
        assert!(rendered.contains("Output truncated. Full output: /tmp/output"));
        assert!(!rendered.contains("Ran `") && !rendered.contains("```"));
        let original = imported
            .records()
            .iter()
            .find_map(|record| match &record.event {
                pi_rs::Event::BashExecution { execution } if execution.command == "echo hi" => {
                    Some(execution)
                }
                _ => None,
            })
            .unwrap();
        assert_eq!(original.context_text(), "Ran `echo hi`\n```\nhi\n\n```");
        view.receive(
            &json!({"type":"bash_execution_start","executionId":"live","command":"echo hi"}),
        );
        view.receive(&json!({"type":"bash_execution_end","executionId":"live","data":{"command":"echo hi","output":"hi\n","exitCode":0,"cancelled":false,"truncated":false}}));
        assert!(
            matches!(view.lines.last(), Some(Entry::Tool { output, failed: false, finished: true, .. }) if output == "hi\n")
        );
        view.receive(
            &json!({"type":"bash_execution_start","executionId":"failed","command":"false"}),
        );
        view.receive(&json!({"type":"bash_execution_end","executionId":"failed","data":{"command":"false","output":"bad","exitCode":1,"cancelled":false,"truncated":false}}));
        assert!(
            matches!(view.lines.last(), Some(Entry::Tool { output, failed: true, finished: true, .. }) if output == "bad\n(exit 1)")
        );
        view.receive(
            &json!({"type":"bash_execution_start","executionId":"truncated","command":"echo long"}),
        );
        let output = format!("{}final shell line", "preview line\n".repeat(12));
        view.receive(&json!({"type":"bash_execution_end","executionId":"truncated","data":{"command":"echo long","output":output,"exitCode":0,"cancelled":false,"truncated":true}}));
        for expanded in [false, true] {
            let rendered = view
                .lines
                .last()
                .unwrap()
                .render(
                    &Theme::system(),
                    100,
                    expanded,
                    true,
                    TranscriptOptions::default(),
                )
                .into_iter()
                .flat_map(|row| row.spans.into_iter().map(|span| span.text))
                .collect::<String>();
            assert!(rendered.contains("Output truncated"));
            assert!(rendered.contains("preview line"));
            assert_eq!(rendered.contains("final shell line"), expanded);
        }
    }

    #[test]
    fn shell_ansi_is_removed_only_from_themed_display() {
        use super::*;
        use clap::Parser;
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("pi.jsonl");
        let raw_imported = "\u{1b}[31mIMPORTED\u{1b}[0m\r\nend";
        let raw_extension = "\u{1b}]8;;https://example.invalid\u{7}EXTENSION\u{1b}]8;;\u{7}";
        let entries = [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"a","parentId":null,"message":{"role":"bashExecution","command":"imported","output":raw_imported,"exitCode":0,"cancelled":false,"truncated":false}}),
        ];
        std::fs::write(
            &source,
            entries.iter().map(|e| format!("{e}\n")).collect::<String>(),
        )
        .unwrap();
        let imported = super::super::session_import::read(&source).unwrap();
        let path = dir.path().join("native.jsonl");
        imported.export_jsonl(&path).unwrap();
        let mut session = Session::open(&path).unwrap();
        session
            .append_bash_execution(pi_rs::BashExecution {
                command: "extension".into(),
                output: raw_extension.into(),
                exit_code: Some(0),
                cancelled: false,
                truncated: false,
                full_output_path: None,
                exclude_from_context: false,
            })
            .unwrap();
        drop(session);
        let mut args = Cli::parse_from(["pi"]);
        args.session = path.clone();
        let mut view = View::default();
        view.restore(&args).unwrap();
        let theme = Theme::system();
        let spans: Vec<_> = view
            .lines
            .iter()
            .flat_map(|entry| entry.render(&theme, 100, true, true, TranscriptOptions::default()))
            .flat_map(|line| line.spans)
            .collect();
        let text = spans
            .iter()
            .map(|span| span.text.as_str())
            .collect::<String>();
        assert!(text.contains("IMPORTED") && text.contains("EXTENSION") && text.contains("end"));
        assert!(
            !text.contains("[31m") && !text.contains("]8;") && !text.contains("example.invalid")
        );
        for word in ["IMPORTED", "EXTENSION"] {
            assert!(spans.iter().any(|span| span.text.contains(word) && span.color == theme.color("toolOutput")));
        }
        let reopened = Session::open(&path).unwrap();
        let executions: Vec<_> = reopened
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                pi_rs::Event::BashExecution { execution } => Some(execution),
                _ => None,
            })
            .collect();
        assert_eq!(
            executions
                .iter()
                .map(|e| e.output.as_str())
                .collect::<Vec<_>>(),
            [raw_imported, raw_extension]
        );
        assert!(executions[0].context_text().contains(raw_imported));
        assert!(executions[1].context_text().contains(raw_extension));
        view.receive(
            &json!({"type":"bash_execution_start","executionId":"stream","command":"stream"}),
        );
        view.receive(
            &json!({"type":"bash_execution_update","executionId":"stream","output":"\u{1b}[3"}),
        );
        let rendered = view.lines.last().unwrap().render(
            &theme,
            100,
            true,
            true,
            TranscriptOptions::default(),
        );
        assert!(
            !rendered
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.text.contains("[3"))
        );
        view.receive(&json!({"type":"bash_execution_update","executionId":"stream","output":"1mSTREAM\u{1b}[0m"}));
        let rendered = view.lines.last().unwrap().render(
            &theme,
            100,
            true,
            true,
            TranscriptOptions::default(),
        );
        assert!(rendered.iter().flat_map(|line| &line.spans).any(|span| span.text.contains("STREAM") && span.color == theme.color("toolOutput")));
    }

    #[test]
    fn incomplete_shell_escapes_cannot_hide_completion_status() {
        use super::*;
        use clap::Parser;
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("pi.jsonl");
        let imported_output = "imported\u{1b}]8;;unterminated";
        let entries = [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"a","parentId":null,"message":{"role":"bashExecution","command":"imported","output":imported_output,"exitCode":1,"cancelled":false,"truncated":true,"fullOutputPath":"/tmp/imported-output"}}),
        ];
        std::fs::write(
            &source,
            entries
                .iter()
                .map(|entry| format!("{entry}\n"))
                .collect::<String>(),
        )
        .unwrap();
        let imported = super::super::session_import::read(&source).unwrap();
        let path = dir.path().join("native.jsonl");
        imported.export_jsonl(&path).unwrap();
        let mut session = Session::open(&path).unwrap();
        let extension_output = "extension\u{1b}[31";
        session
            .append_bash_execution(pi_rs::BashExecution {
                command: "extension".into(),
                output: extension_output.into(),
                exit_code: None,
                cancelled: true,
                truncated: true,
                full_output_path: Some("/tmp/extension-output".into()),
                exclude_from_context: false,
            })
            .unwrap();
        drop(session);
        let mut args = Cli::parse_from(["pi"]);
        args.session = path.clone();
        let mut view = View::default();
        view.restore(&args).unwrap();
        let theme = Theme::system();
        let text = view
            .lines
            .iter()
            .flat_map(|entry| entry.render(&theme, 100, true, true, TranscriptOptions::default()))
            .flat_map(|line| line.spans.into_iter().map(|span| span.text))
            .collect::<String>();
        for expected in [
            "imported",
            "(exit 1)",
            "/tmp/imported-output",
            "extension",
            "(cancelled)",
            "/tmp/extension-output",
        ] {
            assert!(text.contains(expected), "missing {expected:?} in {text:?}");
        }
        assert!(!text.contains("unterminated") && !text.contains("[31"));
        let reopened = Session::open(&path).unwrap();
        let executions: Vec<_> = reopened
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                pi_rs::Event::BashExecution { execution } => Some(execution),
                _ => None,
            })
            .collect();
        assert_eq!(executions[0].output, imported_output);
        assert_eq!(executions[1].output, extension_output);
        assert!(executions[0].context_text().contains(imported_output));
        assert!(executions[1].context_text().contains(extension_output));
    }

    #[test]
    fn clear_requires_two_presses_within_500_ms_even_when_empty() {
        let mut view = super::View::default();
        let mut last = None;
        let now = std::time::Instant::now();
        assert!(!super::clear_editor_or_exit(&mut view, &mut last, now));
        assert!(super::clear_editor_or_exit(
            &mut view,
            &mut last,
            now + std::time::Duration::from_millis(499)
        ));
        assert!(!super::clear_editor_or_exit(
            &mut view,
            &mut last,
            now + std::time::Duration::from_millis(500)
        ));
        assert!(super::clear_editor_or_exit(
            &mut view,
            &mut last,
            now + std::time::Duration::from_millis(999)
        ));
    }

    #[test]
    fn clear_removes_draft_before_a_second_press() {
        let mut view = super::View::default();
        view.editor.insert("unsent draft");
        view.draft_images.push(pi_rs::ImageContent {
            data: "aGVsbG8=".into(),
            mime_type: "image/png".into(),
        });
        let (_sender, receiver) = std::sync::mpsc::channel();
        view.clipboard = Some(receiver);
        let mut last = None;
        let now = std::time::Instant::now();
        assert!(!super::clear_editor_or_exit(&mut view, &mut last, now));
        assert!(view.editor.text.is_empty());
        assert!(view.draft_images.is_empty());
        assert!(view.clipboard.is_some());
        _sender
            .send(Ok(super::super::clipboard::Content::Text("pasted".into())))
            .unwrap();
        assert!(view.poll_clipboard());
        assert_eq!(view.editor.text, "pasted");
        view.editor.take();
        view.editor.insert("new draft");
        assert!(super::clear_editor_or_exit(
            &mut view,
            &mut last,
            now + std::time::Duration::from_millis(1)
        ));
        assert_eq!(view.editor.text, "new draft");
    }

    #[test]
    fn link_clicks_use_visible_cells_and_require_the_original_target() {
        let mut view = super::View::default();
        let mut line = super::Line::plain("あ", crossterm::style::Color::Reset);
        let mut link = super::Line::plain("link", crossterm::style::Color::Reset)
            .spans
            .remove(0);
        link.hyperlink = Some("https://example.test".into());
        line.spans.push(link);
        view.cache_links(&[line], 2, 5);
        assert_eq!(view.hyperlink_at(1, 2), None);
        assert_eq!(view.hyperlink_at(2, 2), Some("https://example.test"));
        assert_eq!(view.hyperlink_at(4, 2), Some("https://example.test"));
        assert_eq!(view.hyperlink_at(5, 2), None);
        view.link_press = Some(("https://example.test".into(), 2, 2));
        assert_eq!(
            view.released_link(2, 2).as_deref(),
            Some("https://example.test")
        );
        view.link_press = Some(("https://example.test".into(), 2, 2));
        assert_eq!(view.released_link(3, 2), None);
        view.link_press = Some(("https://example.test".into(), 2, 2));
        view.link_rows.clear();
        assert_eq!(view.released_link(2, 2), None);
    }

    #[test]
    fn copy_shortcut_prefers_selected_text_when_auto_copy_is_disabled() {
        use clap::Parser;
        use crossterm::style::Color;

        let directory = tempfile::tempdir().unwrap();
        let settings = directory.path().join("settings.json");
        let mut args = Cli::parse_from(["pi"]);
        args.tui_mode = Some(TuiMode::Fullscreen);
        std::fs::write(&settings, r#"{"fullscreenCopyOnSelect":false}"#).unwrap();
        args.settings =
            crate::config::Settings::load_from_paths(directory.path(), false, &settings).unwrap();
        let mut keys = Keys::default();
        let message_copy = keys.first_binding("app.message.copy").unwrap();
        let editor_copy = keys.first_binding("tui.input.copy").unwrap();
        // Rebind interrupt to also check the rendered result for message copy.
        keys.set_test_binding("app.interrupt", "ctrl+x");
        let mut view = View {
            shell_running: true,
            ..Default::default()
        };
        let now = Instant::now();
        assert!(
            view.keyboard_selection_text(&args, &keys, message_copy)
                .is_none()
        );
        view.mouse
            .update(&[Line::plain("selected text", Color::Reset)], 0, 0..1);
        view.mouse.press(0, 0, now);
        assert!(view.mouse.release(7, 0));
        assert_eq!(
            view.keyboard_selection_text(&args, &keys, message_copy)
                .as_deref(),
            Some("selected")
        );
        assert!(
            !view
                .border_status(&args, true, now, 80, &keys)
                .contains("取消")
        );

        std::fs::write(&settings, r#"{"fullscreenCopyOnSelect":true}"#).unwrap();
        args.settings =
            crate::config::Settings::load_from_paths(directory.path(), false, &settings).unwrap();
        assert!(
            view.keyboard_selection_text(&args, &keys, message_copy)
                .is_none()
        );
        assert!(
            view.border_status(&args, true, now, 80, &keys)
                .contains("Ctrl+Xで取消")
        );
        assert!(
            view.keyboard_selection_text(&args, &keys, editor_copy)
                .is_some()
        );
    }

    #[test]
    fn credential_change_discards_cached_and_inflight_model_lists() {
        let mut view = super::View::default();
        view.available_models
            .push("openai-chatgpt/account-a-model".into());
        let (sender, receiver) = std::sync::mpsc::channel();
        view.model_list = Some(super::ModelDiscovery {
            receiver,
            intent: super::ModelListIntent::Select {
                query: String::new(),
            },
        });
        view.picker = Some(super::Picker::new("Select model", vec![]));
        view.invalidate_model_catalog();
        assert!(view.available_models.is_empty());
        assert!(view.model_list.is_none());
        assert!(view.picker.is_none());
        assert!(
            sender
                .send(Ok(super::DiscoveredModelNames {
                    models: vec!["stale".into()],
                    provider_count: Some(1),
                    llama_chat: None,
                }))
                .is_err()
        );
    }

    #[test]
    fn configured_code_block_indent_reaches_saved_and_live_transcript_rows() {
        use super::*;
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let settings_path = directory.path().join("settings.json");
        std::fs::write(
            &settings_path,
            r#"{"outputPad":0,"markdown":{"codeBlockIndent":"· "}}"#,
        )
        .unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        args.settings =
            super::super::config::Settings::load_from_paths(&args.workspace, false, &settings_path)
                .unwrap();
        let view = View {
            lines: vec![Entry::user("```\nsaved sample\n```".into())],
            streaming: "```\nlive sample\n```".into(),
            ..View::default()
        };
        let theme = Theme::system();
        let saved = view.lines[0].render(
            &theme,
            80,
            false,
            true,
            view.transcript_options(&args, false),
        );
        let live = Entry::Assistant(view.streaming_markdown(false)).render(
            &theme,
            80,
            false,
            true,
            view.transcript_options(&args, true),
        );
        for (lines, expected) in [(saved, "· saved sample"), (live, "· live sample")] {
            let row: String = lines[1]
                .spans
                .iter()
                .map(|span| span.text.as_str())
                .collect();
            assert_eq!(row, expected);
        }
    }

    #[test]
    fn saved_and_streaming_fence_labels_wrap_with_search_only_controls() {
        use super::*;
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        args.session = directory.path().join("session.jsonl");
        let source = "```rust\u{85} title=demo\nbody\n```";
        {
            let mut session = Session::open(&args.session).unwrap();
            session
                .append_user_with_images(source.into(), Vec::new(), None)
                .unwrap();
        }
        let journal = std::fs::read(&args.session).unwrap();
        let mut view = View::default();
        view.restore(&args).unwrap();
        view.streaming = source.into();
        let saved = view
            .lines
            .iter()
            .find(|entry| entry.markdown(false).is_some())
            .unwrap()
            .render(
                &Theme::system(),
                12,
                false,
                true,
                TranscriptOptions::default(),
            );
        let live = Entry::Assistant(view.streaming_markdown(false)).render(
            &Theme::system(),
            12,
            false,
            true,
            TranscriptOptions::default(),
        );
        for lines in [saved, live] {
            let rows: Vec<String> = lines
                .iter()
                .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
                .collect();
            assert!(
                rows.windows(2)
                    .any(|pair| pair == ["```rust", "title=demo"]),
                "{rows:?}"
            );
        }
        assert_eq!(std::fs::read(&args.session).unwrap(), journal);
    }

    #[test]
    fn streaming_ansi_fence_keeps_emoji_and_recovers_after_partial_escape() {
        let mut view = View::default();
        for (source, expected) in [
            ("```a👩\x1b[31", "```a👩"),
            ("```a👩\x1b[31m\u{200d}💻", "```a👩‍💻"),
            ("```a👩\x1b[2J\u{200d}💻", "```a👩‍💻"),
        ] {
            view.streaming = source.into();
            let lines = Entry::Assistant(view.streaming_markdown(false)).render(
                &Theme::system(),
                7,
                false,
                true,
                TranscriptOptions::default(),
            );
            let row: String = lines[0]
                .spans
                .iter()
                .map(|span| span.text.as_str())
                .collect();
            assert_eq!(row, expected);
        }
    }

    #[test]
    fn restored_and_streaming_search_keep_hidden_space_boundaries() {
        use super::*;
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        args.session = directory.path().join("session.jsonl");
        let source = "```rust  \u{85}  verylongtitle=demo\nbody\n```";
        {
            let mut session = Session::open(&args.session).unwrap();
            session
                .append_user_with_images(source.into(), Vec::new(), None)
                .unwrap();
        }
        let journal = std::fs::read(&args.session).unwrap();
        let mut view = View::default();
        view.restore(&args).unwrap();
        view.streaming = source.into();
        let saved = view
            .lines
            .iter()
            .find(|entry| entry.markdown(false).is_some())
            .unwrap()
            .render(
                &Theme::system(),
                20,
                false,
                true,
                TranscriptOptions::default(),
            );
        let live = Entry::Assistant(view.streaming_markdown(false)).render(
            &Theme::system(),
            20,
            false,
            true,
            TranscriptOptions::default(),
        );
        for lines in [saved, live] {
            let mut positive = Search::default();
            positive.paste("rust \u{85}");
            positive.update(&lines, 0);
            assert_eq!(positive.result(), "1/1");
            let mut negative = Search::default();
            negative.paste("rust\u{85}");
            negative.update(&lines, 0);
            assert_eq!(negative.result(), "No matches");
        }
        assert_eq!(std::fs::read(&args.session).unwrap(), journal);
    }

    #[test]
    fn restored_mermaid_uses_decoded_fence_info() {
        use super::*;
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        args.session = directory.path().join("session.jsonl");
        let source = "```mermaid&#32;title=demo\nflowchart LR\nA[Build] --> B[Ship]\n```";
        {
            let mut session = Session::open(&args.session).unwrap();
            session
                .append_user_with_images(source.into(), Vec::new(), None)
                .unwrap();
        }
        let journal = std::fs::read(&args.session).unwrap();
        let mut view = View::default();
        view.restore(&args).unwrap();
        let entry = view
            .lines
            .iter()
            .find(|entry| entry.markdown(false).is_some())
            .unwrap();
        assert_eq!(entry.markdown(false).unwrap().1.original, source);
        let lines = entry.render(
            &Theme::system(),
            80,
            false,
            true,
            TranscriptOptions {
                mermaid: Mermaid::Final,
                ..TranscriptOptions::default()
            },
        );
        let rows: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        assert!(
            rows.iter()
                .any(|row| row.contains("Build") && row.contains("Ship")),
            "{rows:?}"
        );
        assert!(!rows.iter().any(|row| row.contains("mermaid")), "{rows:?}");
        assert_eq!(std::fs::read(&args.session).unwrap(), journal);
    }

    #[test]
    fn transformed_partial_closing_fence_changes_display_only() {
        use super::*;
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        args.session = directory.path().join("session.jsonl");
        let source = "```text\noriginal journal text\n``";
        {
            let mut session = Session::open(&args.session).unwrap();
            session
                .append_user_with_images(source.into(), Vec::new(), None)
                .unwrap();
        }
        let journal = std::fs::read(&args.session).unwrap();
        let mut view = View::default();
        view.restore(&args).unwrap();
        let (target, context, original) = view.markdown_candidate(80, true, None).unwrap();
        assert_eq!(original, source);
        assert_eq!(
            markdown_input(&original, context.message_type),
            Some(source)
        );
        let request = uuid::Uuid::new_v4();
        view.markdown_pending = Some(MarkdownPending {
            request,
            target,
            context,
            original,
        });

        let transformed = "```rust\nfn main() {}\n``";
        assert!(view.receive_markdown_transform(&json!({"id":request,"transformed":transformed})));
        let entry = view
            .lines
            .iter()
            .find(|entry| entry.markdown(false).is_some())
            .unwrap();
        let (_, markdown) = entry.markdown(false).unwrap();
        assert_eq!(markdown.original, source);
        assert_eq!(markdown.rendering, Some((80, Some(transformed.into()))));
        let theme = Theme::parse(include_str!("../assets/themes/dark.json"), None).unwrap();
        let lines = entry.render(
            &theme,
            80,
            false,
            true,
            TranscriptOptions {
                code_block_indent: Some("· "),
                ..TranscriptOptions::default()
            },
        );
        let rows: Vec<String> = lines
            .iter()
            .map(|line| line.spans.iter().map(|span| span.text.as_str()).collect())
            .collect();
        assert!(
            rows.iter().any(|row| row.trim_end() == "· fn main() {}"),
            "{rows:?}"
        );
        assert!(!rows.iter().any(|row| row.contains("· ``")), "{rows:?}");
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| { span.text == "fn" && span.color == theme.color("syntaxKeyword") })
        );
        assert_eq!(view.markdown_candidate(79, true, None).unwrap().2, source);
        assert_eq!(std::fs::read(&args.session).unwrap(), journal);
    }

    #[test]
    fn debug_log_includes_rendered_transcript_and_session_messages() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let mut args = super::Cli::parse_from(["pi"]);
        args.session = directory.path().join("session.jsonl");
        let mut session = pi_rs::Session::open(&args.session).unwrap();
        session
            .append_user_with_images("question".into(), Vec::new(), None)
            .unwrap();
        drop(session);
        let mut view = super::View::default();
        view.lines.push(super::Entry::user("question".into()));
        view.streaming = "answer in progress".into();
        let output = view
            .debug_log(&args, &super::Theme::system(), 80, 24)
            .unwrap();
        assert!(output.contains("Terminal: 80x24"));
        assert!(output.contains("=== All rendered lines with visible widths ==="));
        assert!(output.contains("answer in progress"));
        assert!(output.contains("=== Agent messages (JSONL) ==="));
        assert!(output.contains("\"role\":\"user\""));
        assert!(output.contains("question"));
    }

    #[test]
    fn completion_after_a_paste_marker_cannot_modify_its_hidden_text() {
        use clap::Parser;
        let workspace = tempfile::tempdir().unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = workspace.path().to_owned();
        std::fs::write(args.workspace.join("unique-file.txt"), "").unwrap();
        let mut view = View::default();
        let paste = format!("{}unique", "paragraph\n".repeat(11));
        view.paste_editor_text(&paste);
        complete_input(&args, &mut view);
        assert_eq!(view.editor.text, paste);
        assert_eq!(view.editor.visible_rows(80, 6).0, ["[paste #1 +12 lines]"]);

        view.editor.insert("uni");
        complete_input(&args, &mut view);
        assert_eq!(view.editor.text, format!("{paste}unique-file.txt"));
        assert_eq!(
            view.editor.visible_rows(80, 6).0,
            ["[paste #1 +12 lines]unique-file.txt"]
        );
    }

    #[test]
    fn extension_paste_targets_the_draft_and_get_editor_text_returns_source() {
        let mut view = View::default();
        view.editor.replace("leftRIGHT".into());
        view.editor.cursor = 4;
        view.history_index = Some(3);
        view.picker = Some(Picker::completion(vec![("/stale".into(), None)], 0..4, 3));
        let source = std::iter::repeat_n("row", 11)
            .collect::<Vec<_>>()
            .join("\n");
        let id = uuid::Uuid::new_v4();
        assert!(
            view.ui_request(&json!({"id":id,"method":"pasteToEditor","text":source}))
                .unwrap()
                .is_none()
        );
        assert_eq!(view.history_index, None);
        assert!(view.picker.is_none());
        assert!(view.dialogs.is_empty());
        assert_eq!(
            view.editor.visible_rows(80, 6).0,
            ["left[paste #1 +11 lines]RIGHT"]
        );
        let response = view
            .ui_request(&json!({"id":id,"method":"getEditorText"}))
            .unwrap();
        assert_eq!(
            response,
            Some((id, pi_rs::UiResponse::Text(format!("left{source}RIGHT"))))
        );
    }

    #[test]
    fn extension_hidden_thinking_label_updates_history_and_pending_thinking() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.session = directory.path().join("session.jsonl");
        drop(Session::open(&args.session).unwrap());
        let mut view = View {
            thinking: "live reasoning".into(),
            hide_thinking: true,
            ..View::default()
        };
        view.lines.push(Entry::Thinking {
            text: "previous reasoning".into(),
            expanded: None,
        });
        let theme = Theme::system();
        let output = |view: &View| view.debug_log(&args, &theme, 80, 24).unwrap();
        let id = uuid::Uuid::new_v4();

        assert_eq!(output(&view).matches("Thinking...").count(), 2);
        view.ui_request(&json!({
            "id":id,"method":"setHiddenThinkingLabel","label":"Extension reasoning"
        }))
        .unwrap();
        assert!(view.regular.redraw);
        assert_eq!(output(&view).matches("Extension reasoning").count(), 2);

        view.ui_request(&json!({"id":id,"method":"setHiddenThinkingLabel","label":"  "}))
            .unwrap();
        let hidden = output(&view);
        assert!(!hidden.contains("reasoning"));
        assert!(!hidden.contains("Thinking..."));
        view.thinking_expanded = Some(true);
        assert!(output(&view).contains("live reasoning"));
        assert!(!output(&view).contains("previous reasoning"));

        view.ui_request(&json!({"id":id,"method":"setHiddenThinkingLabel"}))
            .unwrap();
        assert_eq!(output(&view).matches("Thinking...").count(), 1);
        assert_eq!(view.thinking_expanded, Some(true));

        view.ui_request(&json!({"id":id,"method":"setHiddenThinkingLabel","label":"temporary"}))
            .unwrap();
        assert!(view.clear_extension_chrome());
        assert_eq!(output(&view).matches("Thinking...").count(), 1);
    }

    #[test]
    fn fullscreen_search_hides_the_draft_interrupt_hint() {
        use clap::Parser;

        let mut args = Cli::parse_from(["pi"]);
        let view = View {
            search: Some(Search::default()),
            ..Default::default()
        };
        let keys = Keys::default();
        let key = keys.first_binding("app.interrupt").unwrap();
        args.tui_mode = Some(TuiMode::Regular);
        assert!(view.draft_receives_interrupt(&args, &keys, key));
        args.tui_mode = Some(TuiMode::Fullscreen);
        assert!(!view.draft_receives_interrupt(&args, &keys, key));
    }

    #[tokio::test]
    async fn share_preparation_and_upload_hide_the_shell_interrupt_hint() {
        use clap::Parser;

        let args = Cli::parse_from(["pi"]);
        let keys = Keys::default();
        let key = keys.first_binding("app.interrupt").unwrap();
        let mut view = View {
            shell_running: true,
            ..Default::default()
        };
        assert!(view.draft_receives_interrupt(&args, &keys, key));

        view.pending_share = Some(PendingShare {
            id: uuid::Uuid::new_v4(),
            destination: sessions::ShareDestination::Gist,
            path: Default::default(),
            workspace: Default::default(),
            started: Instant::now(),
        });
        assert!(!view.draft_receives_interrupt(&args, &keys, key));

        view.pending_share = None;
        view.remote_task = Some(RemoteTask::start(
            "Uploading share",
            "Share cancelled",
            |_| async { std::future::pending::<pi_rs::Result<Vec<String>>>().await },
        ));
        assert!(!view.draft_receives_interrupt(&args, &keys, key));
    }

    #[test]
    fn fullscreen_selection_hides_ctrl_c_hint_only_when_copy_consumes_it() {
        use clap::Parser;
        use crossterm::style::Color;

        let mut args = Cli::parse_from(["pi"]);
        args.tui_mode = Some(TuiMode::Fullscreen);
        let mut keys = Keys::default();
        keys.set_test_binding("app.clear", "f7");
        keys.set_test_binding("app.interrupt", "ctrl+c");
        let key = keys.first_binding("app.interrupt").unwrap();
        assert_eq!(keys.action(key, true), Some("app.interrupt"));
        let now = Instant::now();
        let mut view = View {
            shell_running: true,
            ..Default::default()
        };
        let status = |view: &View, args: &Cli| view.border_status(args, true, now, 80, &keys);
        assert!(status(&view, &args).contains("Ctrl+Cで取消"));

        view.mouse
            .update(&[Line::plain("selected text", Color::Reset)], 0, 0..1);
        view.mouse.press(0, 0, now);
        assert!(view.mouse.release(7, 0));
        let fullscreen_status = status(&view, &args);
        assert!(fullscreen_status.contains("コマンド実行中"));
        assert!(!fullscreen_status.contains("取消"));
        args.tui_mode = Some(TuiMode::Regular);
        assert!(status(&view, &args).contains("Ctrl+Cで取消"));

        args.tui_mode = Some(TuiMode::Fullscreen);
        view.mouse
            .update(&[Line::plain("        ", Color::Reset)], 0, 0..1);
        view.mouse.press(0, 0, now);
        assert!(view.mouse.release(7, 0));
        assert!(view.mouse.text().is_none());
        assert!(status(&view, &args).contains("Ctrl+Cで取消"));
    }

    #[test]
    fn picker_and_dialog_hide_the_draft_interrupt_hint() {
        use clap::Parser;

        let mut args = Cli::parse_from(["pi"]);
        let mut view = View {
            shell_running: true,
            ..Default::default()
        };
        let keys = Keys::default();
        let now = Instant::now();
        for mode in [TuiMode::Regular, TuiMode::Fullscreen] {
            args.tui_mode = Some(mode);
            let status = |view: &View| view.border_status(&args, true, now, 80, &keys);
            assert!(status(&view).contains("Escで取消"));
            for picker in [
                Picker::new("Select model", Vec::new()),
                Picker::completion(vec![("/clear".into(), None)], 0..0, 6),
            ] {
                view.picker = Some(picker);
                assert!(!status(&view).contains("取消"));
            }
            view.picker = None;
            view.dialogs
                .push_back(crate::ui::dialog::Dialog::secret("Code".into()));
            assert!(!status(&view).contains("取消"));
            view.dialogs.clear();
            assert!(status(&view).contains("Escで取消"));
        }
    }

    #[test]
    fn shell_working_status_advertises_the_bound_interrupt_key() {
        let view = View {
            shell_running: true,
            ..Default::default()
        };
        let now = Instant::now();
        let interrupt = Some(KeyEvent::new(KeyCode::F(8), KeyModifiers::NONE));
        for fullscreen in [false, true] {
            let status = view.working_status(true, fullscreen, now, 80, interrupt);
            assert!(status.contains("F(8)で取消"), "{status}");
            assert!(!status.contains("Esc"), "{status}");

            let status = view.working_status(true, fullscreen, now, 80, None);
            assert!(status.contains("コマンド実行中"), "{status}");
            assert!(!status.contains("取消"), "{status}");
        }
    }

    #[test]
    fn extension_working_indicator_animates_hides_and_restores_in_both_modes() {
        use clap::Parser;

        let mut args = Cli::parse_from(["pi"]);
        let keys = Keys::default();
        let interrupt = keys.first_binding("app.interrupt");
        let id = uuid::Uuid::new_v4();
        let mut view = View::default();
        view.ui_request(&json!({"id":id, "method":"setWorkingMessage", "message":"Reading files"}))
            .unwrap();
        view.ui_request(&json!({
            "id":id, "method":"setWorkingIndicator",
            "options":{"intervalMs":150,"frames":["one", "two"]},
        }))
        .unwrap();

        let started = Instant::now();
        view.request_started = Some(started);
        view.sync_working_animation(true, started);
        for fullscreen in [false, true] {
            let status = |millis| {
                view.working_status(
                    true,
                    fullscreen,
                    started + Duration::from_millis(millis),
                    80,
                    interrupt,
                )
            };
            assert!(status(0).starts_with("one Reading files "));
            assert!(status(150).starts_with("two Reading files "));
            assert!(status(300).starts_with("one Reading files "));
            assert!(
                view.working_status(false, fullscreen, started, 80, interrupt)
                    .is_empty()
            );
        }

        let later = started + Duration::from_millis(160);
        view.request_started = Some(later);
        view.sync_working_animation(true, later);
        assert!(
            view.working_status(true, true, later, 80, interrupt)
                .starts_with("two ")
        );
        assert_eq!(
            view.extension_chrome
                .working
                .next_frame_wait(later, started + Duration::from_millis(150)),
            Some(Duration::from_millis(140))
        );

        view.ui_request(&json!({"id":id,"method":"setWorkingIndicator","options":{"frames":[]}}))
            .unwrap();
        assert!(
            view.working_status(true, true, started, 80, interrupt)
                .starts_with("Reading files ")
        );
        view.ui_request(&json!({"id":id,"method":"setWorkingVisible","visible":false}))
            .unwrap();
        assert!(
            view.working_status(true, true, started, 80, interrupt)
                .is_empty()
        );
        view.phase = Some("再試行待ち");
        assert!(
            view.working_status(true, false, started, 80, interrupt)
                .starts_with("再試行待ち ")
        );
        view.phase = None;
        view.shell_running = true;
        assert!(
            view.working_status(true, false, started, 80, interrupt)
                .starts_with("コマンド実行中 ")
        );
        view.shell_running = false;
        view.ui_request(&json!({"id":id,"method":"setWorkingVisible","visible":true}))
            .unwrap();
        view.ui_request(&json!({"id":id,"method":"setWorkingMessage","message":"幅".repeat(128)}))
            .unwrap();
        view.ui_status
            .insert("fixture".into(), "independent status".into());
        for mode in [TuiMode::Regular, TuiMode::Fullscreen] {
            args.tui_mode = Some(mode);
            let status = view.border_status(&args, true, later, 48, &keys);
            assert!(status.contains("Escで取消"));
            assert!(status.contains("independent status"));
            assert!(UnicodeWidthStr::width(status.as_str()) <= 48);
        }
        assert!(view.clear_extension_chrome());
        assert!(
            view.working_status(true, false, started, 80, interrupt)
                .starts_with("処理中 ")
        );
        assert!(
            view.working_status(true, true, started, 80, interrupt)
                .starts_with("⠋ 処理中 ")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn dynamic_widget_keeps_rendering_with_100ms_invalidations_and_260ms_renders() {
        use pi_rs::WidgetPlacement::AboveEditor;

        let theme = Theme::system();
        let mut view = View::default();
        let mut pending = std::collections::BTreeMap::new();
        let key = "clock";
        let renderer = uuid::Uuid::new_v4();
        view.receive_widget_event(
            &mut pending,
            key.into(),
            &json!({
                "type": "chrome_renderer_changed", "renderer": renderer, "placement": AboveEditor,
            }),
            80,
            &theme,
        );
        let invalidate = json!({"type": "chrome_renderer_invalidated", "renderer": renderer});
        let request = |view: &mut View| {
            let (_, WidgetContent::Dynamic(widget), _) = &mut view.widgets[0] else {
                panic!("expected dynamic widget");
            };
            widget
                .request_for(80, &theme, None, Some(key))
                .map(|(id, _)| id)
        };
        let visible = |view: &View| {
            view.widget_lines(&theme, 80, AboveEditor)
                .first()
                .map(|row| row.spans[0].text.clone())
        };
        let start = tokio::time::Instant::now();
        for (second, sample) in ["first", "latest"].into_iter().enumerate() {
            let id = request(&mut view).expect("request after mount or coalesced invalidations");
            pending.insert(key.into(), id);
            let render_end = 260 * (second as u64 + 1);
            let invalidations = if second == 0 { 1..=2 } else { 3..=5 };
            for tick in invalidations {
                tokio::time::sleep_until(start + Duration::from_millis(100 * tick)).await;
                view.receive_widget_event(&mut pending, key.into(), &invalidate, 80, &theme);
                assert!(request(&mut view).is_none());
                assert_eq!(visible(&view).as_deref(), (second == 1).then_some("first"));
            }
            tokio::time::sleep_until(start + Duration::from_millis(render_end)).await;
            assert!(view.receive_widget_event(
                &mut pending,
                key.into(),
                &json!({
                    "type": "chrome_rendered", "id": id,
                    "rendered": {"lines": [[{"text": sample}]]},
                }),
                80,
                &theme
            ));
            assert_eq!(visible(&view).as_deref(), Some(sample));
        }
        let id = request(&mut view).expect("one final refresh for the latest update");
        pending.insert(key.into(), id);
        assert_eq!(visible(&view).as_deref(), Some("latest"));
        assert!(view.receive_widget_event(
            &mut pending,
            key.into(),
            &json!({
                "type": "chrome_rendered", "id": id, "rendered": {"lines": [[{"text": "settled"}]]},
            }),
            80,
            &theme
        ));
        assert_eq!(visible(&view).as_deref(), Some("settled"));
        assert!(request(&mut view).is_none());
    }

    #[test]
    fn dynamic_widget_movement_preserves_order_and_discards_old_results() {
        use pi_rs::WidgetPlacement::{AboveEditor, BelowEditor};

        let theme = Theme::system();
        let mut view = View::default();
        let mut pending = std::collections::BTreeMap::new();
        let set = |renderer, placement| {
            json!({
                "type": "chrome_renderer_changed", "renderer": renderer, "placement": placement
            })
        };
        let key = "progress";
        let old = uuid::Uuid::new_v4();
        view.receive_widget_event(
            &mut pending,
            key.into(),
            &set(Some(old), AboveEditor),
            80,
            &theme,
        );
        view.ui_request(&json!({
            "id": uuid::Uuid::new_v4(), "method": "setWidget", "widgetKey": "static",
            "widgetLines": ["first"], "widgetPlacement": "belowEditor",
        }))
        .unwrap();
        let request = |view: &mut View| {
            let (_, WidgetContent::Dynamic(widget), _) = view
                .widgets
                .iter_mut()
                .find(|(name, _, _)| name == key)
                .unwrap()
            else {
                panic!("expected dynamic widget");
            };
            widget.request_for(80, &theme, None, Some(key)).unwrap().0
        };
        let stale_id = request(&mut view);
        pending.insert(key.into(), stale_id);
        let current = uuid::Uuid::new_v4();
        view.receive_widget_event(
            &mut pending,
            key.into(),
            &set(Some(current), BelowEditor),
            80,
            &theme,
        );
        let rendered = |id, text| {
            json!({
                "type": "chrome_rendered", "id": id,
                "rendered": {"lines": [[{"text": text, "color": "accent"}]]}
            })
        };
        assert!(!view.receive_widget_event(
            &mut pending,
            key.into(),
            &rendered(stale_id, "stale"),
            80,
            &theme
        ));
        assert!(pending.is_empty());
        let id = request(&mut view);
        pending.insert(key.into(), id);
        assert!(view.receive_widget_event(
            &mut pending,
            key.into(),
            &rendered(id, "second"),
            80,
            &theme
        ));
        let rows = view.widget_lines(&theme, 80, BelowEditor);
        assert_eq!(rows[0].spans[0].text, "first");
        assert_eq!(rows[1].spans[0].text, "second");
        assert_eq!(rows[1].spans[0].color, theme.color("accent"));
        assert!(view.widget_lines(&theme, 80, AboveEditor).is_empty());
        assert_eq!(view.widget_lines(&theme, 79, BelowEditor).len(), 1);
        assert!(!view.receive_widget_event(
            &mut pending,
            key.into(),
            &json!({
                "type": "chrome_renderer_invalidated", "renderer": current,
            }),
            80,
            &theme
        ));
        assert_eq!(view.widget_lines(&theme, 80, BelowEditor).len(), 2);
        view.receive_widget_event(
            &mut pending,
            key.into(),
            &set(None, AboveEditor),
            80,
            &theme,
        );
        assert_eq!(view.widgets.len(), 1);
    }

    #[test]
    fn dynamic_header_renders_current_width_theme_and_data_in_the_shared_header_slot() {
        use clap::Parser;
        let args = super::Cli::parse_from(["pi"]);
        let dark = Theme::load("dark", &[], &args.workspace, false, false).unwrap();
        let light = Theme::load("light", &[], &args.workspace, false, false).unwrap();
        let mut view = View::default();
        let renderer = uuid::Uuid::new_v4();
        view.mount_chrome_renderer(&ChromeSection::Header, Some(renderer));
        let header = view.extension_chrome.dynamic[ChromeSection::Header.index()]
            .as_mut()
            .unwrap();
        let (_, first) = header.request(80, &dark, None).unwrap();
        assert_eq!(first["context"]["layout"]["width"], 80);
        assert_eq!(first["context"]["layout"]["theme"]["name"], "dark");
        assert!(first["context"]["layout"]["theme"]["colors"]["accent"].is_string());
        assert!(header.request(80, &dark, None).is_none());

        let response = |request: &Value, text| {
            json!({
                "id": request["id"], "rendered":{"lines":[[{"text":text,"color":"accent"}]]}
            })
        };
        assert!(!header.receive(&response(&first, "stale"), 66, &dark, None));
        let (_, resized) = header.request(66, &dark, None).unwrap();
        assert_eq!(resized["context"]["layout"]["width"], 66);
        assert!(header.receive(&response(&resized, "resized"), 66, &dark, None));

        for fullscreen in [false, true] {
            for (width, theme) in [(80, &dark), (66, &light)] {
                assert!(
                    view.header_lines(&args, theme, width, 2, fullscreen)
                        .iter()
                        .flat_map(|row| &row.spans)
                        .all(|span| span.text != "resized")
                );
            }
        }
        let header = view.extension_chrome.dynamic[ChromeSection::Header.index()]
            .as_mut()
            .unwrap();
        let (_, themed) = header.request(66, &light, None).unwrap();
        assert_eq!(themed["context"]["layout"]["theme"]["name"], "light");
        assert!(!header.invalidate());
        assert!(!header.receive(&response(&themed, "old data"), 66, &light, None));
        let (_, invalidated) = header.request(66, &light, None).unwrap();
        assert!(header.receive(&response(&invalidated, "changed"), 66, &light, None));
        assert!(header.request(66, &light, None).is_none());

        for fullscreen in [false, true] {
            let rows = view.header_lines(&args, &light, 66, 2, fullscreen);
            assert_eq!(rows[0].spans[0].text, "changed");
            assert_eq!(rows[0].spans[0].color, light.color("accent"));
        }
        let header = view.extension_chrome.dynamic[ChromeSection::Header.index()]
            .as_mut()
            .unwrap();
        assert!(header.invalidate());
        for fullscreen in [false, true] {
            assert!(
                view.header_lines(&args, &light, 66, 2, fullscreen)
                    .iter()
                    .flat_map(|row| &row.spans)
                    .all(|span| span.text != "changed")
            );
        }
        view.ui_request(&json!({"id":renderer,"method":"setHeader","lines":[[{"text":"static"}]]}))
            .unwrap();
        assert!(view.extension_chrome.dynamic[ChromeSection::Header.index()].is_none());
        assert_eq!(
            view.header_lines(&args, &light, 66, 2, false)[0].spans[0].text,
            "static"
        );
        view.mount_chrome_renderer(&ChromeSection::Header, Some(uuid::Uuid::new_v4()));
        assert!(view.extension_chrome.header.is_none());
        let header = view.extension_chrome.dynamic[ChromeSection::Header.index()]
            .as_mut()
            .unwrap();
        let (_, replacement) = header.request(66, &light, None).unwrap();
        assert!(!header.receive(&response(&invalidated, "previous mount"), 66, &light, None));
        assert!(header.receive(&response(&replacement, "replacement"), 66, &light, None));
        assert!(view.clear_extension_chrome());
        assert!(view.extension_chrome.dynamic[ChromeSection::Header.index()].is_none());
    }

    #[test]
    fn dynamic_footer_renders_data_changes_and_preserves_the_header_slot() {
        use clap::Parser;
        let args = super::Cli::parse_from(["pi"]);
        let theme = Theme::load("dark", &[], &args.workspace, false, false).unwrap();
        let mut view = View::default();
        let id = uuid::Uuid::new_v4();
        view.mount_chrome_renderer(&ChromeSection::Header, Some(uuid::Uuid::new_v4()));
        view.mount_chrome_renderer(&ChromeSection::Footer, Some(id));
        view.footer_data.catalog_provider_count = Some(3);
        let layout = view.footer_data.snapshot(&args).clone();
        let footer = view.extension_chrome.dynamic[ChromeSection::Footer.index()]
            .as_mut()
            .unwrap();
        let (_, first) = footer.request(80, &theme, Some(&layout)).unwrap();
        assert_eq!(first["context"]["section"], "footer");
        assert_eq!(first["context"]["layout"]["availableProviderCount"], 3);

        view.ui_request(&json!({"id":id,"method":"setStatus","key":"indexer","text":"ready"}))
            .unwrap();
        let changed = view.footer_data.snapshot(&args).clone();
        let footer = view.extension_chrome.dynamic[ChromeSection::Footer.index()]
            .as_mut()
            .unwrap();
        let response = |request: &Value| json!({"id":request["id"],"rendered":{"lines":[[{"text":"footer","color":"accent"}]]}});
        assert!(!footer.receive(&response(&first), 80, &theme, Some(&changed)));
        let (_, next) = footer.request(80, &theme, Some(&changed)).unwrap();
        assert_eq!(
            next["context"]["layout"]["extensionStatuses"]["indexer"],
            "ready"
        );
        assert!(footer.receive(&response(&next), 80, &theme, Some(&changed)));
        assert!(footer.request(80, &theme, Some(&changed)).is_none());
        for fullscreen in [false, true] {
            let rows = view.footer_lines(&args, &theme, 80, 1, fullscreen);
            assert_eq!(rows[0].spans[0].text, "footer");
            assert_eq!(rows[0].spans[0].color, theme.color("accent"));
        }
        let light = Theme::load("light", &[], &args.workspace, false, false).unwrap();
        for fullscreen in [false, true] {
            for (width, theme) in [(64, &theme), (80, &light)] {
                assert_ne!(
                    view.footer_lines(&args, theme, width, 1, fullscreen)[0].spans[0].text,
                    "footer"
                );
            }
        }
        view.ui_request(&json!({"id":id,"method":"setStatus","key":"indexer","text":"changed"}))
            .unwrap();
        for fullscreen in [false, true] {
            assert_ne!(
                view.footer_lines(&args, &theme, 80, 1, fullscreen)[0].spans[0].text,
                "footer"
            );
        }

        view.ui_request(&json!({"id":id,"method":"setFooter","lines":null}))
            .unwrap();
        assert!(view.extension_chrome.dynamic[ChromeSection::Footer.index()].is_none());
        assert!(view.extension_chrome.dynamic[ChromeSection::Header.index()].is_some());
    }

    #[test]
    fn extension_header_footer_follow_theme_and_restore_independently() {
        use clap::Parser;
        let mut args = super::Cli::parse_from(["pi"]);
        let directory = tempfile::tempdir().unwrap();
        args.session = directory.path().join("session.jsonl");
        let theme = super::Theme::system();
        let mut view = super::View::default();
        let id = uuid::Uuid::new_v4();
        let apply = |view: &mut super::View, method, lines| {
            assert!(
                view.ui_request(&json!({"id":id,"method":method,"lines":lines}))
                    .unwrap()
                    .is_none()
            );
        };
        let header = json!([[{"text":"heading","color":"accent","bold":true}]]);
        let footer = json!([[{"text":"first"}],[{"text":"second"}]]);
        apply(&mut view, "setHeader", header.clone());
        assert!(view.regular.redraw);
        view.regular.redraw = false;
        apply(&mut view, "setHeader", header);
        assert!(!view.regular.redraw);
        apply(&mut view, "setFooter", footer);

        for fullscreen in [false, true] {
            let header = view.header_lines(&args, &theme, 7, 2, fullscreen);
            assert_eq!(header[0].spans[0].text, "heading");
            assert_eq!(header[0].spans[0].color, theme.color("accent"));
            assert!(header[0].spans[0].bold);
            let short_footer = view.footer_lines(&args, &theme, 8, 1, fullscreen);
            assert_eq!(short_footer.len(), 1);
            assert_eq!(short_footer[0].spans[0].text, "first");
        }

        apply(&mut view, "setFooter", json!([]));
        assert!(view.footer_lines(&args, &theme, 80, 5, false).is_empty());
        apply(&mut view, "setFooter", Value::Null);
        assert_eq!(view.footer_lines(&args, &theme, 80, 5, false).len(), 2);
        assert!(view.extension_chrome.header.is_some());
        view.restore(&args).unwrap();
        assert!(view.extension_chrome.header.is_some());
        assert!(view.clear_extension_chrome());
        assert!(view.extension_chrome.header.is_none());
        assert!(!view.clear_extension_chrome());
    }

    #[test]
    fn regular_resume_picker_reserves_rows_before_widgets() {
        use super::*;
        use clap::Parser;

        let args = Cli::parse_from(["pi"]);
        let theme = Theme::system();
        let keys = Keys::default();
        let directory = tempfile::tempdir().unwrap();
        let selected_path = directory.path().join("b.jsonl");
        std::fs::write(&selected_path, "").unwrap();
        let mut picker = Picker::sessions(
            vec![
                Item {
                    label: "test-first".into(),
                    selection: Selection::Resume(directory.path().join("a.jsonl")),
                },
                Item {
                    label: "test-second".into(),
                    selection: Selection::Resume(selected_path.clone()),
                },
            ],
            directory.path().join("active.jsonl"),
            Default::default(),
        );
        picker.paste("test");
        picker.input(keys.first_binding("tui.select.down").unwrap(), &keys);
        picker.input(keys.first_binding("tui.editor.cursorLeft").unwrap(), &keys);
        let mut view = View {
            picker: Some(picker),
            ..Default::default()
        };
        let press = |view: &mut View, action| {
            view.picker
                .as_mut()
                .unwrap()
                .input(keys.first_binding(action).unwrap(), &keys)
        };
        assert!(
            view.ui_request(&json!({
                "id": uuid::Uuid::new_v4(), "method": "setWidget", "widgetKey": "fixture",
                "widgetLines": ["widget one", "widget two", "widget three"],
                "widgetPlacement": "aboveEditor",
            }))
            .unwrap()
            .is_none()
        );
        assert_eq!(
            view.widget_lines(&theme, 16, pi_rs::WidgetPlacement::AboveEditor)
                .len(),
            3
        );

        for height in [2, 3, 4] {
            let RegularOverlay {
                widgets,
                mut rows,
                cursor,
            } = view.regular_overlay(&args, &theme, 16, height, 7, &keys);
            assert_eq!(widgets.len(), height - 2);
            assert_eq!(rows.len(), 2);
            assert_eq!(cursor, Some((0, 3)));
            rows[0].mark_cursor(3);
            assert!(
                rows[0]
                    .spans
                    .iter()
                    .any(|span| span.inverse && span.text == "t")
            );
            assert_eq!(rows[1].background, Some(theme.color("selectedBg")));
            assert!(
                rows[1]
                    .spans
                    .iter()
                    .any(|span| span.text.contains("test-second"))
            );
        }
        assert!(matches!(
            press(&mut view, "tui.select.confirm"),
            Input::Select(Selection::Resume(path)) if path == selected_path
        ));

        assert!(matches!(
            press(&mut view, "app.session.delete"),
            Input::Continue
        ));
        let RegularOverlay {
            widgets,
            rows,
            cursor,
        } = view.regular_overlay(&args, &theme, 16, 3, 7, &keys);
        assert_eq!(widgets.len(), 1);
        assert!(cursor.is_none());
        assert_eq!(rows[0].spans[0].text, "Delete b.jsonl?");
        assert!(matches!(
            press(&mut view, "tui.select.confirm"),
            Input::Select(Selection::DeleteSession(path)) if path == selected_path
        ));

        assert!(matches!(
            press(&mut view, "tui.select.cancel"),
            Input::Continue
        ));
        assert!(matches!(
            press(&mut view, "app.session.rename"),
            Input::Continue
        ));
        view.picker.as_mut().unwrap().paste("renamed");
        let RegularOverlay {
            widgets,
            rows,
            cursor,
        } = view.regular_overlay(&args, &theme, 16, 3, 7, &keys);
        assert_eq!(widgets.len(), 1);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].spans[0].text, "Rename session");
        assert_eq!(rows[1].spans[0].text, "renamed");
        assert_eq!(cursor, Some((1, 7)));
        assert!(matches!(
            press(&mut view, "tui.select.confirm"),
            Input::Select(Selection::RenameSession(path, name)) if path == selected_path && name == "renamed"
        ));
    }

    #[test]
    fn extension_widgets_truncate_each_string_array_after_ten_lines() {
        let mut view = super::View::default();
        let set = |view: &mut super::View, key: &str, count: usize, placement: &str| {
            let lines: Vec<_> = (0..count).map(|index| format!("{key}-{index}")).collect();
            assert!(
                view.ui_request(&json!({
                    "id": uuid::Uuid::new_v4(), "method":"setWidget", "widgetKey":key,
                    "widgetLines":lines, "widgetPlacement":placement,
                }))
                .unwrap()
                .is_none()
            );
        };
        let theme =
            super::Theme::load("dark", &[], std::path::Path::new("."), false, false).unwrap();
        let rendered = |view: &super::View, placement| {
            view.widget_lines(&theme, 80, placement)
                .iter()
                .map(|line| {
                    line.spans
                        .iter()
                        .map(|span| span.text.as_str())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
        };
        set(&mut view, "ten", 10, "aboveEditor");
        set(&mut view, "eleven", 11, "aboveEditor");
        set(&mut view, "below", 11, "belowEditor");
        let above = rendered(&view, pi_rs::WidgetPlacement::AboveEditor);
        assert_eq!(above.len(), 21);
        assert_eq!(above[9], "ten-9");
        assert_eq!(above[10], "eleven-0");
        assert_eq!(above[19], "eleven-9");
        assert_eq!(above[20], "... (widget truncated)");
        let below = rendered(&view, pi_rs::WidgetPlacement::BelowEditor);
        assert_eq!(below.len(), 11);
        assert_eq!(below[10], "... (widget truncated)");
        set(&mut view, "eleven", 1, "aboveEditor");
        let updated = rendered(&view, pi_rs::WidgetPlacement::AboveEditor);
        assert_eq!(updated.len(), 11);
        assert_eq!(updated[10], "eleven-0");
    }

    #[test]
    fn extension_widgets_follow_registration_and_replacement_order() {
        let mut view = super::View::default();
        let set = |view: &mut super::View, key: &str, lines: Option<Vec<&str>>, placement: &str| {
            assert!(
                view.ui_request(&json!({
                    "id": uuid::Uuid::new_v4(), "method": "setWidget", "widgetKey": key,
                    "widgetLines": lines, "widgetPlacement": placement,
                }))
                .unwrap()
                .is_none()
            );
        };
        let theme =
            super::Theme::load("dark", &[], std::path::Path::new("."), false, false).unwrap();
        let rendered = |view: &super::View, placement| {
            view.widget_lines(&theme, 80, placement)
                .iter()
                .flat_map(|line| line.spans.iter().map(|span| span.text.as_str()))
                .collect::<String>()
        };
        set(&mut view, "z", Some(vec!["first"]), "aboveEditor");
        set(&mut view, "a", Some(vec!["second"]), "aboveEditor");
        assert_eq!(
            rendered(&view, pi_rs::WidgetPlacement::AboveEditor),
            "firstsecond"
        );
        set(&mut view, "z", Some(vec!["updated"]), "aboveEditor");
        assert_eq!(
            rendered(&view, pi_rs::WidgetPlacement::AboveEditor),
            "secondupdated"
        );
        set(&mut view, "a", Some(vec!["moved"]), "belowEditor");
        set(&mut view, "z", Some(vec!["later"]), "belowEditor");
        assert_eq!(
            rendered(&view, pi_rs::WidgetPlacement::BelowEditor),
            "movedlater"
        );
        set(&mut view, "a", None, "aboveEditor");
        set(&mut view, "a", Some(vec!["readded"]), "belowEditor");
        assert_eq!(
            rendered(&view, pi_rs::WidgetPlacement::BelowEditor),
            "laterreadded"
        );
        assert!(rendered(&view, pi_rs::WidgetPlacement::AboveEditor).is_empty());

        let mut full = super::View::default();
        for index in 0..64 {
            set(
                &mut full,
                &format!("widget-{index}"),
                Some(vec!["x"]),
                "aboveEditor",
            );
        }
        let rejected = full.ui_request(&json!({
            "id": uuid::Uuid::new_v4(), "method": "setWidget", "widgetKey": "overflow",
            "widgetLines": ["x"], "widgetPlacement": "aboveEditor",
        }));
        assert!(rejected.is_err());
        assert_eq!(full.widgets.len(), 64);
        assert_eq!(full.widgets.first().unwrap().0, "widget-0");
        set(
            &mut full,
            "widget-0",
            Some(vec!["replacement"]),
            "belowEditor",
        );
        assert_eq!(full.widgets.len(), 64);
        assert_eq!(full.widgets.last().unwrap().0, "widget-0");
        set(&mut full, "widget-0", None, "aboveEditor");
        assert_eq!(full.widgets.len(), 63);
    }

    #[test]
    fn tool_renderer_accepts_coalesced_previews_and_discards_reused_stream_indices() {
        let mut view = super::View::default();
        let options = crate::backend::ToolRenderOptions {
            expanded: false,
            show_images: false,
            output_pad: 0,
            expand_key: None,
            width: None,
        };
        view.tool_render_options = Some(options.clone());
        let delta = |id, name, args| {
            json!({
                "type":"tool_call_delta",
                "toolCallDelta":{"index":0,"id":id,"name":name,"arguments":args},
            })
        };
        view.receive(&delta("call", "lookup", r#"{"path":"exam"#));
        let tool = &view.streaming_tools[&0];
        let request = uuid::Uuid::new_v4();
        let pending = |request| super::PendingToolPreview {
            request,
            index: 0,
            generation: tool.generation,
            options: options.clone(),
            tool_name: tool.name.clone(),
            tool_call_id: tool.id.clone(),
        };
        let old_pending = pending(uuid::Uuid::new_v4());
        view.tool_preview_pending = Some(pending(request));
        view.receive(&delta("", "", r#"ple"}"#));
        let response = |id| json!({"id":id, "rendered":pi_rs::RenderedTool::default()});
        assert!(view.receive_tool_render(response(request)));
        assert_eq!(view.streaming_tools[&0].preview["path"], "example");
        assert!(matches!(
            view.streaming_tool_entries().next(),
            Some(super::Entry::Tool {
                rendered: Some(_),
                ..
            })
        ));

        view.receive(&delta("", "_more", ""));
        assert!(view.streaming_tools[&0].rendered.is_none());

        let obsolete = old_pending.request;
        view.tool_preview_pending = Some(old_pending);
        view.streaming_tools.clear();
        view.receive(&delta("next", "lookup", "{}"));
        assert!(!view.receive_tool_render(response(obsolete)));
        assert!(view.streaming_tools[&0].rendered.is_none());
    }

    #[test]
    fn tool_renderer_rotates_between_dirty_live_calls() {
        let mut view = super::View::default();
        for record in 1..=3 {
            view.add_tool(
                &pi_rs::Invocation {
                    operation_id: uuid::Uuid::new_v4(),
                    call: pi_rs::ToolCall {
                        id: format!("call-{record}"),
                        name: "lookup".into(),
                        arguments: "{}".into(),
                    },
                },
                Some(record),
            );
        }
        let (index, operation, _) = view.next_journal_tool_render().unwrap();
        assert_eq!(index, 2);
        view.tool_render_cursor = Some(index);
        // The newest call is still dirty. It must wait for the other live calls.
        assert_eq!(view.next_journal_tool_render().unwrap().0, 1);
        view.track_tool_render(&operation, 4, false);
        view.tool_render_cursor = Some(0);
        assert_eq!(view.next_journal_tool_render().unwrap().0, 1);
    }

    #[test]
    fn codemode_displays_live_and_cancelled_calls_alongside_script_output() {
        let mut view = super::View::default();
        let operation_id = uuid::Uuid::new_v4();
        let operation = operation_id.to_string();
        view.add_tool(
            &pi_rs::Invocation {
                operation_id,
                call: pi_rs::ToolCall {
                    id: "script".into(),
                    name: "codemode".into(),
                    arguments: "{}".into(),
                },
            },
            Some(1),
        );
        view.track_tool_render(&operation, 2, true);
        let update = |status| {
            json!({
                "toolCallId":"script","toolName":"codemode",
                "partialResult":{"content":[],"details":{"calls":[{"name":"echo","args":"{}","status":status}]}}
            })
        };
        assert!(view.render_tool_progress(&update("running")));
        assert!(matches!(&view.lines[0], Entry::Tool { output, .. } if output.contains("… echo")));
        assert!(view.render_tool_progress(&update("cancelled")));
        view.finish_tool(
            &operation,
            &pi_rs::Outcome::Failed("retained output".into()),
            None,
        );
        view.track_tool_render(&operation, 3, false);
        assert!(
            matches!(&view.lines[0], Entry::Tool { output, finished: true, .. }
            if output.contains("⊘ echo") && output.contains("retained output"))
        );
    }

    #[test]
    fn tool_renderer_projects_partial_results_until_the_matching_tool_finishes() {
        let mut view = super::View::default();
        let operation_id = uuid::Uuid::new_v4();
        let operation = operation_id.to_string();
        view.add_tool(
            &pi_rs::Invocation {
                operation_id,
                call: pi_rs::ToolCall {
                    id: "provider-id".into(),
                    name: "lookup".into(),
                    arguments: "{}".into(),
                },
            },
            Some(1),
        );
        view.track_tool_render(&operation, 2, true);
        let update = |text| {
            json!({
                "type":"tool_execution_update",
                "toolCallId":"provider-id",
                "toolName":"lookup",
                "partialResult":{"content":[{"type":"text","text":text}],"details":{"stage":2}},
            })
        };
        view.receive(&update("first"));
        let partial = &view.partial_tool_results[&operation];
        assert!(partial.is_partial && !partial.is_error);
        assert_eq!(partial.duration_ms, None);
        assert_eq!(partial.details.as_ref().unwrap()["stage"], 2);
        assert!(
            matches!(&view.lines[0], super::Entry::Tool { output, finished: false, .. } if output == "first")
        );

        let first = crate::backend::ToolRenderRecords {
            invocation: 1,
            started: Some(2),
            result: None,
            progress: 1,
            authorized_edit: false,
        };
        let request = uuid::Uuid::new_v4();
        view.tool_render_attempted.insert(operation.clone(), first);
        view.tool_render_pending = Some(super::PendingToolRender {
            request,
            operation: operation.clone(),
            records: first,
            retried: false,
        });
        view.receive(&update("next"));
        assert_eq!(
            view.partial_tool_results[&operation].content[0]["text"],
            "next"
        );
        assert!(
            view.receive_tool_render(
                json!({"id":request,"rendered":pi_rs::RenderedTool::default()})
            )
        );

        view.track_tool_render(&operation, 3, false);
        view.finish_tool(
            &operation,
            &pi_rs::Outcome::Succeeded("completed".into()),
            None,
        );
        view.receive(&update("late"));
        assert!(view.partial_tool_results.is_empty());
        assert!(matches!(&view.lines[0], super::Entry::Tool {
            output, finished: true, rendered: None, ..
        } if output == "completed"));
    }

    #[test]
    fn custom_entry_renderer_absence_omits_the_initial_row() {
        use super::Entry;

        let mut view = super::View::default();
        view.append("ordinary history");
        let entry = pi_rs::CustomEntry {
            custom_type: "card".into(),
            data: Some(serde_json::json!({"ignored":"private"})),
        };
        for id in 1..=4001 {
            view.show_custom_entry(id, &entry);
        }
        assert_eq!(view.custom_entry_count, 4000);
        assert!(matches!(view.lines[0], Entry::Notice(_)));
        assert!(matches!(view.lines[1], Entry::CustomRecord { id: 2, .. }));
        let Entry::CustomRecord { presentation, .. } = &mut view.lines[1] else {
            unreachable!()
        };
        *presentation = super::CustomEntryPresentation::Included;
        view.show_custom_entry(4002, &entry);
        assert!(matches!(view.lines[1], Entry::CustomRecord { id: 2, .. }));
        assert!(matches!(view.lines[2], Entry::CustomRecord { id: 4, .. }));
        let options = pi_rs::CustomMessageRenderOptions::default();
        view.custom_render_options = Some(options.clone());
        let request = uuid::Uuid::new_v4();
        view.custom_render_attempted.insert(4002);
        view.custom_render_pending = Some(super::TranscriptExtensionRenderPending {
            request,
            record: 4002,
            options,
        });
        assert!(
            !view.receive_transcript_extension_render(serde_json::json!({
                "id":request,"rendered":null,
            }))
        );
        assert!(matches!(
            view.lines.last(),
            Some(Entry::CustomRecord {
                presentation: super::CustomEntryPresentation::Omitted,
                rendered: None,
                ..
            })
        ));
        view.invalidate_custom_message_renderings();
        assert!(matches!(
            view.lines.last(),
            Some(Entry::CustomRecord {
                presentation: super::CustomEntryPresentation::Omitted,
                ..
            })
        ));
        view.refresh_transcript_extension_renderers();
        assert!(matches!(
            view.lines.last(),
            Some(Entry::CustomRecord {
                presentation: super::CustomEntryPresentation::Pending,
                ..
            })
        ));
    }

    #[test]
    fn tool_renderer_response_is_discarded_when_call_state_changes() {
        let mut view = super::View::default();
        let operation_id = uuid::Uuid::new_v4();
        let operation = operation_id.to_string();
        view.add_tool(
            &pi_rs::Invocation {
                operation_id,
                call: pi_rs::ToolCall {
                    id: "call".into(),
                    name: "lookup".into(),
                    arguments: "{}".into(),
                },
            },
            Some(1),
        );
        let original = crate::backend::ToolRenderRecords {
            invocation: 1,
            started: None,
            result: None,
            progress: 0,
            authorized_edit: false,
        };
        let request = uuid::Uuid::new_v4();
        view.tool_render_attempted
            .insert(operation.clone(), original);
        view.tool_render_pending = Some(super::PendingToolRender {
            request,
            operation: operation.clone(),
            records: original,
            retried: false,
        });
        view.track_tool_render(&operation, 2, true);
        let response = |id| {
            json!({
                "type":"tool_rendered", "id":id,
                "rendered": pi_rs::RenderedTool::default(),
            })
        };
        assert!(!view.receive_tool_render(response(request)));
        assert!(view.tool_render_pending.is_none());

        let started = crate::backend::ToolRenderRecords {
            started: Some(2),
            ..original
        };
        let request = uuid::Uuid::new_v4();
        view.tool_render_attempted
            .insert(operation.clone(), started);
        view.tool_render_pending = Some(super::PendingToolRender {
            request,
            operation: operation.clone(),
            records: started,
            retried: false,
        });
        assert!(!view.receive_tool_render(json!({"id":request,"rendered":null})));
        assert_eq!(view.tool_render_retry.remove(&operation), Some(started));
        assert!(!view.tool_render_attempted.contains_key(&operation));

        let request = uuid::Uuid::new_v4();
        view.tool_render_attempted
            .insert(operation.clone(), started);
        view.tool_render_pending = Some(super::PendingToolRender {
            request,
            operation,
            records: started,
            retried: true,
        });
        view.regular.committed = 1;
        assert!(view.receive_tool_render(response(request)));
        assert!(matches!(
            &view.lines[0],
            super::Entry::Tool {
                rendered: Some(_),
                ..
            }
        ));
        assert!(view.custom_render_redraw_at.is_some());
    }

    #[test]
    fn custom_message_render_responses_follow_transcript_and_expansion_state() {
        let mut view = super::View::default();
        let message = pi_rs::CustomMessage {
            custom_type: "card".into(),
            content: pi_rs::ContextContent::Text("fallback".into()),
            display: true,
            details: None,
        };
        view.show_custom_message(14, None, &message);
        view.regular.committed = 1;
        let renderers = std::collections::BTreeSet::from(["card".into()]);
        assert!(
            view.markdown_candidate(40, false, Some(&renderers))
                .is_none()
        );
        let collapsed = pi_rs::CustomMessageRenderOptions::default();
        let expanded = pi_rs::CustomMessageRenderOptions {
            expanded: true,
            ..Default::default()
        };
        let old_request = uuid::Uuid::new_v4();
        view.custom_render_options = Some(expanded.clone());
        view.custom_render_attempted.insert(14);
        view.custom_render_pending = Some(super::TranscriptExtensionRenderPending {
            request: old_request,
            record: 14,
            options: collapsed,
        });
        assert!(
            view.markdown_candidate(40, false, Some(&renderers))
                .is_none()
        );
        let rendered = serde_json::json!({"lines":[[{"text":"details"}]]});
        assert!(
            !view.receive_transcript_extension_render(serde_json::json!({
                "id":old_request,"rendered":rendered
            }))
        );
        assert!(matches!(
            &view.lines[0],
            super::Entry::CustomMessage { rendered: None, .. }
        ));

        assert!(
            view.markdown_candidate(40, false, Some(&renderers))
                .is_some()
        );
        let active_request = uuid::Uuid::new_v4();
        view.custom_render_pending = Some(super::TranscriptExtensionRenderPending {
            request: active_request,
            record: 14,
            options: expanded,
        });
        assert!(view.receive_transcript_extension_render(serde_json::json!({
            "id":active_request,"rendered":rendered
        })));
        assert!(matches!(
            &view.lines[0],
            super::Entry::CustomMessage {
                rendered: Some(_),
                ..
            }
        ));
        assert!(
            view.markdown_candidate(40, false, Some(&renderers))
                .is_none()
        );
        assert!(view.custom_render_redraw_at.is_some());
    }

    #[test]
    fn custom_message_display_flag_controls_terminal_visibility() {
        let mut view = super::View::default();
        let mut message = pi_rs::CustomMessage {
            custom_type: "example".into(),
            content: pi_rs::ContextContent::Text("visible content".into()),
            display: false,
            details: Some(serde_json::json!({"private": "metadata"})),
        };
        view.show_custom_message(1, None, &message);
        assert!(view.lines.is_empty());
        message.display = true;
        view.show_custom_message(1, None, &message);
        assert!(
            matches!(&view.lines[..], [super::Entry::CustomMessage { custom_type, text, .. }] if custom_type == "example" && text.original == "visible content")
        );
    }

    #[test]
    fn custom_message_blocks_are_joined_like_pi_without_rendering_details() {
        let mut view = super::View::default();
        let message = pi_rs::CustomMessage {
            custom_type: "fixture".into(),
            content: pi_rs::ContextContent::Blocks(vec![
                pi_rs::ContentBlock::Text {
                    text: "**first**".into(),
                    text_signature: None,
                },
                pi_rs::ContentBlock::Image {
                    data: String::new(),
                    mime_type: "image/png".into(),
                },
                pi_rs::ContentBlock::Image {
                    data: "bm90IGEgUE5H".into(),
                    mime_type: "image/png".into(),
                },
                pi_rs::ContentBlock::Text {
                    text: "second".into(),
                    text_signature: None,
                },
            ]),
            display: true,
            details: Some(serde_json::json!({"secret": "not displayed"})),
        };
        view.show_custom_message(1, None, &message);
        assert!(
            matches!(&view.lines[..], [super::Entry::CustomMessage { custom_type, text, .. }] if custom_type == "fixture" && text.original == "**first**\nsecond")
        );
        assert!(!view.lines[0].has_inline_images(true));
    }

    #[test]
    fn delivered_custom_messages_are_visible_live_and_on_reopen() {
        use super::TranscriptMarkdownKind::Custom;
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let mut args = super::Cli::parse_from(["pi"]);
        args.session = directory.path().join("session.jsonl");
        let source = "  **live**\n";
        let timestamp = "2026-12-11T00:00:00Z";
        let message = pi_rs::CustomMessage {
            custom_type: "fixture".into(),
            content: pi_rs::ContextContent::Text(source.into()),
            display: true,
            details: None,
        };
        let record = pi_rs::Record {
            timestamp: Some(timestamp.into()),
            run_id: None,
            version: 3,
            id: 1,
            parent: None,
            event: pi_rs::Event::CustomMessageDelivered {
                id: uuid::Uuid::new_v4(),
                message: message.clone(),
            },
        };
        let delivered_event = serde_json::to_value(&record.event).unwrap();
        let mut live = super::View::default();
        live.receive_worker(
            serde_json::json!({"type": "record", "record": record}),
            &mut args,
        );
        let mut session = pi_rs::Session::open(&args.session).unwrap();
        session.append_custom_message(message).unwrap();
        drop(session);
        let journal = std::fs::read_to_string(&args.session).unwrap();
        let mut replaced = false;
        let mut records = Vec::new();
        for line in journal.lines() {
            let mut value: serde_json::Value = serde_json::from_str(line).unwrap();
            if value["event"]["type"] == "custom_message" {
                value["event"] = delivered_event.clone();
                value["timestamp"] = serde_json::json!(timestamp);
                replaced = true;
            }
            records.push(serde_json::to_string(&value).unwrap());
        }
        assert!(replaced);
        let journal = format!("{}\n", records.join("\n"));
        std::fs::write(&args.session, &journal).unwrap();
        let mut restored = super::View::default();
        restored.restore(&args).unwrap();

        let renderers = Default::default();
        let theme = crate::ui::theme::Theme::system();
        for (view, replayed) in [(&mut live, false), (&mut restored, true)] {
            assert!(view.markdown_candidate(40, true, None).is_none());
            let (target, context, original) = view
                .markdown_candidate(40, false, Some(&renderers))
                .unwrap();
            assert_eq!(original, source);
            assert_eq!(super::markdown_input(&original, Custom), Some(source));
            assert_eq!(context.message_type, Custom);
            assert!(!context.is_streaming);
            let super::MarkdownTarget::Recorded { record_id, .. } = target else {
                panic!("expected a recorded custom-message target");
            };
            let record_id = record_id.expect("private record identity");
            assert_eq!(context.message_id, replayed.then_some(record_id));
            assert_eq!(context.timestamp.as_deref(), replayed.then_some(timestamp));
            assert_eq!(context.available_width, 40);

            let request = uuid::Uuid::new_v4();
            view.markdown_pending = Some(super::MarkdownPending {
                request,
                target,
                context,
                original,
            });
            assert!(view.receive_markdown_transform(
                &serde_json::json!({"id": request, "transformed": "**decorated**"})
            ));
            assert!(
                view.markdown_candidate(40, false, Some(&renderers))
                    .is_none()
            );
            let entry = view
                .lines
                .iter()
                .find(|entry| {
                    matches!(entry, super::Entry::CustomMessage { id, custom_type, text, .. }
                    if custom_type == "fixture" && text.original == source
                        && *id == record_id)
                })
                .unwrap();
            let rows = entry.render(
                &theme,
                42,
                false,
                true,
                crate::ui::render::TranscriptOptions {
                    padding: 1,
                    ..Default::default()
                },
            );
            assert!(rows.iter().any(|line| {
                line.background == Some(theme.color("customMessageBg"))
                    && line
                        .spans
                        .iter()
                        .any(|span| span.bold && span.text == "decorated")
            }));
        }
        assert_eq!(std::fs::read(&args.session).unwrap(), journal.as_bytes());
    }

    #[test]
    fn custom_message_markdown_rejects_reply_for_replaced_live_record() {
        let mut view = super::View::default();
        let message = pi_rs::CustomMessage {
            custom_type: "fixture".into(),
            content: pi_rs::ContextContent::Text("identical body".into()),
            display: true,
            details: None,
        };
        view.show_custom_message(14, None, &message);
        let renderers = Default::default();
        let (target, context, original) = view
            .markdown_candidate(40, false, Some(&renderers))
            .unwrap();
        assert_eq!(context.message_id, None);
        assert_eq!(context.timestamp, None);
        let request = uuid::Uuid::new_v4();
        view.markdown_pending = Some(super::MarkdownPending {
            request,
            target,
            context,
            original,
        });
        view.lines.clear();
        view.show_custom_message(15, None, &message);
        assert!(!view.receive_markdown_transform(
            &serde_json::json!({"id": request, "transformed": "stale rendering"})
        ));
        assert!(
            view.markdown_candidate(40, false, Some(&renderers))
                .is_some()
        );
    }

    #[test]
    fn program_resume_picker_cannot_recreate_a_removed_journal() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let mut args = super::Cli::parse_from(["pi"]);
        args.workspace = directory.path().canonicalize().unwrap();
        args.session = args.workspace.join("restored.jsonl");
        args.bind_existing_session();
        let path = args.session.clone();
        drop(pi_rs::Session::open(&path).unwrap());
        std::fs::remove_file(&path).unwrap();

        assert!(super::open_picker_session(&args, &path).is_err());
        let mut view = super::View::default();
        let result = super::select(
            super::Selection::RenameSession(path.clone(), "new label".into()),
            &mut args,
            &mut view,
            &mut super::Theme::system(),
            &mut None,
        );
        assert!(result.is_err());
        assert!(!path.exists());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn program_resume_picker_carries_bound_identity_through_an_alias() {
        use clap::Parser;
        use std::fs;
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let original = root.join("original");
        let other = root.join("other");
        fs::create_dir(&original).unwrap();
        fs::create_dir(&other).unwrap();
        let mut args = super::Cli::parse_from(["pi", "--offline", "--no-trust", "--no-extensions"]);
        args.workspace = original.clone();
        args.session = root.join("restored.jsonl");
        let journal = args.session.clone();
        pi_rs::Session::open(&journal)
            .unwrap()
            .set_working_directory(&original)
            .unwrap();
        let snapshot = super::super::program_resume::snapshot_bound_session(&args);
        if cfg!(target_os = "linux") && snapshot.is_err() {
            // Linux containers can place every temporary directory on overlayfs.
            return;
        }
        snapshot.unwrap();
        args.bind_existing_session();

        let alias = root.join("directory alias");
        symlink(&root, &alias).unwrap();
        let aliased_journal = alias.join("restored.jsonl");
        let file_alias = root.join("journal alias.jsonl");
        symlink(&journal, &file_alias).unwrap();
        assert_eq!(args.canonical_resume_path(file_alias.clone()), journal);

        args.workspace = other.clone();
        args.session = root.join("other.jsonl");
        let mut view = super::View::default();
        super::select(
            super::Selection::Resume(aliased_journal.clone()),
            &mut args,
            &mut view,
            &mut super::Theme::system(),
            &mut None,
        )
        .unwrap();
        assert_eq!(args.session, journal);
        assert_eq!(args.workspace, original);

        pi_rs::Session::open_existing(&journal)
            .unwrap()
            .set_working_directory(&other)
            .unwrap();
        let error = super::open_picker_session(&args, &aliased_journal)
            .err()
            .unwrap();
        assert!(
            error
                .to_string()
                .contains("differs from the registered workspace")
        );

        fs::remove_file(&journal).unwrap();
        assert!(args.open_session().is_err());
        assert_eq!(args.canonical_resume_path(aliased_journal.clone()), journal);
        args.session = aliased_journal;
        assert!(args.open_session().is_err());
        args.session = file_alias;
        assert!(args.open_session().is_err());
        assert!(!journal.exists());
    }

    #[test]
    fn thinking_model_picker_keeps_current_model_when_discovery_fails() {
        use clap::Parser;
        let mut args = super::Cli::parse_from(["pi"]);
        args.model = "offline-fixture".into();
        args.endpoint = "http://127.0.0.1:1/v1/chat/completions".into();
        args.offline = true;
        let mut view = super::View::default();
        super::start_model_picker(&args, &mut view, super::ModelListIntent::ThinkingSettings);
        let models = view
            .model_list
            .as_ref()
            .unwrap()
            .receiver
            .recv_timeout(std::time::Duration::from_secs(15))
            .unwrap()
            .unwrap()
            .models;
        assert_eq!(
            models.first().map(String::as_str),
            Some("ollama/offline-fixture")
        );
    }
    #[test]
    fn startup_picker_uses_resolved_themes_and_skips_malformed_ignored_files() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().join("workspace");
        let themes = workspace.join(".pi/themes");
        std::fs::create_dir_all(&themes).unwrap();
        std::fs::write(themes.join(".fdignore"), "ignored.json\n").unwrap();
        std::fs::write(themes.join("ignored.json"), "not valid JSON").unwrap();
        let mut selected: serde_json::Value =
            serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
        selected["name"] = serde_json::json!("selected");
        std::fs::write(themes.join("selected.json"), selected.to_string()).unwrap();
        let mut args = super::Cli::parse_from([
            "pi",
            "--no-extensions",
            "--no-skills",
            "--no-prompt-templates",
            "--no-context-files",
        ]);
        args.workspace = workspace;
        args.trusted = true;
        args.settings = super::super::config::Settings::default();
        args.use_theme = Some("ignored".into());
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "system");
        args.use_theme = Some("selected".into());
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "selected");
        args.no_themes = true;
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "system");
        args.themes.push(themes.join("selected.json"));
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "selected");
    }

    #[test]
    fn resume_picker_loads_unprepared_local_package_without_installing() {
        const CHILD: &str = "PI_RS_TEST_RESUME_PACKAGE_THEME_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let home = tempfile::tempdir().unwrap();
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "interactive::tests::resume_picker_loads_unprepared_local_package_without_installing", "--nocapture"])
                .env("PI_RS_HOME", home.path())
                .env("CARGO_NET_OFFLINE", "true")
                .env(CHILD, "1")
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn().unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(45);
            while child.try_wait().unwrap().is_none() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            if child.try_wait().unwrap().is_none() {
                let _ = child.kill();
                let _ = child.wait();
                panic!("package preparation blocked past the deadline");
            }
            let output = child.wait_with_output().unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        use clap::Parser;
        let home = super::super::config::agent_dir();
        let source = home.join("local-package");
        let themes = source.join("themes");
        let workspace = home.join("workspace");
        std::fs::create_dir_all(&themes).unwrap();
        std::fs::create_dir_all(&workspace).unwrap();
        let mut selected: serde_json::Value =
            serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
        selected["name"] = serde_json::json!("package-theme");
        std::fs::write(themes.join("theme.json"), selected.to_string()).unwrap();
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"packages":[source]}).to_string(),
        )
        .unwrap();
        let mut args = super::Cli::parse_from([
            "pi",
            "--no-extensions",
            "--no-skills",
            "--no-prompt-templates",
            "--no-context-files",
        ]);
        args.workspace = workspace;
        args.settings = super::super::config::Settings::default();
        args.use_theme = Some("package-theme".into());
        let index = home.join("packages/index.json");
        assert_eq!(
            super::startup_picker_theme(&args).unwrap().name,
            "package-theme"
        );
        assert!(!index.exists(), "picker must not prepare packages");
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"packages":["cargo:never-install-this-package"]}).to_string(),
        )
        .unwrap();
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "system");
        assert!(
            !index.exists(),
            "missing remote packages must not be installed"
        );

        // A directly selected local package remains explicit with auto-discovery off.
        std::fs::write(home.join("settings.json"), "{}").unwrap();
        args.no_themes = true;
        args.extensions.push(source.to_string_lossy().into_owned());
        assert_eq!(
            super::startup_picker_theme(&args).unwrap().name,
            "package-theme"
        );
        args.extensions.clear();
        args.no_themes = false;

        // Global declarations work without project trust, but package filters
        // still apply before any local theme enters the picker.
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"packages":[{"source":source,"autoload":false}]}).to_string(),
        )
        .unwrap();
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "system");
        std::fs::write(home.join("settings.json"), serde_json::json!({"packages":[{"source":source,"autoload":false,"themes":["+themes/theme.json"]},"cargo:never-install-this-package"]}).to_string()).unwrap();
        assert_eq!(
            super::startup_picker_theme(&args).unwrap().name,
            "package-theme"
        );
        assert!(!index.exists());

        // A project package is visible only after project trust is granted.
        std::fs::write(home.join("settings.json"), "{}").unwrap();
        let project = args.workspace.join(".pi");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::write(
            project.join("settings.json"),
            serde_json::json!({"packages":[source]}).to_string(),
        )
        .unwrap();
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "system");
        args.trusted = true;
        assert_eq!(
            super::startup_picker_theme(&args).unwrap().name,
            "package-theme"
        );
        args.trusted = false;

        // Cargo metadata is parsed as data: even a build script is never run.
        let cargo_source = home.join("cargo-package");
        std::fs::create_dir_all(cargo_source.join("palette")).unwrap();
        std::fs::write(cargo_source.join("Cargo.toml"), "[package]\nname='fixture'\nversion='0.1.0'\n[package.metadata.pi]\nthemes=['palette/theme.json']\n").unwrap();
        let sentinel = home.join("build-ran");
        std::fs::write(
            cargo_source.join("build.rs"),
            format!(
                "fn main() {{ std::fs::write({:?}, \"bad\").unwrap(); }}",
                sentinel
            ),
        )
        .unwrap();
        selected["name"] = serde_json::json!("cargo-theme");
        std::fs::write(
            cargo_source.join("palette/theme.json"),
            selected.to_string(),
        )
        .unwrap();
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"packages":[cargo_source]}).to_string(),
        )
        .unwrap();
        args.use_theme = Some("cargo-theme".into());
        assert_eq!(
            super::startup_picker_theme(&args).unwrap().name,
            "cargo-theme"
        );
        assert!(!sentinel.exists());
        assert!(!index.exists());

        args.use_theme = Some("package-theme".into());
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"packages":[source]}).to_string(),
        )
        .unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(super::super::packages::prepare(&args))
            .unwrap();
        assert!(index.exists());
        assert_eq!(
            super::startup_picker_theme(&args).unwrap().name,
            "package-theme"
        );
        let broken = home.join("broken.json");
        std::fs::write(&broken, "not JSON").unwrap();
        args.themes.push(broken);
        assert_eq!(
            super::startup_picker_theme(&args).unwrap().name,
            "package-theme"
        );

        // Pi package.json manifests work before and after normal preparation,
        // including a BOM; scripts are data and are never executed.
        let pi_source = home.join("pi-package");
        std::fs::create_dir_all(pi_source.join("assets")).unwrap();
        selected["name"] = serde_json::json!("pi-theme");
        std::fs::write(pi_source.join("assets/visual.json"), selected.to_string()).unwrap();
        std::fs::create_dir_all(pi_source.join("extensions")).unwrap();
        let extension = pi_source.join("extensions/unexpected");
        std::fs::write(
            &extension,
            format!("#!/bin/sh\ntouch '{}'\n", sentinel.display()),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let pi_manifest = serde_json::json!({"version":"1.0.0", "pi":{"themes":["assets/visual.json"]},
            "scripts":{"prepare":"must-not-run"}});
        std::fs::write(
            pi_source.join("package.json"),
            format!("\u{feff}{pi_manifest}"),
        )
        .unwrap();
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"packages":[pi_source]}).to_string(),
        )
        .unwrap();
        args.use_theme = Some("pi-theme".into());
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "pi-theme");
        assert!(
            !sentinel.exists(),
            "picker must not execute package extensions"
        );
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(super::super::packages::prepare(&args))
            .unwrap();
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "pi-theme");
        assert!(
            !sentinel.exists(),
            "preparation must not execute undeclared extensions"
        );
        let index_text = std::fs::read_to_string(&index).unwrap();
        assert!(
            index_text.contains("pi-package"),
            "package must actually be prepared"
        );

        // Simulate an index written before package.json themes were supported.
        // It may also contain native resources that the Pi manifest excludes.
        let mut old_index: serde_json::Value = serde_json::from_str(&index_text).unwrap();
        let cached = old_index
            .as_object_mut()
            .unwrap()
            .values_mut()
            .find(|entry| {
                entry["source"]
                    .as_str()
                    .and_then(|source| std::fs::canonicalize(source).ok())
                    == std::fs::canonicalize(&pi_source).ok()
            })
            .unwrap();
        cached["resources"]["themes"] = serde_json::json!([]);
        let canonical_source = pi_source.canonicalize().unwrap();
        cached["resources"]["extensions"] =
            serde_json::json!([canonical_source.join("extensions/unexpected")]);
        cached["resources"]["skills"] =
            serde_json::json!([canonical_source.join("skills/old/SKILL.md")]);
        cached["resources"]["prompts"] =
            serde_json::json!([canonical_source.join("prompts/old.md")]);
        let old_index = old_index.to_string();
        std::fs::write(&index, &old_index).unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(super::super::packages::prepare(&args))
            .unwrap();
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "pi-theme");
        let resources = super::super::packages::resources(&args).unwrap();
        assert_eq!(
            resources.themes,
            vec![pi_source.join("assets/visual.json").canonicalize().unwrap()]
        );
        assert!(resources.extensions.is_empty());
        assert_eq!(std::fs::read_to_string(&index).unwrap(), old_index);
        assert!(!sentinel.exists());
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"packages":[{"source":pi_source,"autoload":false}]}).to_string(),
        )
        .unwrap();
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "system");
        assert!(
            super::super::packages::resources(&args)
                .unwrap()
                .themes
                .is_empty()
        );
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"packages":[pi_source]}).to_string(),
        )
        .unwrap();

        // The higher-priority Pi manifest must not hide an unusable Cargo file.
        std::fs::write(
            pi_source.join("pi-package.json"),
            r#"{"pi":{"themes":["assets/visual.json"]}}"#,
        )
        .unwrap();
        std::fs::write(pi_source.join("Cargo.toml"), "[invalid").unwrap();
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "system");
        let resources = super::super::packages::resources(&args).unwrap();
        assert!(resources.themes.is_empty() && resources.extensions.is_empty());
        assert!(!sentinel.exists());
        std::fs::remove_file(pi_source.join("Cargo.toml")).unwrap();
        std::fs::remove_file(pi_source.join("pi-package.json")).unwrap();

        // A cached pre-upgrade package must obey each current manifest format.
        // Force preparation through a transient declaration as well as checking
        // the cached resolution path used by normal startup.
        std::fs::create_dir_all(pi_source.join("src")).unwrap();
        std::fs::write(pi_source.join("src/lib.rs"), "pub fn fixture() {}\n").unwrap();
        for format in ["pi-package", "cargo", "package"] {
            std::fs::write(&index, &old_index).unwrap();
            match format {
                "pi-package" => std::fs::write(pi_source.join("pi-package.json"), r#"{"pi":{"themes":["assets/visual.json"]}}"#).unwrap(),
                "cargo" => std::fs::write(pi_source.join("Cargo.toml"), "[package]\nname='upgrade-fixture'\nversion='0.1.0'\nedition='2021'\n[package.metadata.pi]\nthemes=['assets/visual.json']\n").unwrap(),
                _ => {}
            }
            assert_eq!(
                super::startup_picker_theme(&args).unwrap().name,
                "pi-theme",
                "{format}"
            );
            let resources = super::super::packages::resources(&args).unwrap();
            assert_eq!(resources.themes.len(), 1, "{format}");
            assert!(
                resources.extensions.is_empty()
                    && resources.skills.is_empty()
                    && resources.prompts.is_empty(),
                "{format}"
            );
            args.extensions
                .push(pi_source.to_string_lossy().into_owned());
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(super::super::packages::prepare(&args))
                .unwrap();
            assert_ne!(
                std::fs::read_to_string(&index).unwrap(),
                old_index,
                "{format} was not prepared"
            );
            let prepared = super::super::packages::transient_resources(&args).unwrap();
            assert!(
                prepared.extensions.is_empty()
                    && prepared.skills.is_empty()
                    && prepared.prompts.is_empty(),
                "{format}"
            );
            assert!(
                !sentinel.exists(),
                "{format} executed an undeclared extension"
            );
            args.extensions.clear();
            if format == "pi-package" {
                std::fs::remove_file(pi_source.join("pi-package.json")).unwrap();
            }
            if format == "cargo" {
                std::fs::remove_file(pi_source.join("Cargo.toml")).unwrap();
            }
        }

        // Still-declared cached resources remain available after filtering.
        std::fs::create_dir_all(pi_source.join("skills/old")).unwrap();
        std::fs::create_dir_all(pi_source.join("prompts")).unwrap();
        std::fs::write(
            pi_source.join("skills/old/SKILL.md"),
            "---\nname: old\n---\n",
        )
        .unwrap();
        std::fs::write(pi_source.join("prompts/old.md"), "prompt").unwrap();
        std::fs::write(&index, &old_index).unwrap();
        std::fs::write(pi_source.join("pi-package.json"), r#"{"pi":{"extensions":["extensions/unexpected"],"skills":["skills/old"],"prompts":["prompts/old.md"],"themes":["assets/visual.json"]}}"#).unwrap();
        let declared = super::super::packages::resources(&args).unwrap();
        assert_eq!(declared.extensions.len(), 1);
        assert_eq!(declared.skills.len(), 1);
        assert_eq!(declared.prompts.len(), 1);
        assert!(!sentinel.exists());
        std::fs::remove_file(pi_source.join("pi-package.json")).unwrap();

        // Old indexes for local, Git and registry packages all carry a package
        // root. Revalidate that root and apply exclusions to the whole list.
        use sha2::Digest;
        let manifest_path = pi_source.join("pi-package.json");
        let manifest_with_exclusion = r#"{"pi":{"extensions":["extensions","!extensions/unexpected"],"themes":["assets/visual.json"]}}"#;
        for source in [
            pi_source
                .canonicalize()
                .unwrap()
                .to_string_lossy()
                .into_owned(),
            "git:https://example.invalid/example/pkg".into(),
            "cargo:example-pkg@1.0.0".into(),
        ] {
            std::fs::write(&manifest_path, manifest_with_exclusion).unwrap();
            let mut entries: serde_json::Value = serde_json::from_str(&old_index).unwrap();
            let old_key = entries
                .as_object()
                .unwrap()
                .iter()
                .find(|(_, entry)| {
                    entry["source"]
                        .as_str()
                        .and_then(|s| std::fs::canonicalize(s).ok())
                        == Some(canonical_source.clone())
                })
                .map(|(key, _)| key.clone())
                .unwrap();
            let mut cached = entries.as_object_mut().unwrap().remove(&old_key).unwrap();
            cached["source"] = serde_json::json!(source);
            let key = format!("{:x}", sha2::Sha256::digest(source.as_bytes()));
            entries.as_object_mut().unwrap().insert(key, cached);
            std::fs::write(&index, entries.to_string()).unwrap();
            std::fs::write(
                home.join("settings.json"),
                serde_json::json!({"packages":[source]}).to_string(),
            )
            .unwrap();
            assert_eq!(
                super::startup_picker_theme(&args).unwrap().name,
                "pi-theme",
                "{source}"
            );
            let resources = super::super::packages::resources(&args).unwrap();
            assert!(
                resources.extensions.is_empty()
                    && resources.skills.is_empty()
                    && resources.prompts.is_empty(),
                "{source}"
            );
            assert_eq!(resources.themes.len(), 1, "{source}");
            std::fs::write(&manifest_path, r#"{"pi":null}"#).unwrap();
            assert_eq!(
                super::startup_picker_theme(&args).unwrap().name,
                "system",
                "{source}"
            );
            let invalid = super::super::packages::resources(&args).unwrap();
            assert!(
                invalid.extensions.is_empty()
                    && invalid.skills.is_empty()
                    && invalid.prompts.is_empty()
                    && invalid.themes.is_empty(),
                "{source}"
            );
            assert!(!sentinel.exists(), "{source} executed a cached extension");
        }
        // Fresh local preparation must not launch the excluded executable.
        std::fs::write(&manifest_path, manifest_with_exclusion).unwrap();
        std::fs::write(&index, &old_index).unwrap();
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"packages":[pi_source]}).to_string(),
        )
        .unwrap();
        args.extensions
            .push(pi_source.to_string_lossy().into_owned());
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(super::super::packages::prepare(&args))
            .unwrap();
        assert_ne!(std::fs::read_to_string(&index).unwrap(), old_index);
        assert!(
            super::super::packages::transient_resources(&args)
                .unwrap()
                .extensions
                .is_empty()
        );
        assert!(
            !sentinel.exists(),
            "preparation executed an excluded extension"
        );
        args.extensions.clear();
        std::fs::remove_file(&manifest_path).unwrap();

        // Cargo without Pi metadata must honor package.json during both
        // cached resolution and a fresh preparation of the package.
        let cargo_manifest = pi_source.join("Cargo.toml");
        let package_manifest = pi_source.join("package.json");
        let cargo_plain =
            "[package]\nname='mixed-upgrade-fixture'\nversion='0.1.0'\nedition='2021'\n";
        std::fs::write(&cargo_manifest, cargo_plain).unwrap();
        std::fs::write(&package_manifest, format!("\u{feff}{pi_manifest}")).unwrap();
        std::fs::write(&index, &old_index).unwrap();
        assert_eq!(super::startup_picker_theme(&args).unwrap().name, "pi-theme");
        let cached = super::super::packages::resources(&args).unwrap();
        assert_eq!(cached.themes.len(), 1);
        assert!(
            cached.extensions.is_empty() && cached.skills.is_empty() && cached.prompts.is_empty()
        );
        args.extensions
            .push(pi_source.to_string_lossy().into_owned());
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(super::super::packages::prepare(&args))
            .unwrap();
        assert_ne!(
            std::fs::read_to_string(&index).unwrap(),
            old_index,
            "mixed package not prepared"
        );
        let prepared = super::super::packages::transient_resources(&args).unwrap();
        assert_eq!(prepared.themes.len(), 1);
        assert!(
            prepared.extensions.is_empty()
                && prepared.skills.is_empty()
                && prepared.prompts.is_empty()
        );
        assert!(
            !sentinel.exists(),
            "mixed package executed undeclared extension"
        );
        args.extensions.clear();

        // Even when Cargo or pi-package.json has higher precedence, a present
        // malformed package.json must fail before Cargo runs its build script.
        for higher in ["none", "cargo", "native"] {
            let cargo = if higher == "cargo" {
                format!("{cargo_plain}[package.metadata.pi]\nthemes=['assets/visual.json']\n")
            } else {
                cargo_plain.to_owned()
            };
            std::fs::write(&cargo_manifest, cargo).unwrap();
            if higher == "native" {
                std::fs::write(
                    &manifest_path,
                    r#"{"pi":{"themes":["assets/visual.json"]}}"#,
                )
                .unwrap();
            }
            std::fs::write(&package_manifest, r#"{"pi":{"extensions":42}}"#).unwrap();
            std::fs::write(
                pi_source.join("build.rs"),
                format!(
                    "fn main() {{ std::fs::write({:?}, \"bad\").unwrap(); }}",
                    sentinel
                ),
            )
            .unwrap();
            std::fs::write(&index, &old_index).unwrap();
            assert_eq!(
                super::startup_picker_theme(&args).unwrap().name,
                "system",
                "{higher}"
            );
            let invalid = super::super::packages::resources(&args).unwrap();
            assert!(
                invalid.extensions.is_empty()
                    && invalid.skills.is_empty()
                    && invalid.prompts.is_empty()
                    && invalid.themes.is_empty(),
                "{higher}"
            );
            let mut empty_index: serde_json::Value = serde_json::from_str(&old_index).unwrap();
            empty_index.as_object_mut().unwrap().retain(|_, entry| {
                entry["source"]
                    .as_str()
                    .and_then(|s| std::fs::canonicalize(s).ok())
                    != Some(canonical_source.clone())
            });
            let empty_index = empty_index.to_string();
            std::fs::write(&index, &empty_index).unwrap();
            args.extensions
                .push(pi_source.to_string_lossy().into_owned());
            assert!(
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(super::super::packages::prepare(&args))
                    .is_err(),
                "{higher}"
            );
            assert_eq!(
                std::fs::read_to_string(&index).unwrap(),
                empty_index,
                "{higher}"
            );
            assert!(!sentinel.exists(), "{higher} ran build script or extension");
            args.extensions.clear();
            std::fs::remove_file(pi_source.join("build.rs")).unwrap();
            if higher == "native" {
                std::fs::remove_file(&manifest_path).unwrap();
            }
        }
        std::fs::remove_file(&cargo_manifest).unwrap();
        std::fs::write(&package_manifest, format!("\u{feff}{pi_manifest}")).unwrap();

        // Invalid resource fields and invalid pi values must be rejected both
        // for cached startup and before preparation can run any build script.
        for case in [
            "native-null",
            "native-string",
            "native-array",
            "native-extensions",
            "cargo-scalar",
            "cargo-extensions",
            "package-extensions",
            "package-skills",
            "package-prompts",
            "package-themes",
        ] {
            std::fs::write(&index, &old_index).unwrap();
            let (name, body) = match case {
                "native-null" => ("pi-package.json", r#"{"pi":null}"#.to_owned()),
                "native-string" => ("pi-package.json", r#"{"pi":"bad"}"#.to_owned()),
                "native-array" => ("pi-package.json", r#"{"pi":[]}"#.to_owned()),
                "native-extensions" => ("pi-package.json", r#"{"pi":{"extensions":42}}"#.to_owned()),
                "cargo-scalar" => ("Cargo.toml", "[package]\nname='invalid-fixture'\nversion='0.1.0'\n[package.metadata]\npi=42\n".to_owned()),
                "cargo-extensions" => ("Cargo.toml", "[package]\nname='invalid-fixture'\nversion='0.1.0'\n[package.metadata.pi]\nextensions=42\n".to_owned()),
                _ => ("package.json", format!(r#"{{"pi":{{"{}":42,"themes":[]}}}}"#, case.strip_prefix("package-").unwrap())),
            };
            // Avoid duplicate JSON keys for the invalid themes case.
            let body = if case == "package-themes" {
                r#"{"pi":{"themes":42}}"#.to_owned()
            } else {
                body
            };
            std::fs::write(pi_source.join(name), body).unwrap();
            if case.starts_with("cargo-") {
                std::fs::write(
                    pi_source.join("build.rs"),
                    format!(
                        "fn main() {{ std::fs::write({:?}, \"bad\").unwrap(); }}",
                        sentinel
                    ),
                )
                .unwrap();
            }
            assert_eq!(
                super::startup_picker_theme(&args).unwrap().name,
                "system",
                "{case}"
            );
            let resources = super::super::packages::resources(&args).unwrap();
            assert!(
                resources.extensions.is_empty()
                    && resources.skills.is_empty()
                    && resources.prompts.is_empty()
                    && resources.themes.is_empty(),
                "{case}"
            );
            args.extensions
                .push(pi_source.to_string_lossy().into_owned());
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(super::super::packages::prepare(&args))
                .unwrap();
            assert_eq!(
                std::fs::read_to_string(&index).unwrap(),
                old_index,
                "{case}"
            );
            assert!(!sentinel.exists(), "{case} executed an extension");
            args.extensions.clear();
            if name != "package.json" {
                std::fs::remove_file(pi_source.join(name)).unwrap();
            }
            if case.starts_with("cargo-") {
                std::fs::remove_file(pi_source.join("build.rs")).unwrap();
            }
            std::fs::write(
                pi_source.join("package.json"),
                format!("\u{feff}{pi_manifest}"),
            )
            .unwrap();
        }

        // Present but malformed or unreadable manifests must never be treated
        // as absent and trigger conventional executable discovery.
        for case in ["malformed", "unreadable", "invalid-pi", "invalid-root"] {
            let invalid_source = home.join(format!("invalid-{case}"));
            std::fs::create_dir_all(invalid_source.join("extensions")).unwrap();
            let unexpected = invalid_source.join("extensions/unexpected");
            std::fs::write(
                &unexpected,
                format!("#!/bin/sh\ntouch '{}'\n", sentinel.display()),
            )
            .unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&unexpected, std::fs::Permissions::from_mode(0o755))
                    .unwrap();
            }
            match case {
                "malformed" => {
                    std::fs::write(invalid_source.join("package.json"), "{not valid JSON").unwrap()
                }
                "invalid-pi" => {
                    std::fs::write(invalid_source.join("package.json"), r#"{"pi":"invalid"}"#)
                        .unwrap()
                }
                "invalid-root" => {
                    std::fs::write(invalid_source.join("package.json"), "[]").unwrap()
                }
                _ => {
                    // Reading a directory as a file fails on all supported platforms.
                    std::fs::create_dir(invalid_source.join("package.json")).unwrap();
                }
            }
            std::fs::write(
                home.join("settings.json"),
                serde_json::json!({"packages":[invalid_source]}).to_string(),
            )
            .unwrap();
            let before = std::fs::read(&index).unwrap();
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(super::super::packages::prepare(&args))
                .unwrap();
            assert!(!sentinel.exists(), "{case} manifest executed an extension");
            assert_eq!(
                std::fs::read(&index).unwrap(),
                before,
                "{case} package was indexed"
            );
        }

        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            use std::os::unix::fs::{PermissionsExt, symlink};
            for name in ["pi-package.json", "Cargo.toml"] {
                for kind in ["fifo", "broken-link"] {
                    let invalid = home.join(format!("invalid-{name}-{kind}"));
                    std::fs::create_dir_all(invalid.join("extensions")).unwrap();
                    let unexpected = invalid.join("extensions/unexpected");
                    std::fs::write(
                        &unexpected,
                        format!("#!/bin/sh\ntouch '{}'\n", sentinel.display()),
                    )
                    .unwrap();
                    std::fs::set_permissions(&unexpected, std::fs::Permissions::from_mode(0o755))
                        .unwrap();
                    let path = invalid.join(name);
                    if kind == "fifo" {
                        let name = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
                        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
                    } else {
                        symlink(invalid.join("missing"), &path).unwrap();
                    }
                    std::fs::write(
                        home.join("settings.json"),
                        serde_json::json!({"packages":[invalid]}).to_string(),
                    )
                    .unwrap();
                    let before = std::fs::read(&index).unwrap();
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap()
                        .block_on(super::super::packages::prepare(&args))
                        .unwrap();
                    assert!(!sentinel.exists(), "{name} {kind} executed an extension");
                    assert_eq!(
                        std::fs::read(&index).unwrap(),
                        before,
                        "{name} {kind} was indexed"
                    );
                }
            }
        }

        // A regular Cargo manifest still follows the normal offline build path.
        let valid_cargo = home.join("valid-cargo");
        std::fs::create_dir_all(valid_cargo.join("src")).unwrap();
        std::fs::create_dir_all(valid_cargo.join("palette")).unwrap();
        std::fs::write(valid_cargo.join("Cargo.toml"), "[package]\nname='local-theme-fixture'\nversion='0.1.0'\nedition='2021'\n[package.metadata.pi]\nthemes=['palette/theme.json']\n").unwrap();
        std::fs::write(valid_cargo.join("src/lib.rs"), "pub fn fixture() {}\n").unwrap();
        selected["name"] = serde_json::json!("prepared-cargo-theme");
        std::fs::write(valid_cargo.join("palette/theme.json"), selected.to_string()).unwrap();
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"packages":[valid_cargo]}).to_string(),
        )
        .unwrap();
        args.offline = true;
        args.use_theme = Some("prepared-cargo-theme".into());
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(super::super::packages::prepare(&args))
            .unwrap();
        assert!(
            std::fs::read_to_string(&index)
                .unwrap()
                .contains("valid-cargo")
        );
        assert_eq!(
            super::startup_picker_theme(&args).unwrap().name,
            "prepared-cargo-theme"
        );
        assert!(!sentinel.exists());
    }

    #[test]
    fn theme_selection_catalog_and_palette_skip_the_same_oversized_duplicate() {
        use super::*;

        let directory = tempfile::tempdir().unwrap();
        let large = directory.path().join("large.json");
        let valid = directory.path().join("valid.json");
        let mut theme: Value =
            serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
        theme["name"] = json!("custom");
        std::fs::write(&large, format!("{}{}", " ".repeat(256 * 1024), theme)).unwrap();
        std::fs::write(&valid, theme.to_string()).unwrap();

        let paths = [large, valid.clone()];
        let selected = load_resolved_theme("custom", &paths, directory.path(), false).unwrap();
        let snapshot = pi_rs_workbench::theme_resources::extension_theme_snapshot(&paths).unwrap();
        let listed = snapshot
            .catalog()
            .iter()
            .find(|theme| theme.name == "custom")
            .unwrap();
        assert_eq!(selected.path, Some(valid));
        assert_eq!(listed.path, selected.path);
        assert_eq!(
            snapshot.palette("custom"),
            Some(&selected.extension_palette())
        );
    }

    #[test]
    fn theme_settings_preview_skips_unrelated_invalid_theme() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let broken = directory.path().join("broken.json");
        let selected = directory.path().join("selected.json");
        std::fs::write(&broken, "not JSON").unwrap();
        let mut value: serde_json::Value =
            serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
        value["name"] = serde_json::json!("fixture-theme");
        std::fs::write(&selected, value.to_string()).unwrap();
        let mut args = super::Cli::parse_from(["pi"]);
        args.theme_paths = vec![broken, selected];
        let original = super::Theme::system();
        let state =
            super::ThemeSettings::new(super::Picker::new("Settings", vec![]), &args, &original);
        let mut picker = state.picker(&args);
        picker.paste("fixture-theme");
        assert_eq!(state.preview(&picker, &args).unwrap().name, "fixture-theme");
    }

    #[test]
    fn theme_settings_previews_selection_without_changing_original() {
        use clap::Parser;
        let mut args = super::Cli::parse_from(["pi"]);
        args.use_theme = Some("dark".into());
        let dark = super::Theme::load("dark", &[], &args.workspace, false, false).unwrap();
        let state = super::ThemeSettings::new(super::Picker::new("Settings", vec![]), &args, &dark);
        let mut picker = state.picker(&args);
        picker.paste("light");
        assert_eq!(state.preview(&picker, &args).unwrap().name, "light");
        assert_eq!(state.original.name, "dark");
        assert_eq!(args.use_theme.as_deref(), Some("dark"));
    }
    #[test]
    fn streams_tool_arguments_without_committing_preview() {
        let mut view = super::View::default();
        view.receive(&serde_json::json!({"type":"tool_call_delta","toolCallDelta":{"index":0,"name":"read","arguments":"{\"path\":\"src/li"}}));
        let entries: Vec<_> = view.streaming_tool_entries().collect();
        assert!(
            matches!(&entries[..], [super::Entry::Tool { name, arguments, finished: false, .. }] if name == "read" && serde_json::from_str::<serde_json::Value>(arguments).unwrap()["path"] == "src/li")
        );
        assert!(view.lines.is_empty());
        view.receive(&serde_json::json!({"type":"record","record":{"event":{"type":"assistant","content":"","invocations":[{"operation_id":"op","call":{"name":"read","arguments":"{\"path\":\"src/lib.rs\"}"}}]}}}));
        assert!(view.streaming_tools.is_empty());
        assert!(
            matches!(&view.lines[..], [super::Entry::Tool { id, name, .. }] if id == "op" && name == "read")
        );
        view.receive(&serde_json::json!({"type":"tool_call_delta","toolCallDelta":{"index":0,"name":"read","arguments":"{\"path\":\"x"}}));
        view.settle();
        assert!(view.streaming_tools.is_empty());
    }

    #[test]
    fn extension_theme_instance_is_local_and_ignores_provenance_path() {
        use super::*;
        use crate::extension_ui::PreparedTheme;
        use clap::Parser;
        use crossterm::style::Color;
        let mut args = Cli::parse_from(["pi", "--use-theme", "light"]);
        let mut view = View::default();
        let mut theme = Theme::system();
        let palette = serde_json::from_value(json!({
            "name":"system", "path":"relative.json", "colors":{
                "accent":{"kind":"rgb","r":1,"g":2,"b":3}
            }, "dim":["accent"]
        }))
        .unwrap();
        assert_eq!(
            view.apply_extension_theme(PreparedTheme::Palette { palette }, &mut args, &mut theme),
            pi_rs::UiResponse::ThemeChanged(pi_rs::UiThemeChange {
                success: true,
                error: None,
            })
        );
        assert_eq!(theme.color("accent"), Color::Rgb { r: 1, g: 2, b: 3 });
        assert!(theme.is_dim("accent"));
        assert!(theme.path.is_none());
        assert!(!theme.uses_terminal_colors());
        assert!(view.regular.redraw);
        assert_eq!(args.theme_setting(), Some("light"));

        let bad = serde_json::from_value(json!({"name":"invalid","colors":{},"dim":[]})).unwrap();
        assert!(matches!(
            view.apply_extension_theme(
                PreparedTheme::Palette { palette: bad },
                &mut args,
                &mut theme
            ),
            pi_rs::UiResponse::ThemeChanged(pi_rs::UiThemeChange {
                success: false,
                error: Some(_),
            })
        ));
        assert_eq!(theme.color("accent"), Color::Rgb { r: 1, g: 2, b: 3 });
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn extension_theme_instance_survives_ambient_picker_refresh() {
        use super::*;
        use clap::Parser;

        let args = Cli::parse_from(["pi", "--use-theme", "light/dark"]);
        let mut theme = Theme::from_extension_palette(Theme::system().extension_palette()).unwrap();
        let expected = theme.clone().extension_palette();
        let mut settings = ThemeSettings::new(Picker::new("Settings", vec![]), &args, &theme);
        settings.stage = ThemeSettingsStage::Single;
        let mut picker = settings.picker(&args);
        picker.paste("light");
        assert_eq!(settings.preview(&picker, &args).unwrap().name, "light");
        let mut view = View {
            picker: Some(picker),
            theme_settings: Some(settings),
            ..View::default()
        };

        refresh_terminal_theme_selection(&args, &mut view, &mut theme);
        assert!(theme.is_extension_instance());
        assert_eq!(theme.clone().extension_palette(), expected);
        view.picker = None;
        view.theme_settings = None;
        refresh_terminal_theme_selection(&args, &mut view, &mut theme);
        assert!(theme.is_extension_instance());
        assert_eq!(theme.extension_palette(), expected);
    }

    #[test]
    fn resolved_theme_load_does_not_expand_replaced_directories() {
        use super::*;

        let dir = tempfile::tempdir().unwrap();
        let resolved = dir.path().join("replaced.json");
        std::fs::create_dir(&resolved).unwrap();
        let mut file: Value =
            serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
        file["name"] = json!("unlisted");
        std::fs::write(resolved.join("unlisted.json"), file.to_string()).unwrap();
        let paths = [resolved];
        assert!(load_resolved_theme("unlisted", &paths, dir.path(), false).is_err());
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn extension_system_palette_follows_terminal_reports() {
        use crate::ui::theme::{
            Theme, begin_terminal_palette_query, finish_terminal_colors_pending,
            mark_terminal_colors_pending, reset_terminal_background, set_terminal_color,
            set_terminal_palette,
        };
        use pi_rs::UiThemeColor;

        const CHILD: &str = "PI_RS_EXTENSION_SYSTEM_PALETTE_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "interactive::tests::extension_system_palette_follows_terminal_reports",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }

        reset_terminal_background();
        mark_terminal_colors_pending();
        let pending = Theme::system().extension_palette();
        assert!(pending.path.is_none());
        assert_eq!(pending.colors["accent"], UiThemeColor::Reset);
        assert!(pending.dim.contains("muted"));

        set_terminal_color(false, 0, 0, 0);
        set_terminal_color(true, 255, 255, 255);
        begin_terminal_palette_query();
        for index in 0..16 {
            set_terminal_palette(index, index, 40, 90);
        }
        assert!(finish_terminal_colors_pending());
        let reported = Theme::system().extension_palette();
        assert!(matches!(
            reported.colors["accent"],
            UiThemeColor::Rgb { .. }
        ));
        assert!(!reported.dim.contains("muted"));
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn initial_theme_query_settles_on_timeout_or_marker() {
        const CHILD: &str = "PI_RS_INITIAL_THEME_QUERY_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "interactive::tests::initial_theme_query_settles_on_timeout_or_marker",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        use crate::ui::theme::{
            mark_terminal_colors_pending, reset_terminal_background, set_terminal_color,
        };
        use crossterm::style::Color;
        reset_terminal_background();
        mark_terminal_colors_pending();
        set_terminal_color(false, 0, 0, 0);
        let mut theme = super::Theme::system();
        let mut terminal = super::ColorQueries {
            initial_started: Some(std::time::Instant::now()),
            color_queries: std::collections::VecDeque::from([super::ColorQuery {
                started: std::time::Instant::now(),
                replied: 0,
                quarantined: false,
                batch: crate::ui::terminal_color_batch::ColorBatch::new(std::time::Instant::now()),
            }]),
            ..Default::default()
        };
        assert!(!super::expire_initial_terminal_colors(
            &terminal, &mut theme
        ));
        assert_eq!(theme.color("accent"), Color::Reset);
        *terminal.initial_started.as_mut().unwrap() -= std::time::Duration::from_millis(101);
        assert!(super::expire_initial_terminal_colors(&terminal, &mut theme));
        assert!(matches!(theme.color("accent"), Color::Rgb { .. }));
        mark_terminal_colors_pending();
        theme = super::Theme::system();
        assert!(super::finish_initial_terminal_colors(&mut theme));
        assert!(matches!(theme.color("accent"), Color::Rgb { .. }));
        assert!(!super::finish_initial_terminal_colors(&mut theme));

        // An early error drops the owner even before Terminal::enter succeeds.
        let failed_start = || -> pi_rs::Result<()> {
            let _pending = crate::ui::theme::PendingTerminalColors::new();
            Err(pi_rs::Error::Config("startup failed".into()))
        };
        assert!(failed_start().is_err());
        assert!(matches!(
            super::Theme::system().color("accent"),
            Color::Rgb { .. }
        ));

        // Suspending or launching an external editor drops the terminal, not the
        // pending owner. The replacement query can still settle normally.
        let _pending = crate::ui::theme::PendingTerminalColors::new();
        let guard = super::Terminal {
            alternate: false,
            images: Default::default(),
            progress: None,
            colors: super::ColorQueries::default(),
            appearance_notifications: false,
            #[cfg(unix)]
            keyboard: super::KeyboardProtocol::Disabled,
            #[cfg(unix)]
            _suspend_signal: None,
        };
        drop(guard);
        theme = super::Theme::system();
        assert_eq!(theme.color("accent"), Color::Reset);
        let resumed = super::ColorQueries {
            initial_started: Some(
                std::time::Instant::now() - std::time::Duration::from_millis(101),
            ),
            ..Default::default()
        };
        assert!(super::expire_initial_terminal_colors(&resumed, &mut theme));
        assert!(matches!(theme.color("accent"), Color::Rgb { .. }));

        // The final target, including an invalid response, settles without DA1.
        mark_terminal_colors_pending();
        theme = super::Theme::system();
        let mut colors = super::ColorQueries::default();
        colors.query_terminal_colors(&mut std::io::sink()).unwrap();
        for target in 0..18 {
            assert!(
                colors
                    .accepts_color_reply(target, &mut std::io::sink())
                    .unwrap()
            );
            if target < 17 {
                assert!(!super::settle_complete_colors(&colors, &mut theme));
            }
        }
        assert!(super::settle_complete_colors(&colors, &mut theme));
        assert!(matches!(theme.color("accent"), Color::Rgb { .. }));
        assert!(!super::settle_complete_colors(&colors, &mut theme));
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn appearance_event_retains_colors_during_partial_requery() {
        const CHILD: &str = "PI_RS_SYSTEM_APPEARANCE_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "interactive::tests::appearance_event_retains_colors_during_partial_requery",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        use crate::ui::theme::{
            begin_terminal_palette_query, reset_terminal_background, set_terminal_color,
            set_terminal_palette,
        };
        use crossterm::style::Color;
        reset_terminal_background();
        set_terminal_color(false, 0, 0, 0);
        begin_terminal_palette_query();
        for index in 0..16 {
            set_terminal_palette(index, index, 10, 20);
        }
        let mut theme = super::Theme::system();
        let original_accent = theme.color("accent");
        assert!(matches!(original_accent, Color::Rgb { .. }));
        let (_, redraw) = super::apply_terminal_appearance(&mut theme, false);
        assert!(!redraw);
        assert_eq!(theme.color("accent"), original_accent);
        begin_terminal_palette_query();
        for index in 0..8 {
            set_terminal_palette(index, index, 30, 40);
        }
        assert_eq!(theme.color("accent"), original_accent);
        set_terminal_color(false, 255, 255, 255);
        let refreshed = super::Theme::system();
        assert!(matches!(refreshed.color("accent"), Color::Rgb { .. }));
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn initial_appearance_report_does_not_discard_initial_colors() {
        let mut colors = super::ColorQueries::default();
        let mut output = Vec::new();
        colors.appearance_probe = Some(super::AppearanceProbe::WaitingForColors);
        colors.query_terminal_colors(&mut output).unwrap();
        let initial_len = output.len();
        // A late initial appearance response may follow an OSC reply.
        assert!(colors.accepts_color_reply(16, &mut output).unwrap());
        colors.color_queries.front_mut().unwrap().started -= std::time::Duration::from_secs(2);
        colors.initial_started = Some(colors.color_queries.front().unwrap().started);
        assert!(!colors.appearance_report(true, &mut output).unwrap());
        assert!(!colors.color_requery);
        assert!(colors.accepts_color_reply(17, &mut output).unwrap());
        assert!(colors.accepts_color_reply(0, &mut output).unwrap());
        assert_eq!(output.len(), initial_len);
        // A subsequent appearance report must still schedule a refresh.
        assert!(colors.appearance_report(false, &mut output).unwrap());
        assert!(colors.color_requery);
        assert!(!colors.accepts_color_reply(1, &mut output).unwrap());
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn appearance_subscription_probe_does_not_repeat_the_color_query() {
        let mut colors = super::ColorQueries::default();
        let mut output = Vec::new();
        colors.query_terminal_colors(&mut output).unwrap();

        // The old color query is still in flight when notifications turn on.
        // Its marker cannot expire the probe for the next query.
        colors.appearance_probe = Some(super::AppearanceProbe::WaitingForColors);
        colors
            .refresh_after_appearance_subscription(&mut output)
            .unwrap();
        assert!(colors.color_requery);
        colors.receive_color_marker(&mut output).unwrap();
        assert!(!colors.color_requery);
        let subscription_len = output.len();
        assert!(!colors.appearance_report(false, &mut output).unwrap());
        assert_eq!(output.len(), subscription_len);
        assert!(!colors.color_requery);
        colors.receive_color_marker(&mut output).unwrap();

        // A terminal can ignore the explicit probe and still notify later.
        colors.appearance_probe = Some(super::AppearanceProbe::WaitingForColors);
        colors
            .refresh_after_appearance_subscription(&mut output)
            .unwrap();
        colors.receive_color_marker(&mut output).unwrap();
        let before_change = output.len();
        assert!(colors.appearance_report(true, &mut output).unwrap());
        assert!(output.len() > before_change);
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn handoff_appearance_change_invalidates_only_on_new_report() {
        const CHILD: &str = "PI_RS_HANDOFF_APPEARANCE_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "interactive::tests::handoff_appearance_change_invalidates_only_on_new_report",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        use crate::ui::theme::{reset_terminal_background, set_terminal_color};
        use crossterm::style::Color;
        reset_terminal_background();
        set_terminal_color(false, 0, 0, 0);
        let mut theme = super::Theme::system();
        let original = theme.color("accent");
        assert!(matches!(original, Color::Rgb { .. }));
        // The terminal's dark background can differ from its light OS appearance.
        let mut colors = super::ColorQueries {
            last_appearance_report: Some(false),
            ..Default::default()
        };
        colors.disable_after_handoff();
        let (_, redraw) =
            super::handle_terminal_appearance(&mut colors, &mut theme, false, &mut std::io::sink())
                .unwrap();
        assert!(!redraw);
        assert_eq!(theme.color("accent"), original);
        // A changed report invalidates the stale background even when the new
        // report happens to match the old background's inferred appearance.
        let (changed, redraw) =
            super::handle_terminal_appearance(&mut colors, &mut theme, true, &mut std::io::sink())
                .unwrap();
        assert!(changed && redraw);
        assert!(matches!(theme.color("accent"), Color::AnsiValue(_)));

        // Starting with a fixed theme leaves no initial appearance report.
        // Re-enabling automatic mode must still replace stale OSC colors.
        set_terminal_color(false, 0, 0, 0);
        theme = super::Theme::system();
        let mut colors = super::ColorQueries::default();
        colors.disable_after_handoff();
        let mut output = Vec::new();
        colors
            .refresh_after_appearance_subscription(&mut output)
            .unwrap();
        let (changed, redraw) =
            super::handle_terminal_appearance(&mut colors, &mut theme, false, &mut output).unwrap();
        assert!(changed && redraw);
        assert!(matches!(theme.color("accent"), Color::AnsiValue(_)));
        assert_eq!(
            super::Theme::load("light/dark", &[], std::path::Path::new("."), false, false)
                .unwrap()
                .name,
            "light"
        );
        assert!(output.is_empty());
        assert!(
            !super::handle_terminal_appearance(&mut colors, &mut theme, false, &mut output)
                .unwrap()
                .1
        );
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn color_snapshot_applies_foreground_and_background_together() {
        const CHILD: &str = "PI_RS_COLOR_BATCH_ATOMIC_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "interactive::tests::color_snapshot_applies_foreground_and_background_together",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        crate::ui::theme::reset_terminal_background();
        crate::ui::theme::set_terminal_color(true, 255, 255, 255);
        crate::ui::theme::set_terminal_color(false, 0, 0, 0);
        let mut theme = super::Theme::system();
        let original = theme.color("accent");
        let mut colors = super::ColorQueries::default();
        let mut output = Vec::new();
        colors.query_terminal_colors(&mut output).unwrap();
        assert!(
            colors
                .record_color(17, [255, 255, 255], &mut output)
                .unwrap()
                .is_none()
        );
        assert_eq!(super::Theme::system().color("accent"), original);
        assert!(
            colors
                .record_color(16, [0, 0, 0], &mut output)
                .unwrap()
                .is_none()
        );
        assert_eq!(super::Theme::system().color("accent"), original);
        let snapshot = colors.receive_color_marker(&mut output).unwrap().unwrap();
        super::apply_terminal_color_snapshot(snapshot, &mut theme);
        assert_ne!(theme.color("accent"), original);
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn invalid_color_response_completes_and_delivers_valid_colors() {
        for invalid_first in [true, false] {
            for after_timeout in [true, false] {
                let mut colors = super::ColorQueries::default();
                let mut output = Vec::new();
                colors.query_terminal_colors(&mut output).unwrap();
                if invalid_first {
                    assert!(
                        colors
                            .record_invalid_color(2, &mut output)
                            .unwrap()
                            .is_none()
                    );
                }
                let mut completed = None;
                for target in 0..18 {
                    if target == 2 {
                        continue;
                    }
                    if after_timeout && target == 8 {
                        let deadline =
                            colors.initial_started.unwrap() + std::time::Duration::from_millis(101);
                        assert!(colors.timeout_color_batch(deadline).is_some());
                    }
                    let snapshot = colors
                        .record_color(target, [target, 1, 2], &mut output)
                        .unwrap();
                    if snapshot.is_some() {
                        completed = snapshot;
                    }
                }
                if !invalid_first {
                    completed = colors.record_invalid_color(2, &mut output).unwrap();
                }
                let snapshot = completed.expect("all responses should complete the query");
                assert_eq!(snapshot.foreground, Some([16, 1, 2]));
                assert_eq!(snapshot.background, Some([17, 1, 2]));
                assert!(snapshot.palette.is_none());
                assert!(
                    colors
                        .record_color(2, [2, 3, 4], &mut output)
                        .unwrap()
                        .is_none()
                );
                assert!(colors.receive_color_marker(&mut output).unwrap().is_none());
            }
        }
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn invalid_partial_batch_preserves_previous_colors_and_finishes_pending() {
        const CHILD: &str = "PI_RS_INVALID_PARTIAL_BATCH_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "interactive::tests::invalid_partial_batch_preserves_previous_colors_and_finishes_pending"])
                .env(CHILD, "1").status().unwrap();
            assert!(status.success());
            return;
        }
        use crate::ui::theme::{
            begin_terminal_palette_query, mark_terminal_colors_pending, reset_terminal_background,
            set_terminal_color, set_terminal_palette,
        };
        reset_terminal_background();
        set_terminal_color(true, 255, 255, 255);
        set_terminal_color(false, 0, 0, 0);
        begin_terminal_palette_query();
        for index in 0..16 {
            set_terminal_palette(index, index * 10, 20, 30);
        }
        let original = super::Theme::system().color("accent");
        mark_terminal_colors_pending();
        let mut theme = super::Theme::system();
        let mut colors = super::ColorQueries::default();
        let mut output = Vec::new();
        colors.query_terminal_colors(&mut output).unwrap();
        assert!(
            colors
                .record_invalid_color(16, &mut output)
                .unwrap()
                .is_none()
        );
        // A duplicate valid reply cannot replace the invalid response.
        assert!(
            colors
                .record_color(16, [0, 0, 0], &mut output)
                .unwrap()
                .is_none()
        );
        assert!(
            colors
                .record_color(17, [0, 0, 0], &mut output)
                .unwrap()
                .is_none()
        );
        let snapshot = colors.receive_color_marker(&mut output).unwrap().unwrap();
        assert!(snapshot.foreground.is_none() && snapshot.palette.is_none());
        super::apply_terminal_color_snapshot(snapshot, &mut theme);
        assert!(super::finish_initial_terminal_colors(&mut theme));
        assert_eq!(theme.color("accent"), original);
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn superseded_partial_snapshot_is_not_delivered() {
        let mut colors = super::ColorQueries::default();
        let mut output = Vec::new();
        colors.query_terminal_colors(&mut output).unwrap();
        assert!(
            colors
                .record_color(17, [255, 255, 255], &mut output)
                .unwrap()
                .is_none()
        );
        colors.query_terminal_colors(&mut output).unwrap();
        assert!(
            colors
                .record_color(16, [0, 0, 0], &mut output)
                .unwrap()
                .is_none()
        );
        assert!(colors.receive_color_marker(&mut output).unwrap().is_none());
        assert!(
            colors
                .record_color(17, [0, 0, 0], &mut output)
                .unwrap()
                .is_none()
        );
        let fresh = colors.receive_color_marker(&mut output).unwrap().unwrap();
        assert_eq!(fresh.background, Some([0, 0, 0]));
        assert_eq!(fresh.foreground, None);
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn color_requery_waits_for_marker_even_after_all_replies() {
        let mut colors = super::ColorQueries::default();
        let mut output = Vec::new();
        colors.query_terminal_colors(&mut output).unwrap();
        for target in 0..18 {
            assert!(colors.accepts_color_reply(target, &mut output).unwrap());
        }
        let first_len = output.len();
        colors.query_terminal_colors(&mut output).unwrap();
        assert_eq!(output.len(), first_len);
        assert!(!colors.accepts_color_reply(0, &mut output).unwrap());
        let _ = colors.receive_color_marker(&mut output).unwrap();
        assert!(output.len() > first_len);
        assert!(colors.accepts_color_reply(0, &mut output).unwrap());
        let _ = colors.receive_color_marker(&mut output).unwrap();
        assert!(colors.color_queries.is_empty());
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn terminal_handoff_rejects_unattributable_markers_and_replies() {
        let mut colors = super::ColorQueries::default();
        let mut output = Vec::new();
        colors.query_terminal_colors(&mut output).unwrap();
        colors.disable_after_handoff();
        let before = output.len();
        // The marker may be ours or the external owner's; neither may reopen
        // queries. Old or external colors must not be applied on return.
        let _ = colors.receive_color_marker(&mut output).unwrap();
        colors.query_terminal_colors(&mut output).unwrap();
        assert_eq!(output.len(), before);
        assert!(!colors.accepts_color_reply(17, &mut output).unwrap());
        assert!(colors.disabled);
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn missing_marker_preserves_queued_retry_until_boundary_returns() {
        let mut colors = super::ColorQueries::default();
        let mut output = Vec::new();
        colors.query_terminal_colors(&mut output).unwrap();
        assert!(colors.accepts_color_reply(17, &mut output).unwrap());
        colors.query_terminal_colors(&mut output).unwrap();
        colors.color_queries.front_mut().unwrap().started -= std::time::Duration::from_secs(3);
        colors.poll_color_timeout().unwrap();
        let first_len = output.len();
        assert!(colors.color_queries[0].quarantined);
        assert!(colors.color_requery);
        colors.query_terminal_colors(&mut output).unwrap();
        assert_eq!(output.len(), first_len);
        assert!(!colors.accepts_color_reply(0, &mut output).unwrap());
        // The late boundary releases the queued refresh exactly once.
        let _ = colors.receive_color_marker(&mut output).unwrap();
        assert!(output.len() > first_len);
        assert!(!colors.color_requery);
        assert!(colors.accepts_color_reply(17, &mut output).unwrap());
    }

    #[test]
    fn tree_navigation_preserves_an_existing_editor_draft() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut session = pi_rs::Session::open(&path).unwrap();
        session
            .append_user_with_images("previous user message".into(), vec![], None)
            .unwrap();
        let selected = session.head();
        drop(session);
        let mut args = super::Cli::parse_from(["pi", "--offline", "--no-trust"]);
        args.workspace = directory.path().into();
        args.session = path;
        let mut view = super::View::default();

        view.editor.replace("unsent draft".into());
        super::restore_tree_position(&mut args, &mut view, selected).unwrap();
        assert_eq!(view.editor.text, "unsent draft");

        let image = pi_rs::ImageContent {
            mime_type: "image/png".into(),
            data: "aW1hZ2U=".into(),
        };
        view.editor.replace(String::new());
        view.draft_images.push(image.clone());
        super::restore_tree_position(&mut args, &mut view, selected).unwrap();
        assert!(view.editor.text.is_empty());
        assert_eq!(view.draft_images, [image]);

        view.draft_images.clear();
        super::restore_tree_position(&mut args, &mut view, selected).unwrap();
        assert_eq!(view.editor.text, "previous user message");
    }

    #[test]
    fn new_session_creates_its_storage_directory() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let mut args = super::Cli::parse_from(["pi"]);
        args.workspace = directory.path().to_owned();
        let sessions = directory.path().join("sessions");
        args.session_dir = Some(sessions.clone());
        let mut view = super::View::default();

        super::slash("/new", &mut args, &mut view, None).unwrap();

        assert_eq!(args.session.parent(), Some(sessions.as_path()));
        assert!(args.session.is_file());
        assert!(matches!(
            args.session_transition,
            Some(pi_rs::SessionStartReason::New)
        ));
    }

    #[test]
    fn new_and_empty_saved_sessions_use_initial_model_and_default_thinking() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let mut args = super::Cli::parse_from(["pi", "--offline"]);
        args.workspace = directory.path().to_owned();
        args.session_dir = Some(directory.path().to_owned());
        args.session = directory.path().join("current.jsonl");
        args.endpoint = "https://example.invalid/v1/chat/completions".into();
        args.endpoint_explicit = true;
        args.initial_connection = Some((super::super::Provider::Ollama, args.endpoint.clone()));
        std::fs::create_dir_all(directory.path().join(".pi")).unwrap();
        std::fs::write(
            directory.path().join(".pi/settings.json"),
            r#"{"defaultThinkingLevel":"low"}"#,
        )
        .unwrap();
        args.settings = super::super::config::Settings::load(directory.path(), true).unwrap();
        args.model = "alpha".into();
        args.thinking = Some("low".into());
        args.no_trust = true;
        args.remember_initial_selection();
        let empty_path = directory.path().join("saved-empty.jsonl");
        drop(pi_rs::Session::open(&empty_path).unwrap());
        let mut view = super::View {
            available_models: vec!["ollama/alpha".into(), "ollama/beta".into()],
            ..Default::default()
        };
        super::slash("/model beta:high", &mut args, &mut view, None).unwrap();
        assert_eq!(args.model, "beta");
        assert_eq!(args.thinking.as_deref(), Some("high"));
        super::slash("/new", &mut args, &mut view, None).unwrap();
        assert_eq!(args.model, "alpha");
        assert_eq!(args.thinking.as_deref(), Some("low"));
        let session = pi_rs::Session::open(&args.session).unwrap();
        assert_eq!(
            session.model_selection(),
            Some(("alpha".into(), Some("low".into())))
        );
        assert_eq!(session.model_provider(), None);
        drop(session);
        super::switch_session(&mut args, &mut view, empty_path).unwrap();
        assert_eq!(args.model, "alpha");
    }

    #[test]
    fn new_session_restores_original_cli_model_and_thinking_overrides() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let mut args = super::Cli::parse_from(["pi", "--offline"]);
        args.workspace = directory.path().into();
        args.session_dir = Some(directory.path().into());
        args.session = directory.path().join("current.jsonl");
        args.endpoint = "https://example.invalid/v1/chat/completions".into();
        args.endpoint_explicit = true;
        args.initial_connection = Some((super::super::Provider::Ollama, args.endpoint.clone()));
        args.model = "alpha".into();
        args.thinking = Some("low".into());
        args.model_explicit = true;
        args.thinking_explicit = true;
        args.remember_initial_selection();
        let mut view = super::View {
            available_models: vec!["ollama/alpha".into(), "ollama/beta".into()],
            ..Default::default()
        };
        super::slash("/model beta:high", &mut args, &mut view, None).unwrap();
        assert_eq!(
            (args.model.as_str(), args.thinking.as_deref()),
            ("beta", Some("high"))
        );
        super::slash("/new", &mut args, &mut view, None).unwrap();
        assert_eq!(
            (args.model.as_str(), args.thinking.as_deref()),
            ("alpha", Some("low"))
        );
        let session = pi_rs::Session::open(&args.session).unwrap();
        assert_eq!(
            session.model_selection(),
            Some(("alpha".into(), Some("low".into())))
        );
    }

    #[test]
    fn new_session_restores_individual_cli_overrides() {
        use clap::Parser;
        for (model_explicit, thinking_explicit, expected_thinking) in
            [(true, false, "medium"), (false, true, "low")]
        {
            let directory = tempfile::tempdir().unwrap();
            let mut args = super::Cli::parse_from(["pi", "--offline"]);
            args.workspace = directory.path().into();
            args.session_dir = Some(directory.path().into());
            args.session = directory.path().join("current.jsonl");
            args.endpoint = "https://example.invalid/v1/chat/completions".into();
            args.endpoint_explicit = true;
            args.initial_connection = Some((super::super::Provider::Ollama, args.endpoint.clone()));
            args.model = "alpha".into();
            args.thinking = Some("low".into());
            args.model_explicit = model_explicit;
            args.thinking_explicit = thinking_explicit;
            args.remember_initial_selection();
            let mut view = super::View {
                available_models: vec!["ollama/alpha".into(), "ollama/beta".into()],
                ..Default::default()
            };
            super::slash("/model beta:high", &mut args, &mut view, None).unwrap();
            super::slash("/new", &mut args, &mut view, None).unwrap();
            assert_eq!(
                (args.model.as_str(), args.thinking.as_deref()),
                ("alpha", Some(expected_thinking))
            );
        }
    }

    #[test]
    fn continue_skips_newer_sessions_from_other_workspaces_and_invalid_files() {
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().join("workspace");
        let other = directory.path().join("other");
        std::fs::create_dir(&workspace).unwrap();
        std::fs::create_dir(&other).unwrap();
        let valid = directory.path().join("valid.jsonl");
        let mut session = pi_rs::Session::open(&valid).unwrap();
        session.set_working_directory(&workspace).unwrap();
        drop(session);
        let foreign = directory.path().join("foreign.jsonl");
        let mut session = pi_rs::Session::open(&foreign).unwrap();
        session.set_working_directory(&other).unwrap();
        drop(session);
        let invalid = directory.path().join("invalid.jsonl");
        std::fs::write(&invalid, "invalid").unwrap();
        let falsy_native = directory.path().join("falsy-native.jsonl");
        let mut invalid_native = std::fs::read(&valid).unwrap();
        invalid_native.extend_from_slice(b"false\n");
        std::fs::write(&falsy_native, invalid_native).unwrap();
        let late = std::time::UNIX_EPOCH + std::time::Duration::from_secs(2_000_000_000);
        let pi_source = directory.path().join("external.jsonl");
        let header = json!({"type":"session","version":3,"id":"external","cwd":workspace});
        std::fs::write(&pi_source, format!("null\n{header}\nfalse\n{{")).unwrap();
        assert!(crate::session_import::read(&pi_source).is_ok());
        let managed = directory.path().join("managed.jsonl");
        let mut session = pi_rs::Session::open(&managed).unwrap();
        session.bind_host("test-scope").unwrap();
        session.set_working_directory(&workspace).unwrap();
        drop(session);
        for path in [&foreign, &invalid, &falsy_native, &pi_source, &managed] {
            std::fs::File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_times(std::fs::FileTimes::new().set_modified(late))
                .unwrap();
        }
        assert_eq!(super::latest_session(&valid, &workspace).unwrap(), valid);
    }

    use super::*;
    #[test]
    fn clipboard_results_update_the_draft_and_keep_image_only_input_valid() {
        let mut view = View::default();
        let (sender, receiver) = std::sync::mpsc::channel();
        view.clipboard = Some(receiver);
        assert!(!view.poll_clipboard());
        assert!(view.draft_status().contains("Reading clipboard"));
        sender
            .send(Ok(super::super::clipboard::Content::Image(
                pi_rs::ImageContent {
                    data: "aGVsbG8=".into(),
                    mime_type: "image/png".into(),
                },
            )))
            .unwrap();
        assert!(view.poll_clipboard());
        assert!(view.clipboard.is_none());
        assert_eq!(view.draft_images.len(), 1);
        assert!(view.draft_status().contains("1 image(s)"));
        assert!(view.draft_message("").validate().is_ok());
        let (sender, receiver) = std::sync::mpsc::channel();
        view.clipboard = Some(receiver);
        sender
            .send(Ok(super::super::clipboard::Content::Text(
                "こんにちは".into(),
            )))
            .unwrap();
        assert!(view.poll_clipboard());
        assert_eq!(view.editor.text, "こんにちは");
        let (sender, receiver) = std::sync::mpsc::channel();
        view.clipboard = Some(receiver);
        sender
            .send(Ok(super::super::clipboard::Content::Image(
                pi_rs::ImageContent {
                    data: "invalid".into(),
                    mime_type: "image/png".into(),
                },
            )))
            .unwrap();
        assert!(view.poll_clipboard());
        assert_eq!(view.draft_images.len(), 1);
    }

    #[test]
    fn pasted_file_paths_preserve_surrounding_draft_text() {
        let mut view = View::default();
        view.editor.replace("leftRIGHT".into());
        view.editor.cursor = 4;
        let (sender, receiver) = std::sync::mpsc::channel();
        view.clipboard = Some(receiver);
        sender
            .send(Ok(super::super::clipboard::Content::Files(vec![
                "/tmp/one file".into(),
                "/tmp/two".into(),
            ])))
            .unwrap();
        view.poll_clipboard();
        assert_eq!(view.editor.text, "left /tmp/one file\n/tmp/two RIGHT");
        view.editor.replace("!cat ".into());
        let (sender, receiver) = std::sync::mpsc::channel();
        view.clipboard = Some(receiver);
        sender
            .send(Ok(super::super::clipboard::Content::Files(vec![
                "/tmp/one file".into(),
            ])))
            .unwrap();
        view.poll_clipboard();
        assert_eq!(view.editor.text, "!cat '/tmp/one file'");
    }

    #[test]
    fn progress_distinguishes_loading_thinking_and_generation() {
        let mut view = View::default();
        for (stage, label) in [
            ("loading_model", "モデル読込待ち"),
            ("thinking", "思考中"),
            ("generating", "回答生成中"),
        ] {
            view.receive(&json!({"type":"model_progress","stage":stage}));
            assert_eq!(view.phase, Some(label));
        }
        assert!(view.streaming.is_empty());
        assert_eq!(view.tokens, 0);
    }
    #[test]
    fn editor_keeps_graphemes_intact() {
        let mut editor = Editor::default();
        editor.insert("A👩‍💻日本");
        editor.left();
        editor.backspace();
        assert_eq!(editor.text, "A👩‍💻本");
        editor.left();
        editor.delete();
        assert_eq!(editor.text, "A本");
    }
    #[test]
    fn wrapping_counts_terminal_columns_and_removes_controls() {
        assert_eq!(wrap("日本abc", 4), vec!["日本", "abc"]);
        assert!(!clean("hello\x1b[31m\x07").contains('\x1b'));
    }
    #[test]
    fn prompt_history_moves_repeated_prompts_to_the_most_recent_position() {
        use clap::Parser;

        let dir = tempfile::tempdir().unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.session = dir.path().join("session.jsonl");
        let mut session = Session::open(&args.session).unwrap();
        for prompt in ["p1", "p2", "p3", "p4", "p5"] {
            session
                .append_user_with_images(prompt.to_owned(), Vec::new(), None)
                .unwrap();
        }
        let third = session
            .records()
            .iter()
            .find(|record| matches!(&record.event, pi_rs::Event::User { content, .. } if content == "p3"))
            .unwrap()
            .id;
        drop(session);

        let mut view = View::default();
        view.restore(&args).unwrap();
        assert_eq!(view.history, ["p1", "p2", "p3", "p4", "p5"]);
        view.remember_prompt(" \u{feff}p1 ");
        view.remember_prompt("  ");
        assert_eq!(view.history, ["p2", "p3", "p4", "p5", "p1"]);

        let mut session = Session::open(&args.session).unwrap();
        session.checkout(third).unwrap();
        drop(session);
        view.restore(&args).unwrap();
        assert_eq!(view.history, ["p4", "p5", "p1", "p2", "p3"]);
        view.restore(&args).unwrap();
        assert_eq!(view.history, ["p4", "p5", "p1", "p2", "p3"]);
        for id in 0..100 {
            view.remember_prompt(&format!("entry {id}"));
        }
        view.remember_prompt("entry 0");
        assert_eq!(view.history.len(), 100);
        assert_eq!(view.history.first().unwrap(), "entry 1");
        assert_eq!(view.history.last().unwrap(), "entry 0");
    }

    #[test]
    fn regular_history_eviction_preserves_the_uncommitted_entry_boundary() {
        let mut view = View::default();
        for _ in 0..4000 {
            view.append("old");
        }
        view.regular.committed = 4000;
        view.append("new");
        assert_eq!(view.lines.len(), 4000);
        assert_eq!(view.regular.committed, 3999);
    }
}
