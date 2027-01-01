//! The terminal view over the Durable companion's line-delimited RPC.
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    ffi::OsString,
    hash::{DefaultHasher, Hash, Hasher},
    io::{BufRead, BufReader, Read},
    ops::Range,
    process::{Child, ChildStdin, Command, Stdio},
    sync::{
        Arc,
        mpsc::{self, Receiver, TryRecvError},
    },
};

use clap::Parser;
use uuid::Uuid;

use super::*;
use crate::ui::{
    dialog::TranscriptLine,
    editor::TrackedRange,
    input::{InputEvent, Reader},
};
use crate::ui::picker::TreeEntryKind;

mod pending_inputs;
pub(super) use pending_inputs::InputQueue;

// The companion counts the whole UTF-8 RPC line, including its newline.
const MAX_RPC_REQUEST_BYTES: usize = 4 * 1024 * 1024;
const MAX_DEFERRED_DRAFT_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RetryWindow {
    pub(super) deadline_ms: u64,
    pub(super) attempts: Option<(u32, u32)>,
}

impl RetryWindow {
    fn read(window: &Value) -> Option<Self> {
        let count = |name: &str| u32::try_from(window[name].as_u64()?).ok();
        Some(Self {
            deadline_ms: window["at"].as_u64()?,
            attempts: count("attempt")
                .zip(count("maxAttempts"))
                .filter(|&(attempt, max)| (1..=max).contains(&attempt)),
        })
    }
}

struct Companion {
    child: Child,
    input: Option<ChildStdin>,
    events: Receiver<Result<Value>>,
}

impl Companion {
    fn spawn(executable: &Path, arguments: &[OsString]) -> Result<Self> {
        let mut child = Command::new(executable)
            .args(arguments)
            .arg("--rpc")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let input = child.stdin.take().expect("piped Durable stdin");
        let stdout = child.stdout.take().expect("piped Durable stdout");
        let stderr = child.stderr.take().expect("piped Durable stderr");
        let (sender, events) = mpsc::sync_channel(32);
        let errors = sender.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let event = line
                    .map_err(Error::from)
                    .and_then(|line| serde_json::from_str(&line).map_err(Error::from));
                let stop = event.is_err();
                if sender.send(event).is_err() || stop {
                    break;
                }
            }
        });
        std::thread::spawn(move || {
            let mut stream = BufReader::new(stderr);
            let mut captured = Vec::new();
            if stream
                .by_ref()
                .take(8192)
                .read_to_end(&mut captured)
                .is_ok()
            {
                let _ = std::io::copy(&mut stream, &mut std::io::sink());
            }
            if !captured.is_empty() {
                let message = String::from_utf8_lossy(&captured);
                let _ = errors.send(Err(Error::Config(message.trim().to_owned())));
            }
        });
        Ok(Self {
            child,
            input: Some(input),
            events,
        })
    }

    fn send(&mut self, request: Value) -> Result<()> {
        self.send_json(&serde_json::to_vec(&request)?)
    }

    fn send_json(&mut self, request: &[u8]) -> Result<()> {
        let input = self
            .input
            .as_mut()
            .ok_or_else(|| Error::Config("Durable companion input is closed".into()))?;
        input.write_all(request)?;
        writeln!(input)?;
        input.flush()?;
        Ok(())
    }
}

impl Drop for Companion {
    fn drop(&mut self) {
        drop(self.input.take());
        let deadline = Instant::now() + Duration::from_millis(500);
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10))
                }
                _ => break,
            }
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct DeferredStatusQuery {
    request: Option<Uuid>,
    next: Instant,
    delay: Duration,
}

enum RecoveryStep {
    List {
        cursor: Option<Value>,
        pages: usize,
    },
    Status {
        operation: Uuid,
        verify: bool,
    },
    Input {
        operation: Uuid,
        ids: Vec<Uuid>,
        index: usize,
    },
}

struct Recovery {
    step: RecoveryStep,
    check_capability: bool,
    request: Option<Uuid>,
    deadline: Option<Instant>,
    selected: Option<Uuid>,
    discover: bool,
    fetched: Vec<Uuid>,
    inventory: Vec<Uuid>,
    texts: Vec<String>,
    images: Vec<pi_rs::ImageContent>,
    bytes: usize,
}

#[derive(Default)]
struct DraftOrigin {
    text: Vec<Range<usize>>,
    images: Vec<bool>,
}

impl DraftOrigin {
    fn withdrawn(message: &pi_rs::QueuedMessage) -> Self {
        let len = message.input.content.len();
        Self {
            text: (len != 0).then_some(0..len).into_iter().collect(),
            images: vec![true; message.images.len()],
        }
    }

    fn has_withdrawn_content(&self) -> bool {
        !self.text.is_empty() || self.images.contains(&true)
    }
}

struct DeferredDraft {
    operation: Uuid,
    submission: Uuid,
    order: u64,
    size: usize,
    acknowledged: bool,
    follow_up: bool,
    message: pi_rs::QueuedMessage,
    origin: DraftOrigin,
}

struct DeferredDequeue {
    operation: Uuid,
    submissions: HashSet<Uuid>,
    retain_for_recovery: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct WithdrawalDraftId {
    operation: Uuid,
    withdrawal: Uuid,
}

#[derive(Clone, Copy)]
struct WithdrawalAcknowledgement {
    draft: WithdrawalDraftId,
    submission: Option<Uuid>,
}

struct WithdrawalRecoveryRequest {
    id: Uuid,
    deadline: Instant,
    single: bool,
}

const DRAFT_SEPARATOR: &str = "\n\n";

#[derive(Default)]
struct DeferredRestorations {
    // The separator after each restored text, or an empty range at the end.
    text_boundaries: BTreeMap<u64, TrackedRange>,
    images: BTreeMap<u64, usize>,
    image_fingerprint: u64,
}

impl DeferredRestorations {
    fn restore(
        &mut self,
        view: &mut View,
        image_origins: &mut Vec<bool>,
        mut drafts: Vec<DeferredDraft>,
    ) {
        drafts.sort_by_key(|draft| draft.order);
        if drafts
            .iter()
            .any(|draft| !draft.message.input.content.is_empty())
        {
            self.restore_text(&mut view.editor, &drafts);
        }
        if drafts.iter().any(|draft| !draft.message.images.is_empty()) {
            self.restore_images(view, image_origins, drafts);
        }
    }

    fn clear_text_boundaries(&mut self, editor: &mut Editor) {
        for boundary in std::mem::take(&mut self.text_boundaries).into_values() {
            editor.untrack_range(boundary);
        }
    }

    fn restore_text(&mut self, editor: &mut Editor, drafts: &[DeferredDraft]) {
        // If a separator was edited or the buffer was replaced, treat the
        // current text as one draft and insert ahead of it.
        if self
            .text_boundaries
            .values()
            .any(|&marker| match editor.tracked_range(marker) {
                Some(range) if range.is_empty() => range.end != editor.text.len(),
                Some(range) => &editor.text[range] != DRAFT_SEPARATOR,
                None => true,
            })
        {
            self.clear_text_boundaries(editor);
        }

        let was_empty = editor.text.is_empty();
        editor.edit_group(|editor| {
            for draft in drafts {
                let text = &draft.message.input.content;
                if text.is_empty() {
                    continue;
                }
                let previous = self
                    .text_boundaries
                    .range(..draft.order)
                    .next_back()
                    .map(|(&order, &marker)| (order, marker));
                let (at, needs_leading_separator) = previous.map_or((0, false), |(_, marker)| {
                    let range = editor
                        .tracked_range(marker)
                        .expect("validated draft boundary");
                    (range.end, range.is_empty())
                });
                let leading = if needs_leading_separator {
                    DRAFT_SEPARATOR
                } else {
                    ""
                };
                let trailing = if at < editor.text.len() {
                    DRAFT_SEPARATOR
                } else {
                    ""
                };
                let bound_tail =
                    at == 0 && covers_text(editor.session_bound_ranges(), editor.text.len());
                let inserted = format!("{leading}{text}{trailing}");
                editor.edit(at..at, &inserted);
                editor.mark_session_bound(at + leading.len(), &draft.origin.text);
                if covers_text(&draft.origin.text, text.len()) {
                    mark_separator_origin(editor, at, leading.len());
                    mark_separator_origin(editor, at + leading.len() + text.len(), trailing.len());
                } else if bound_tail {
                    mark_separator_origin(editor, text.len(), trailing.len());
                }
                if editor.cursor > at || (editor.cursor == at && !needs_leading_separator) {
                    editor.cursor += inserted.len();
                }
                if let Some((order, marker)) = previous.filter(|_| needs_leading_separator) {
                    editor.untrack_range(marker);
                    let separator = editor.track_range(at..at + leading.len());
                    self.text_boundaries.insert(order, separator);
                }
                let end = at + leading.len() + text.len();
                let separator = editor.track_range(end..end + trailing.len());
                self.text_boundaries.insert(draft.order, separator);
            }
            if was_empty {
                editor.cursor = editor.text.len();
            }
        });
    }

    fn restore_images(
        &mut self,
        view: &mut View,
        image_origins: &mut Vec<bool>,
        drafts: Vec<DeferredDraft>,
    ) {
        let image_count = self.images.values().sum::<usize>();
        let image_count = view
            .draft_images
            .get(..image_count)
            .filter(|images| image_fingerprint(images.iter()) == self.image_fingerprint)
            .map_or(0, <[_]>::len);
        let mut ordered = BTreeMap::new();
        image_origins.resize(view.draft_images.len(), false);
        {
            let mut old_images = view
                .draft_images
                .drain(..image_count)
                .zip(image_origins.drain(..image_count));
            for (order, count) in std::mem::take(&mut self.images) {
                ordered.insert(order, old_images.by_ref().take(count).collect::<Vec<_>>());
            }
        }
        for mut draft in drafts {
            if !draft.message.images.is_empty() {
                draft
                    .origin
                    .images
                    .resize(draft.message.images.len(), false);
                ordered.insert(
                    draft.order,
                    draft
                        .message
                        .images
                        .into_iter()
                        .zip(draft.origin.images)
                        .collect(),
                );
            }
        }

        let mut images = Vec::new();
        let mut origins = Vec::new();
        for (order, attachments) in ordered {
            self.images.insert(order, attachments.len());
            for (image, withdrawn) in attachments {
                images.push(image);
                origins.push(withdrawn);
            }
        }
        self.image_fingerprint = image_fingerprint(images.iter());
        prepend_draft_images(view, image_origins, images, origins);
    }
}

fn image_fingerprint<'a>(images: impl Iterator<Item = &'a pi_rs::ImageContent>) -> u64 {
    let mut hasher = DefaultHasher::new();
    for image in images {
        image.mime_type.hash(&mut hasher);
        image.data.hash(&mut hasher);
    }
    hasher.finish()
}

const FOREGROUND_REFRESH: Duration = Duration::from_millis(250);

struct ForegroundViewer {
    child: Uuid,
    dialog: Uuid,
    request: Option<(Uuid, bool)>,
    last_refresh: Option<Instant>,
    stopped: bool,
    images: Vec<ForegroundImage>,
}

struct ForegroundImage {
    digest: [u8; 32],
    attachment: Arc<InlineAttachment>,
}

#[derive(Default)]
struct Conversation {
    session_id: Option<String>,
    active: bool,
    abort_restores_queue: bool,
    abort_preserves_activated: bool,
    compaction_capability: Option<bool>,
    compaction_cancel_waiting: bool,
    deferred_compaction_capability: bool,
    deferred_compaction_opt_in: bool,
    detached_recovery_capability: bool,
    withdrawal_recovery_capability: bool,
    parked_recovery_capability: bool,
    parked_recovery_notice_pending: bool,
    parked_queue_requests: HashSet<Uuid>,
    withdrawal_recovery_notice_pending: bool,
    withdrawal_recovery_request: Option<WithdrawalRecoveryRequest>,
    restored_withdrawal: Option<WithdrawalAcknowledgement>,
    withdrawal_ack_pending: bool,
    // Per-attachment origin. Newly appended clipboard images are implicitly ordinary.
    draft_image_origins: Vec<bool>,
    recovery: Option<Recovery>,
    recovered_operations: HashSet<Uuid>,
    recovered_submissions: HashSet<Uuid>,
    deferred_compaction_operation: Option<Uuid>,
    deferred_drafts: Vec<DeferredDraft>,
    // Accepted here, so delivery should render the message without refreshing editor history.
    deferred_prompt_history: HashSet<Uuid>,
    deferred_dequeues: BTreeMap<Uuid, DeferredDequeue>,
    next_deferred_order: u64,
    deferred_restorations: DeferredRestorations,
    deferred_status_queries: BTreeMap<Uuid, DeferredStatusQuery>,
    compaction_request: Option<Uuid>,
    compaction_operation: Option<Uuid>,
    submissions: BTreeMap<Uuid, (pi_rs::QueuedMessage, DraftOrigin)>,
    tree: Option<TerminalTree>,
    tree_request: Option<Uuid>,
    tree_leaf_check: Option<(Uuid, Uuid, u64)>,
    keybindings_warning: Option<String>,
    awaiting_history: bool,
    pending_events: Vec<PendingHistoryEvent>,
    startup_compaction_identified: bool,
    startup_compaction_ends: HashSet<Uuid>,
    history_pending_inputs: HashSet<Uuid>,
    history_pending_answers: HashSet<Uuid>,
    history_assistant_messages: HashSet<Uuid>,
    history_tool_invocations: HashSet<Uuid>,
    foreground_children: Vec<Uuid>,
    foreground_choices: Option<Vec<Uuid>>,
    foreground_list_request: Option<Uuid>,
    foreground_viewer: Option<ForegroundViewer>,
    copy_request: Option<CopyRequest>,
    navigation_pending: bool,
    summary_pending: bool,
    tree_before_summary: Option<Picker>,
    tree_action: TreeAction,
}

enum PendingHistoryEvent {
    Rpc(Value),
    CompactionNotice(String),
}

#[derive(Clone, Copy, Default)]
enum TreeAction {
    #[default]
    Checkout,
    Fork,
}

struct CopyRequest {
    id: Uuid,
    flash_confirmation: bool,
}

impl CopyRequest {
    fn apply(
        self,
        view: &mut View,
        mode: Option<TuiMode>,
        event: &Value,
        copy: impl FnOnce(&str) -> Result<()>,
    ) {
        if event["success"] != true {
            view.append(
                event["error"]
                    .as_str()
                    .unwrap_or("Could not retrieve the last assistant message"),
            );
            return;
        }
        let Some(text) = event["data"]["text"]
            .as_str()
            .filter(|text| !text.is_empty())
        else {
            view.append("No agent messages to copy yet.");
            return;
        };
        match copy(text) {
            Ok(()) if self.flash_confirmation && mode != Some(TuiMode::Regular) => {
                view.flash = Some(("Copied!".into(), Instant::now()));
            }
            Ok(()) => view.show_status(mode, "Copied last agent message to clipboard".into()),
            Err(error) => view.append(&error.to_string()),
        }
    }
}

impl Conversation {
    fn busy(&self) -> bool {
        self.active
            || self.navigation_pending
            || self.compaction_busy()
            || !self.submissions.is_empty()
    }

    fn compaction_busy(&self) -> bool {
        self.compaction_request.is_some() || self.compaction_operation.is_some()
    }

    /// Run `/model`: show the model, or ask the companion for another.
    fn change_model(
        &mut self,
        view: &mut View,
        args: &Cli,
        mut send: impl FnMut(Value) -> Result<()>,
    ) -> Result<()> {
        let pattern = model_command(&view.editor.text)
            .unwrap_or_default()
            .to_owned();
        if pattern.is_empty() {
            view.editor.take();
            view.append(&format!(
                "Model: {}/{}. Change it with /model provider/id.",
                args.provider.id(),
                args.model
            ));
        } else if self.busy() {
            view.append("Wait for the current operation to finish before changing the model.");
        } else {
            view.editor.take();
            send(json!({"type":"set_model", "id":Uuid::new_v4(), "modelId":pattern}))?;
        }
        Ok(())
    }

    fn set_compaction_status(&mut self, view: &mut View) {
        if self.awaiting_history && self.compaction_operation.is_some() {
            self.startup_compaction_identified = true;
            self.startup_compaction_ends.clear();
        }
        view.summarizing = self.compaction_busy();
        if self.compaction_busy() {
            view.phase = Some("Compacting");
        } else if view.phase == Some("Compacting") {
            view.phase = None;
        }
    }

    fn request_copy(&mut self, worker: &mut Companion, flash_confirmation: bool) -> Result<()> {
        let id = Uuid::new_v4();
        worker.send(json!({"type":"get_last_assistant_text","id":id}))?;
        self.copy_request = Some(CopyRequest {
            id,
            flash_confirmation,
        });
        Ok(())
    }

    fn copy_selection(&mut self, view: &mut View, text: &str) {
        // A newer clipboard action supersedes any pending assistant response.
        self.copy_request = None;
        view.copy_selected_text(text);
    }

    fn set_session_identity(&mut self, view: &mut View, data: &Value) {
        let session_id = data["sessionId"].as_str();
        if self.session_id.as_deref() != session_id {
            self.deferred_prompt_history.clear();
        }
        self.session_id = session_id.map(str::to_owned);
        view.session_name = data["sessionName"]
            .as_str()
            .map(pi_rs::sanitize_session_name)
            .filter(|name| !name.is_empty())
            .or_else(|| self.session_id.clone());
    }

    fn event(&mut self, view: &mut View, args: &mut Cli, event: Value) {
        // The startup snapshot has no request ID. Recovery probes only
        // negotiate a capability, even if their replies arrive after timeout.
        if event["type"] == "response"
            && event["command"] == "get_state"
            && !event["id"].is_null()
        {
            self.receive_recovery(view, &event);
            return;
        }
        if view.durable_queue.observe(&event) {
            return;
        }
        if self.awaiting_history {
            match event["type"].as_str() {
                Some(
                    "message_start"
                    | "message_update"
                    | "message_end"
                    | "tool_execution_start"
                    | "tool_execution_update"
                    | "tool_execution_end",
                ) => {
                    self.pending_events.push(PendingHistoryEvent::Rpc(event));
                    return;
                }
                // The initial state may already reflect a reopened operation's settlement.
                Some("durable_compaction_end")
                    if !self.startup_compaction_identified && !self.compaction_busy() =>
                {
                    if let Some(id) = entry_id(&event["operationId"]) {
                        self.startup_compaction_ends.insert(id);
                        self.pending_events.push(PendingHistoryEvent::Rpc(event));
                        return;
                    }
                }
                _ => {}
            }
        }
        if event["type"] == "message_start"
            && event["message"]["role"] == "user"
            && let Some(id) = event["durableSubmissionId"]
                .as_str()
                .and_then(|value| Uuid::parse_str(value).ok())
            && self.history_pending_inputs.remove(&id)
        {
            return;
        }
        if event["type"] == "message_end"
            && event["message"]["role"] == "assistant"
            && let Some(id) = event["durableAnswerId"]
                .as_str()
                .and_then(|value| Uuid::parse_str(value).ok())
            && self.history_pending_answers.remove(&id)
        {
            view.clear_streaming_markdown_cache();
            view.streaming.clear();
            return;
        }
        if event["type"] == "message_end"
            && event["message"]["role"] == "assistant"
            && event["durableCommitted"] == true
            && let Some(id) = event["message"]["durableMessageId"]
                .as_str()
                .and_then(|value| Uuid::parse_str(value).ok())
            && self.history_assistant_messages.remove(&id)
        {
            view.clear_streaming_markdown_cache();
            view.streaming.clear();
            return;
        }
        if event["type"] == "message_end"
            && event["message"]["role"] == "assistant"
            && event["durableCommitted"] == true
            && let Some(invocations) = event["message"]["durableInvocations"].as_array()
            && !invocations.is_empty()
            && invocations.iter().all(|item| {
                item["operation_id"]
                    .as_str()
                    .and_then(|id| Uuid::parse_str(id).ok())
                    .is_some_and(|id| self.history_tool_invocations.contains(&id))
            })
        {
            view.clear_streaming_markdown_cache();
            view.streaming.clear();
            return;
        }
        match event["type"].as_str() {
            Some("response") => {
                if matches!(
                    event["command"].as_str(),
                    Some(
                        "durable_list_detached_compaction_batches"
                            | "durable_get_detached_compaction_input"
                    )
                ) || (event["command"] == "durable_get_deferred_compaction_status"
                    && self
                        .recovery
                        .as_ref()
                        .and_then(|r| r.request)
                        .is_some_and(|id| event["id"] == json!(id)))
                {
                    self.receive_recovery(view, &event);
                    return;
                }
                if event["command"] == "durable_get_withdrawn_compaction_draft" {
                    self.receive_withdrawal_recovery(view, &event);
                    return;
                }
                if event["command"] == "durable_defer_compaction_input" {
                    self.deferred_acknowledgement(view, &event);
                    return;
                }
                if event["command"] == "durable_get_deferred_compaction_status" {
                    self.receive_deferred_status(view, &event);
                    return;
                }
                let id = entry_id(&event["id"]);
                let command = event["command"].as_str();
                if command == Some("list_foreground_subagents") {
                    self.receive_foreground_list(view, id, &event);
                    return;
                }
                if command == Some("get_foreground_subagent") {
                    self.receive_foreground_view(view, id, &event);
                    return;
                }
                if command == Some("get_last_assistant_text") {
                    if let Some(request) = self.copy_request.take_if(|copy| Some(copy.id) == id) {
                        request.apply(view, args.tui_mode, &event, sessions::copy_text);
                    }
                    return;
                }
                if event["command"] == "durable_compact_with_retry"
                    && (id.is_none() || id != self.compaction_request)
                {
                    return;
                }
                if command == Some("get_entries") {
                    if id.is_some() && id == self.tree_request {
                        self.tree_request = None;
                        self.show_tree(view, args, &event, None);
                    }
                    return;
                }
                if command == Some("set_session_label") {
                    let focus = id.and_then(|id| view.picker.as_mut()?.take_tree_label(id));
                    if let Some(focus) = focus {
                        self.show_tree(view, args, &event, Some(focus));
                    }
                    return;
                }
                if matches!(command, Some("fork_at_entry" | "navigate_entry")) {
                    self.navigation_pending = false;
                    self.summary_pending = false;
                    if event["success"] == true {
                        self.tree = None;
                        self.clear_foreground_context(view);
                        self.copy_request = None;
                        if command == Some("fork_at_entry") {
                            self.finish_draft_fork(view);
                        }
                        view.picker = None;
                        view.clear_streaming_markdown_cache();
                        view.streaming.clear();
                        self.set_session_identity(view, &event["data"]);
                        adopt_model(args, &event["data"]["model"]);
                        // Start a new transcript after the already printed scrollback.
                        // A full redraw purges regular-mode scrollback.
                        view.regular.committed = 0;
                        view.regular.committed_rows = 0;
                        view.regular.live_prefix.clear();
                        view.regular.max_rows = 0;
                        restore_messages(view, self.session_id.as_deref(), &event["data"]);
                        if let Some(draft) = event["data"].get("editorDraft")
                            && view.editor.text.trim().is_empty()
                            && view.draft_images.is_empty()
                        {
                            view.editor.replace(message_text(draft));
                            view.draft_images = message_images(draft);
                        }
                        view.append(if command == Some("fork_at_entry") {
                            "Forked to new session"
                        } else if event["data"].get("editorDraft").is_some() {
                            "Moved before selected input"
                        } else {
                            "Moved to selected entry"
                        });
                        view.viewport.follow();
                        return;
                    }
                    if let Some(picker) = view.picker.as_mut() {
                        picker.show_feedback(Err(event["error"]
                            .as_str()
                            .unwrap_or("Durable session navigation failed")
                            .into()));
                        return;
                    }
                }
                let pending = id.and_then(|id| self.submissions.remove(&id));
                let parked_request = matches!(command, Some("clear_queue" | "abort"))
                    && id.is_some_and(|id| self.parked_queue_requests.remove(&id));
                let dequeue = if event["command"] == "clear_queue" {
                    id.and_then(|id| self.deferred_dequeues.remove(&id))
                } else {
                    None
                };
                if event["success"] != true {
                    if event["command"] == "durable_compact_with_retry" {
                        self.compaction_request = None;
                        self.set_compaction_status(view);
                    }
                    if event["command"] == "get_messages" {
                        self.finish_history(view, args, None, None);
                    }
                    if let Some((pending, origin)) = pending {
                        self.restore_draft(view, pending, origin);
                    }
                    let error = event["error"].as_str().unwrap_or("Durable request failed");
                    view.append(error);
                    if parked_request
                        && (error.contains("4 MiB RPC limit")
                            || error.contains("withdrawal draft exceeds 16 MiB"))
                    {
                        view.append("Use /recover-withdrawn next to restore one parked input.");
                    }
                    return;
                }
                match event["command"].as_str() {
                    Some("set_model") => {
                        adopt_model(args, &event["data"]);
                        view.append(&format!("Model: {}/{}", args.provider.id(), args.model));
                    }
                    Some("get_state") => {
                        self.active = event["data"]["isStreaming"] == true;
                        self.abort_restores_queue = event["data"]["durableAbortRestore"] == 1;
                        self.abort_preserves_activated = self.abort_restores_queue
                            && event["data"]["durableAbortRestorePreservesActivated"] == 1;
                        view.durable_queue.dequeue_blocked = self.deferred_compaction_opt_in
                            && event["data"]["durableClearQueuePreservesActivated"] != 1;
                        self.compaction_capability =
                            Some(event["data"]["durableCompaction"]["version"] == 1);
                        self.compaction_cancel_waiting = self.compaction_capability == Some(true)
                            && event["data"]["durableCompaction"]["cancelWaiting"] == true;
                        self.compaction_operation =
                            event["data"]["durableCompaction"]["operationId"]
                                .as_str()
                                .and_then(|id| Uuid::parse_str(id).ok());
                        let deferred = &event["data"]["durableDeferredCompactionInputs"];
                        self.deferred_compaction_capability = deferred["version"] == 1
                            && deferred["terminalStatus"] == true
                            && deferred["statusQuery"] == true;
                        self.detached_recovery_capability = supports_detached_recovery(deferred);
                        self.withdrawal_recovery_capability =
                            deferred["version"] == 1 && deferred["withdrawalRecovery"] == 1;
                        self.parked_recovery_capability = self.deferred_compaction_opt_in
                            && self.withdrawal_recovery_capability
                            && deferred["parkedRecovery"] == 1;
                        self.parked_recovery_notice_pending =
                            self.parked_recovery_capability && deferred["parkedInputs"] == true;
                        self.withdrawal_recovery_notice_pending = self.deferred_compaction_opt_in
                            && self.withdrawal_recovery_capability
                            && deferred["withdrawalDraftPending"] == true;
                        if !self.awaiting_history {
                            self.show_withdrawal_recovery_notice(view);
                        }
                        self.deferred_compaction_operation = None;
                        if self.deferred_compaction_capability {
                            self.deferred_compaction_operation = deferred["operationId"]
                                .as_str()
                                .and_then(|id| Uuid::parse_str(id).ok())
                                .filter(|id| Some(*id) == self.compaction_operation);
                        }
                        self.set_compaction_status(view);
                        let retry = if self.compaction_operation.is_some() {
                            "durableCompactionRetry"
                        } else {
                            "durableModelRetry"
                        };
                        view.durable_retry = RetryWindow::read(&event["data"][retry]);
                        adopt_model(args, &event["data"]["model"]);
                        if let Some(session) = event["data"]["sessionId"].as_str() {
                            let changed = self.session_id.as_deref() != Some(session);
                            if changed {
                                view.clear_streaming_markdown_cache();
                                if self.session_id.is_some() {
                                    self.clear_foreground_context(view);
                                    self.copy_request = None;
                                }
                            }
                            self.set_session_identity(view, &event["data"]);
                            if changed {
                                append_session_reference(view, self.session_id.as_deref());
                            }
                        }
                    }
                    Some("get_messages") => {
                        if let Some(messages) = event["data"]["messages"].as_array() {
                            self.history_pending_inputs =
                                event["data"]["durablePendingVisibleInputIds"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .filter_map(|id| {
                                        id.as_str().and_then(|id| Uuid::parse_str(id).ok())
                                    })
                                    .collect();
                            self.history_pending_answers =
                                event["data"]["durablePendingVisibleAnswerIds"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .filter_map(|id| {
                                        id.as_str().and_then(|id| Uuid::parse_str(id).ok())
                                    })
                                    .collect();
                            self.history_assistant_messages = messages
                                .iter()
                                .filter(|message| message["role"] == "assistant")
                                .filter_map(|message| message["durableMessageId"].as_str())
                                .filter_map(|id| Uuid::parse_str(id).ok())
                                .collect();
                            self.history_tool_invocations = messages
                                .iter()
                                .flat_map(|message| {
                                    message["durableInvocations"]
                                        .as_array()
                                        .into_iter()
                                        .flatten()
                                })
                                .filter_map(|item| {
                                    item["operation_id"]
                                        .as_str()
                                        .and_then(|id| Uuid::parse_str(id).ok())
                                })
                                .collect();
                            // Already committed regular-screen lines are part of the
                            // terminal scrollback. Append the restored history after
                            // them instead of clearing and repainting that scrollback.
                            let preserve_scrollback = args.tui_mode == Some(TuiMode::Regular)
                                && view.regular.committed > 0;
                            if !preserve_scrollback {
                                view.lines.clear();
                                append_session_reference(view, self.session_id.as_deref());
                            }
                            for message in messages {
                                append_message(view, message, true);
                            }
                            if !preserve_scrollback && let Some(warning) = &self.keybindings_warning
                            {
                                view.append(&format!("Warning: {warning}"));
                            }
                            self.finish_history(
                                view,
                                args,
                                event["data"]["durableUserEventWatermark"].as_u64(),
                                event["data"]["durableAssistantEventWatermark"].as_u64(),
                            );
                        } else {
                            self.finish_history(view, args, None, None);
                        }
                    }
                    Some("prompt") if event["data"]["disposition"] == "started" => {
                        self.active = true;
                    }
                    Some("durable_compact_with_retry") => {
                        self.compaction_request = None;
                        self.compaction_operation = event["data"]["operationId"]
                            .as_str()
                            .and_then(|id| Uuid::parse_str(id).ok());
                        self.set_compaction_status(view);
                        self.deferred_compaction_operation = self.compaction_operation.filter(|id| {
                            !id.is_nil() && event["data"]["deferredInputAdmission"] == true
                        });
                        self.deferred_compaction_capability |=
                            self.deferred_compaction_operation.is_some();
                        self.withdrawal_recovery_capability |=
                            self.deferred_compaction_operation.is_some()
                                && event["data"]["withdrawalRecovery"] == 1;
                        self.parked_recovery_capability |= self.deferred_compaction_opt_in
                            && self.withdrawal_recovery_capability
                            && event["data"]["parkedRecovery"] == 1;
                        if self.compaction_operation.is_none() {
                            view.append("Nothing to compact.");
                        }
                    }
                    Some("durable_cancel_compaction") if event["data"]["cancelled"] == false => {
                        view.append("That compaction is no longer active.");
                    }
                    Some("clear_queue" | "abort") => {
                        let data = &event["data"];
                        let (deferred, mut acknowledgement) = dequeue.map_or_else(
                            || (Vec::new(), None),
                            |request| self.take_dequeued_drafts(view, request, id, data),
                        );
                        if let Some(parked) = data.get("parkedWithdrawal") {
                            let session = entry_id(&parked["sessionId"]);
                            let current_session = self
                                .session_id
                                .as_deref()
                                .and_then(|id| Uuid::parse_str(id).ok());
                            let identity = entry_id(&parked["operationId"])
                                .zip(entry_id(&parked["withdrawalId"]))
                                .filter(|(operation, withdrawal)| {
                                    parked_request
                                        && Some(*withdrawal) == id
                                        && !operation.is_nil()
                                        && !withdrawal.is_nil()
                                        && session.is_some()
                                        && session == current_session
                                        && data["inputs"]
                                            .as_array()
                                            .is_some_and(|inputs| !inputs.is_empty())
                                });
                            let Some((operation, withdrawal)) = identity else {
                                view.append("Could not confirm parked input withdrawal. Use /recover-withdrawn to check for saved inputs.");
                                return;
                            };
                            acknowledgement = Some(WithdrawalDraftId {
                                operation,
                                withdrawal,
                            });
                        }
                        let draft = queue_draft(data, deferred);
                        if acknowledgement.is_some() && !self.withdrawal_fits(view, &draft) {
                            view.append(
                                "The restored draft would exceed the 4 MiB RPC limit. Use /recover-withdrawn to recover the saved inputs after sending the current draft.",
                            );
                        } else {
                            self.restore_withdrawn_draft(view, draft);
                            if let Some(acknowledgement) = acknowledgement {
                                self.restored_withdrawal = Some(WithdrawalAcknowledgement {
                                    draft: acknowledgement,
                                    submission: None,
                                });
                                self.withdrawal_ack_pending = true;
                            }
                        }
                        self.restore_deferred_drafts(view, Vec::new());
                    }
                    _ => {}
                }
            }
            Some("durable_compaction_end") => {
                let id = event["operationId"]
                    .as_str()
                    .and_then(|id| Uuid::parse_str(id).ok());
                let tracked = id.is_some() && id == self.compaction_operation;
                let was_startup = id.is_some_and(|id| self.startup_compaction_ends.remove(&id));
                let startup = was_startup
                    && self.compaction_operation.is_none()
                    && self.compaction_request.is_none();
                if tracked || startup {
                    if tracked {
                        self.compaction_operation = None;
                        self.deferred_compaction_operation = None;
                        view.durable_retry = None;
                        self.set_compaction_status(view);
                    }
                    let notice = match (event["error"].as_str(), event["status"].as_str()) {
                        (Some(error), _) => format!("Compaction failed: {error}"),
                        (None, Some("Applied")) => "Compaction completed.".into(),
                        (None, Some("Aborted")) => "Compaction cancelled.".into(),
                        (None, Some(status)) => format!("Compaction ended: {status}"),
                        (None, None) => "Compaction ended without a result.".into(),
                    };
                    self.compaction_notice(view, &notice);
                    if let Some(id) = id
                        && !self.settle_deferred_drafts(view, id, &event["deferredInputs"])
                    {
                        self.compaction_notice(
                            view,
                            "Waiting to confirm the outcome of deferred inputs.",
                        );
                        self.deferred_status_queries
                            .entry(id)
                            .or_insert(DeferredStatusQuery {
                                request: None,
                                next: Instant::now(),
                                delay: Duration::from_secs(1),
                            });
                    }
                }
            }
            Some("agent_start") => self.active = true,
            Some("agent_end") => {
                self.active = false;
                self.foreground_children.clear();
                if !self.compaction_busy() {
                    view.durable_retry = None;
                }
            }
            Some("durable_model_retry") if !self.compaction_busy() => {
                view.durable_retry = RetryWindow::read(&event["window"]);
            }
            Some("durable_compaction_retry") => {
                let operation = event["operationId"]
                    .as_str()
                    .and_then(|id| Uuid::parse_str(id).ok());
                if operation.is_some() && operation == self.compaction_operation {
                    view.durable_retry = RetryWindow::read(&event["window"]);
                }
            }
            Some("durable_foreground_subagents") => {
                self.foreground_children = event["conversationIds"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(entry_id)
                    .take(16)
                    .collect();
            }
            Some("tool_execution_start") => {
                show_tool(view, &event["durableInvocation"], &Value::Null);
            }
            Some("tool_execution_update") => view.update_tool_progress(&event),
            Some("tool_execution_end") => {
                show_tool(view, &event["durableInvocation"], &event["durableOutcome"]);
            }
            Some("message_start") if event["message"]["role"] == "user" => {
                let remember_in_history = entry_id(&event["durableSubmissionId"])
                    .is_none_or(|id| !self.deferred_prompt_history.remove(&id));
                append_message(view, &event["message"], remember_in_history);
                view.viewport.follow();
            }
            Some("message_start") if event["message"]["role"] == "assistant" => {
                view.clear_streaming_markdown_cache();
            }
            Some("message_update") if event["message"]["role"] == "assistant" => {
                let text = message_text(&event["message"]);
                if !text.starts_with(&view.streaming) {
                    view.assistant_markdown_cache.get_mut().clear();
                }
                view.streaming = text;
            }
            Some("message_end") if event["message"]["role"] == "assistant" => {
                view.clear_streaming_markdown_cache();
                view.streaming.clear();
                append_message(view, &event["message"], true);
                if let Some(error) = event["message"]["errorMessage"].as_str() {
                    view.append(error);
                }
            }
            _ => {}
        }
    }

    fn compaction_notice(&mut self, view: &mut View, notice: &str) {
        // Apply the operation and draft changes immediately. History loading
        // only delays the notice so it appears after the saved transcript.
        if self.awaiting_history {
            self.pending_events
                .push(PendingHistoryEvent::CompactionNotice(notice.into()));
        } else {
            view.append(notice);
        }
    }

    fn finish_history(
        &mut self,
        view: &mut View,
        args: &mut Cli,
        user_watermark: Option<u64>,
        assistant_watermark: Option<u64>,
    ) {
        self.awaiting_history = false;
        self.show_withdrawal_recovery_notice(view);
        for event in std::mem::take(&mut self.pending_events) {
            let event = match event {
                PendingHistoryEvent::Rpc(event) => event,
                PendingHistoryEvent::CompactionNotice(notice) => {
                    view.append(&notice);
                    continue;
                }
            };
            if event["type"] == "message_start"
                && event["message"]["role"] == "user"
                && let (Some(sequence), Some(watermark)) =
                    (event["durableUserEventSequence"].as_u64(), user_watermark)
                && sequence <= watermark
            {
                continue;
            }
            if event["type"] == "message_end"
                && event["message"]["role"] == "assistant"
                && event["durableCommitted"] == true
                && let (Some(sequence), Some(watermark)) = (
                    event["durableAssistantEventSequence"].as_u64(),
                    assistant_watermark,
                )
                && sequence <= watermark
            {
                view.clear_streaming_markdown_cache();
                view.streaming.clear();
                continue;
            }
            // Legacy frames lack a reliable history boundary. Keep them rather
            // than discard a distinct message with the same contents.
            self.event(view, args, event);
        }
    }

    fn submit_compaction(
        &mut self,
        view: &mut View,
        args: &Cli,
        send: impl FnOnce(&[u8]) -> Result<()>,
    ) -> Result<bool> {
        let text = view.editor.text.as_str();
        let instructions = if text == "/compact" {
            ""
        } else if let Some(rest) = text.strip_prefix("/compact ") {
            rest.trim()
        } else {
            return Ok(false);
        };
        if !view.draft_images.is_empty() {
            view.append("Remove draft images before compacting.");
            return Ok(true);
        }
        if self.compaction_capability != Some(true) {
            view.append(if self.compaction_capability.is_none() {
                "Waiting for Durable companion capabilities."
            } else {
                "This Durable companion does not support manual compaction."
            });
            return Ok(true);
        }
        if self.busy() {
            view.append("Wait for the current operation to finish before compacting.");
            return Ok(true);
        }
        let id = Uuid::new_v4();
        let keep = args
            .settings
            .compaction_tokens(args.provider.id(), &args.model)
            .keep_recent_tokens
            .or(pi_rs::CompactionTokens::pi_defaults().keep_recent_tokens)
            .unwrap_or(20_000);
        let request = json!({"type":"durable_compact_with_retry", "id":id,
            "keepRecentTokens":keep, "customInstructions": if instructions.is_empty() { None } else { Some(instructions) }});
        let encoded = serde_json::to_vec(&request)?;
        if encoded.len() >= MAX_RPC_REQUEST_BYTES {
            view.append("Durable request exceeds 4 MiB. Shorten the draft.");
            return Ok(true);
        }
        send(&encoded)?;
        let draft = view.draft_message(text);
        let origin = self.take_submitted_origin(view);
        self.submissions.insert(id, (draft, origin));
        self.compaction_request = Some(id);
        self.set_compaction_status(view);
        Ok(true)
    }

    fn interrupt(
        &mut self,
        view: &mut View,
        mut send: impl FnMut(Value) -> Result<()>,
    ) -> Result<()> {
        if self.compaction_busy() {
            let Some(operation) = self.compaction_operation else {
                view.append("Waiting for the compaction acknowledgement before cancelling.");
                return Ok(());
            };
            if !self.compaction_cancel_waiting {
                view.append("This companion cannot safely cancel compaction.");
                return Ok(());
            }
            return send(json!({"type":"durable_cancel_compaction", "operationId":operation}));
        }
        if self.deferred_compaction_opt_in && !self.abort_preserves_activated {
            return send(json!({"type":"abort"}));
        }
        if !self.abort_restores_queue {
            send(json!({"type":"clear_queue","includeContent":true}))?;
            return send(json!({"type":"abort"}));
        }
        self.send_queue_request(view, json!({"type":"abort","restoreQueue":true}), send)
    }

    fn send_queue_request(
        &mut self,
        view: &View,
        mut request: Value,
        send: impl FnOnce(Value) -> Result<()>,
    ) -> Result<()> {
        if !self.parked_recovery_capability {
            return send(request);
        }
        let id = Uuid::new_v4();
        request["id"] = json!(id);
        request["recoverParkedDeferred"] = json!(1);
        let (bytes, has_text, has_images) =
            self.withdrawal_request_size(view, std::iter::empty())?;
        request["draftRequestSize"] =
            json!({"bytes":bytes,"hasText":has_text,"hasImages":has_images});
        send(request)?;
        self.parked_queue_requests.insert(id);
        Ok(())
    }

    fn dequeue(&mut self, view: &mut View, send: impl FnOnce(Value) -> Result<()>) -> Result<()> {
        if view.durable_queue.dequeue_blocked {
            // Legacy clear_queue can withdraw activated inputs, including after reconnect.
            view.append("This companion cannot safely edit the queue with deferred inputs enabled.");
            return Ok(());
        }
        let mut request = json!({"type":"clear_queue","includeContent":true});
        if let Some(operation) = self.deferred_compaction_operation {
            let id = Uuid::new_v4();
            let drafts = self
                .deferred_drafts
                .iter()
                .filter(|draft| draft.operation == operation);
            let submissions: Vec<_> = drafts.clone().map(|draft| draft.submission).collect();
            request["id"] = json!(id);
            request["deferredCompaction"] =
                json!({"operationId":operation,"submissionIds":submissions});
            let retain_for_recovery = self.withdrawal_recovery_capability;
            if retain_for_recovery || !submissions.is_empty() {
                let (bytes, has_text, has_images) =
                    self.withdrawal_request_size(view, drafts.map(|draft| &draft.message))?;
                if bytes > MAX_RPC_REQUEST_BYTES {
                    view.append(
                        "Restoring queued inputs would exceed the 4 MiB RPC limit. The queue and draft were preserved.",
                    );
                    return Ok(());
                }
                request["deferredCompaction"]["draftRequestSize"] =
                    json!({"bytes":bytes,"hasText":has_text,"hasImages":has_images});
            }
            if retain_for_recovery {
                request["deferredCompaction"]["retainForRecovery"] = json!(1);
            }
            send(request)?;
            self.deferred_dequeues.insert(
                id,
                DeferredDequeue {
                    operation,
                    submissions: submissions.into_iter().collect(),
                    retain_for_recovery,
                },
            );
            Ok(())
        } else if self.compaction_busy() {
            send(request)
        } else {
            self.send_queue_request(view, request, send)
        }
    }

    fn withdrawal_request_size<'a>(
        &self,
        view: &'a View,
        restored: impl Iterator<Item = &'a pi_rs::QueuedMessage> + Clone,
    ) -> serde_json::Result<(usize, bool, bool)> {
        let text = restored
            .clone()
            .map(|draft| draft.input.content.as_str())
            .chain(std::iter::once(view.editor.text.as_str()))
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join(DRAFT_SEPARATOR);
        let mut images = restored
            .flat_map(|draft| &draft.images)
            .chain(&view.draft_images)
            .peekable();
        let has_images = images.peek().is_some();
        // Follow-up has the longer streamingBehavior field. Include the wire newline.
        let encoded = self.encode_draft_request(&text, images, Uuid::nil(), true)?;
        Ok((encoded.len() + 1, !text.is_empty(), has_images))
    }

    fn withdrawal_fits(&self, view: &View, draft: &pi_rs::QueuedMessage) -> bool {
        self.withdrawal_request_size(view, std::iter::once(draft))
            .is_ok_and(|(bytes, ..)| bytes <= MAX_RPC_REQUEST_BYTES)
    }

    fn take_dequeued_drafts(
        &mut self,
        view: &mut View,
        request: DeferredDequeue,
        id: Option<Uuid>,
        data: &Value,
    ) -> (Vec<DeferredDraft>, Option<WithdrawalDraftId>) {
        // Only the scoped reply confirms which pending submissions were withdrawn.
        let scope = &data["deferredCompaction"];
        let Some(ids) = deferred_submission_ids(scope).filter(|ids| {
            scope["operationId"] == json!(request.operation) && ids.is_subset(&request.submissions)
        }) else {
            view.append("Could not confirm deferred input withdrawal.");
            return (Vec::new(), None);
        };
        let drafts: Vec<_> = self.deferred_drafts
            .extract_if(.., |draft| {
                draft.operation == request.operation && ids.contains(&draft.submission)
            })
            .collect();
        for draft in &drafts {
            self.deferred_prompt_history.remove(&draft.submission);
        }
        let has_ordinary = data["inputs"]
            .as_array()
            .is_some_and(|inputs| !inputs.is_empty());
        let acknowledgement = id
            .filter(|id| request.retain_for_recovery && scope["withdrawalId"] == json!(id))
            .filter(|_| drafts.len() == ids.len() && (has_ordinary || !drafts.is_empty()))
            .map(|withdrawal| WithdrawalDraftId {
                operation: request.operation,
                withdrawal,
            });
        (drafts, acknowledgement)
    }

    fn show_withdrawal_recovery_notice(&mut self, view: &mut View) {
        if std::mem::take(&mut self.parked_recovery_notice_pending) {
            view.append("Deferred inputs are waiting after an interruption. Use the dequeue shortcut to edit them.");
        }
        if std::mem::take(&mut self.withdrawal_recovery_notice_pending) {
            view.append("Use /recover-withdrawn to edit the unconfirmed withdrawn draft.");
        }
    }

    fn start_withdrawal_recovery(
        &mut self,
        view: &mut View,
        send: impl FnOnce(Value) -> Result<()>,
    ) -> Result<bool> {
        if !self.withdrawal_recovery_capability || !view.draft_images.is_empty() {
            return Ok(false);
        }
        let single = match view.editor.text.trim() {
            "/recover-withdrawn" => false,
            "/recover-withdrawn next" => true,
            _ => return Ok(false),
        };
        if self.withdrawal_recovery_request.is_some() {
            view.append("Withdrawn draft recovery is already in progress.");
        } else {
            let id = Uuid::new_v4();
            let mut request = json!({"type":"durable_get_withdrawn_compaction_draft","id":id,
                "partialAcknowledgement":true});
            if single && self.parked_recovery_capability {
                request["recoverNextParked"] = json!(1);
            }
            send(request)?;
            self.withdrawal_recovery_request = Some(WithdrawalRecoveryRequest {
                id,
                deadline: Instant::now() + Duration::from_secs(30),
                single,
            });
        }
        view.editor.take();
        view.history_index = None;
        Ok(true)
    }

    fn receive_withdrawal_recovery(&mut self, view: &mut View, response: &Value) {
        let Some(request) = self
            .withdrawal_recovery_request
            .take_if(|request| response["id"] == json!(request.id))
        else {
            return;
        };
        if response["success"] != true {
            view.append(response["error"].as_str().unwrap_or("Withdrawn draft recovery failed."));
            return;
        }
        let data = &response["data"];
        if data.is_null() {
            view.append("There is no unconfirmed withdrawn draft in this conversation.");
            return;
        }
        let parse_id = |key: &str| {
            data[key].as_str()
                .and_then(|value| Uuid::parse_str(value).ok())
                .filter(|id| !id.is_nil())
        };
        let identity = parse_id("operationId").zip(parse_id("withdrawalId"))
            .filter(|_| data["conversationId"].as_str() == self.session_id.as_deref()
                && parse_id("conversationId").is_some())
            .map(|(operation, withdrawal)| WithdrawalDraftId { operation, withdrawal });
        let Some(identity) = identity else {
            view.append("Withdrawn draft identity mismatch.");
            return;
        };
        let Some(inputs) = data["inputs"].as_array().filter(|inputs| !inputs.is_empty()) else {
            view.append("Invalid withdrawn draft. The saved draft was preserved.");
            return;
        };
        if self.restored_withdrawal.is_some_and(|ack| {
            ack.draft == identity
                && ack.submission.is_none_or(|id| {
                    inputs.iter().any(|input| entry_id(&input["submissionId"]) == Some(id))
                })
        }) {
            // Retry an unconfirmed handoff before restoring any more inputs.
            self.withdrawal_ack_pending = true;
            view.append("Retried confirmation for the previously restored draft. Try recovery again.");
            return;
        }
        let partial = data["partialAcknowledgement"] == true;
        let mut edit_only = false;
        let (draft, submission) = if request.single {
            if !partial {
                view.append("This companion does not support recovering withdrawn inputs one at a time.");
                return;
            }
            let mut ordered: Vec<_> = inputs.iter().collect();
            ordered.sort_by_key(|input| input["followUp"] == true);
            // An older sender could omit fields that the TUI adds on submission.
            // Prefer a sendable input, but allow a single legacy input to be edited
            // without combining it with anything the user has typed in the meantime.
            let mut legacy = None;
            let next = ordered.into_iter().find_map(|input| {
                let id = entry_id(&input["submissionId"])?;
                let draft = decode_withdrawal_draft(view, std::slice::from_ref(input))?;
                if self.withdrawal_fits(view, &draft) {
                    return Some((draft, id));
                }
                if legacy.is_none() && view.editor.text.is_empty() && view.draft_images.is_empty() {
                    legacy = Some((draft, id));
                }
                None
            });
            edit_only = next.is_none() && legacy.is_some();
            let Some((draft, id)) = next.or(legacy) else {
                view.append("No saved withdrawn input can fit in the current draft. The saved inputs were preserved.");
                return;
            };
            (draft, Some(id))
        } else {
            let Some(draft) = decode_withdrawal_draft(view, inputs) else {
                view.append("Invalid withdrawn draft. The saved draft was preserved.");
                return;
            };
            if !self.withdrawal_fits(view, &draft) {
                view.append(
                    "The recovered draft would exceed the 4 MiB RPC limit. The saved inputs were preserved.",
                );
                if partial {
                    view.append("Use /recover-withdrawn next to restore one input at a time.");
                }
                return;
            }
            (draft, None)
        };
        self.restore_withdrawn_draft(view, draft);
        self.restored_withdrawal = Some(WithdrawalAcknowledgement {
            draft: identity,
            submission,
        });
        self.withdrawal_ack_pending = true;
        if edit_only {
            view.append("Restored one withdrawn input for editing (4 MiB RPC limit).");
            show_oversized_draft_edit_hint(view);
        } else if submission.is_some() {
            view.append("Restored one withdrawn input to the draft.");
        } else {
            view.append("Restored withdrawn inputs to the draft.");
        }
    }

    fn finish_draft_fork(&mut self, view: &mut View) {
        self.withdrawal_recovery_request = None;
        self.withdrawal_recovery_notice_pending = false;
        self.parked_recovery_notice_pending = false;
        self.parked_queue_requests.clear();
        self.withdrawal_ack_pending = false;
        self.deferred_restorations = DeferredRestorations::default();
        // A withdrawn input belongs to its source conversation. Once sent or
        // cleared, a later ordinary draft can follow the user into the fork.
        let had_bound_text = view.editor.discard_session_bound_text();
        self.draft_image_origins.truncate(view.draft_images.len());
        let had_bound_images = self.draft_image_origins.contains(&true);
        let mut origins = std::mem::take(&mut self.draft_image_origins).into_iter();
        view.draft_images
            .retain(|_| !origins.next().unwrap_or(false));
        if had_bound_text || had_bound_images || self.restored_withdrawal.is_some() {
            view.editor.forget_session_history();
        }
        self.restored_withdrawal = None;
        view.history_index = None;
    }

    fn acknowledge_withdrawal_draft(
        &mut self,
        send: impl FnOnce(Value) -> Result<()>,
    ) -> Result<()> {
        // A pending fork can switch the RPC connection to the child before
        // an acknowledgement sent now reaches the companion.
        if !self.navigation_pending
            && self.withdrawal_ack_pending
            && let Some(ack) = self.restored_withdrawal
        {
            let mut request = json!({"type":"durable_ack_withdrawn_compaction_draft",
                "operationId":ack.draft.operation,"withdrawalId":ack.draft.withdrawal});
            if let Some(submission) = ack.submission {
                request["type"] = json!("durable_ack_withdrawn_compaction_input");
                request["submissionId"] = json!(submission);
            }
            send(request)?;
            self.withdrawal_ack_pending = false;
        }
        Ok(())
    }

    fn deferred_acknowledgement(&mut self, view: &mut View, response: &Value) {
        let Some(submission) = response["id"]
            .as_str()
            .and_then(|id| Uuid::parse_str(id).ok())
        else {
            return;
        };
        let Some(index) = self
            .deferred_drafts
            .iter()
            .position(|draft| draft.submission == submission)
        else {
            return;
        };
        let draft = &mut self.deferred_drafts[index];
        if draft.acknowledged {
            return;
        }
        let data = &response["data"];
        if response["success"] == true
            && data["disposition"] == "deferred"
            && data["submissionId"] == json!(submission)
        {
            draft.acknowledged = true;
            view.remember_prompt(&draft.message.input.content);
            self.deferred_prompt_history.insert(submission);
            view.append("Input deferred until compaction completes.");
        } else if response["success"] == false
            && data["disposition"] == "rejected"
            && data["submissionId"] == json!(submission)
            && data["operationId"] == json!(draft.operation)
        {
            let draft = self.deferred_drafts.remove(index);
            if !self
                .deferred_drafts
                .iter()
                .any(|pending| pending.operation == draft.operation)
            {
                self.deferred_status_queries.remove(&draft.operation);
            }
            self.restore_deferred_drafts(view, vec![draft]);
            if let Some(error) = response["error"].as_str() {
                view.append(error);
            }
            view.append("Restored rejected deferred input to the draft.");
        } else {
            view.append(&format!(
                "Could not confirm deferred input: {}",
                response["error"]
                    .as_str()
                    .unwrap_or("invalid acknowledgement")
            ));
        }
    }

    fn restore_deferred_drafts(&mut self, view: &mut View, drafts: Vec<DeferredDraft>) {
        if !drafts.is_empty() {
            self.deferred_restorations
                .restore(view, &mut self.draft_image_origins, drafts);
            view.editor.clear_undo_history();
        }
        if self.deferred_drafts.is_empty() {
            self.deferred_restorations
                .clear_text_boundaries(&mut view.editor);
            self.deferred_restorations = DeferredRestorations::default();
        }
    }

    fn start_recovery(&mut self, view: &mut View) -> bool {
        let input = view.editor.text.trim();
        let Some(rest) = input.strip_prefix("/recover-deferred") else {
            return false;
        };
        if !rest.is_empty() && !rest.starts_with(char::is_whitespace) {
            return false;
        }
        if self.recovered_operations.len() >= 1024 {
            view.append("Detached recovery limit reached for this session.");
            return true;
        }
        if self.recovery.is_some() {
            view.append("Detached input recovery is already in progress.");
            return true;
        }
        let parts: Vec<_> = rest.split_whitespace().collect();
        if parts.len() > 2 {
            view.append("Usage: /recover-deferred [operationId [submissionId]]");
            return true;
        }
        let selected = if let Some(value) = parts.get(1) {
            match Uuid::parse_str(value) {
                Ok(id) if !id.is_nil() && !self.recovered_submissions.contains(&id) => Some(id),
                _ => {
                    view.append("Invalid or already restored submission ID.");
                    return true;
                }
            }
        } else {
            None
        };
        let step = if parts.is_empty() {
            RecoveryStep::List {
                cursor: None,
                pages: 0,
            }
        } else if let Ok(operation) = Uuid::parse_str(parts[0]) {
            if operation.is_nil()
                || self.recovered_operations.contains(&operation)
                || self
                    .deferred_drafts
                    .iter()
                    .any(|draft| draft.operation == operation)
            {
                view.append("That operation is already restored or still awaiting reconciliation.");
                return true;
            }
            RecoveryStep::Status {
                operation,
                verify: false,
            }
        } else {
            view.append("Usage: /recover-deferred [operationId [submissionId]]");
            return true;
        };
        self.recovery = Some(Recovery {
            step,
            check_capability: !self.detached_recovery_capability,
            request: None,
            deadline: None,
            selected,
            discover: parts.is_empty(),
            fetched: Vec::new(),
            inventory: Vec::new(),
            texts: Vec::new(),
            images: Vec::new(),
            bytes: 0,
        });
        view.editor.take();
        view.history_index = None;
        true
    }

    fn poll_recovery(&mut self, send: impl FnOnce(Value) -> Result<()>) -> Result<()> {
        let Some(recovery) = self.recovery.as_mut() else {
            return Ok(());
        };
        if recovery.request.is_some() {
            return Ok(());
        }
        let id = Uuid::new_v4();
        let request = if recovery.check_capability {
            // A legacy run can settle and select its adapter after startup.
            json!({"type":"get_state", "id":id})
        } else {
            match &recovery.step {
                RecoveryStep::List { cursor, .. } => {
                    json!({"type":"durable_list_detached_compaction_batches", "id":id, "limit":64, "cursor":cursor})
                }
                RecoveryStep::Status { operation, .. } => {
                    json!({"type":"durable_get_deferred_compaction_status", "id":id, "operationId":operation})
                }
                RecoveryStep::Input {
                    operation,
                    ids,
                    index,
                } => {
                    json!({"type":"durable_get_detached_compaction_input", "id":id, "operationId":operation, "submissionId":ids[*index]})
                }
            }
        };
        send(request)?;
        recovery.request = Some(id);
        recovery.deadline = Some(Instant::now() + Duration::from_secs(30));
        Ok(())
    }

    fn expire_recovery(&mut self, view: &mut View, now: Instant) -> bool {
        let withdrawal_expired = self.withdrawal_recovery_request
            .as_ref()
            .is_some_and(|request| now >= request.deadline);
        if withdrawal_expired {
            self.withdrawal_recovery_request = None;
            view.append("Withdrawn draft recovery timed out. Try /recover-withdrawn again.");
        }
        if self
            .recovery
            .as_ref()
            .and_then(|r| r.deadline)
            .is_some_and(|deadline| now >= deadline)
        {
            self.recovery = None;
            view.append(
                "Detached input recovery timed out. The current draft was preserved. Try again.",
            );
            return true;
        }
        withdrawal_expired
    }

    fn receive_recovery(&mut self, view: &mut View, response: &Value) {
        let Some(mut recovery) = self.recovery.take() else {
            return;
        };
        if recovery.request.is_none() || response["id"] != json!(recovery.request) {
            self.recovery = Some(recovery);
            return;
        }
        let expected = if recovery.check_capability {
            "get_state"
        } else {
            match &recovery.step {
                RecoveryStep::List { .. } => "durable_list_detached_compaction_batches",
                RecoveryStep::Status { .. } => "durable_get_deferred_compaction_status",
                RecoveryStep::Input { .. } => "durable_get_detached_compaction_input",
            }
        };
        if response["command"] != expected || response["success"] != true {
            view.append("Detached input recovery failed. The current draft was preserved.");
            return;
        }
        recovery.request = None;
        recovery.deadline = None;
        let data = &response["data"];
        if recovery.check_capability {
            self.detached_recovery_capability =
                supports_detached_recovery(&data["durableDeferredCompactionInputs"]);
            if self.detached_recovery_capability {
                recovery.check_capability = false;
                self.recovery = Some(recovery);
            } else {
                view.append("Detached input recovery is currently unavailable.");
            }
            return;
        }
        match &mut recovery.step {
            RecoveryStep::List { cursor, pages } => {
                let Some(ops) = data["operationIds"].as_array().filter(|v| v.len() <= 64) else {
                    view.append("Invalid detached recovery list.");
                    return;
                };
                let parsed: Option<Vec<Uuid>> = ops
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .and_then(|s| Uuid::parse_str(s).ok())
                            .filter(|id| !id.is_nil())
                    })
                    .collect();
                let Some(ops) = parsed else {
                    view.append("Invalid detached recovery list.");
                    return;
                };
                if let Some(operation) = ops.into_iter().find(|id| {
                    !self.recovered_operations.contains(id)
                        && !self.deferred_drafts.iter().any(|d| d.operation == *id)
                }) {
                    recovery.step = RecoveryStep::Status {
                        operation,
                        verify: false,
                    };
                } else if !data["nextCursor"].is_null() {
                    let next = data["nextCursor"].clone();
                    *pages += 1;
                    if *pages >= 16
                        || cursor.as_ref() == Some(&next)
                        || serde_json::to_vec(&next).map_or(true, |v| v.len() > 4096)
                    {
                        view.append("Detached recovery list limit reached.");
                        return;
                    }
                    *cursor = Some(next);
                } else {
                    view.append("No unrestored detached input found.");
                    return;
                }
            }
            RecoveryStep::Status { operation, verify } => {
                if data["operationId"] != json!(*operation) || data["disposition"] != "detached" {
                    view.append("Input is not confirmed detached. The draft was preserved.");
                    return;
                }
                let Some(ids) = data["submissionIds"]
                    .as_array()
                    .filter(|v| !v.is_empty() && v.len() <= 128)
                else {
                    view.append("Invalid detached input inventory.");
                    return;
                };
                let ids: Option<Vec<Uuid>> = ids
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .and_then(|s| Uuid::parse_str(s).ok())
                            .filter(|id| !id.is_nil())
                    })
                    .collect();
                let Some(ids) = ids else {
                    view.append("Invalid detached input inventory.");
                    return;
                };
                if ids.iter().copied().collect::<HashSet<_>>().len() != ids.len() {
                    view.append("Invalid detached input inventory.");
                    return;
                }
                if *verify {
                    // The same inventory must still be detached at the final check.
                    if recovery.inventory != ids {
                        view.append("Detached input inventory changed.");
                        return;
                    }
                    let operation = *operation;
                    let mut text = recovery.texts.join(DRAFT_SEPARATOR);
                    let recovered_text_len = text.len();
                    if !text.is_empty() && !view.editor.text.is_empty() {
                        text.push_str(DRAFT_SEPARATOR);
                    }
                    text.push_str(&view.editor.text);
                    let images = recovery.images.iter().chain(&view.draft_images);
                    // The placeholder UUID occupies the same bytes as a new request ID.
                    if !self
                        .encode_draft_request(&text, images, Uuid::nil(), false)
                        .is_ok_and(|encoded| encoded.len() < MAX_RPC_REQUEST_BYTES)
                    {
                        view.append(
                            "The recovered draft would exceed the 4 MiB RPC limit. The current draft was preserved.",
                        );
                        if recovery.fetched.len() > 1 {
                            view.append(&format!(
                                "Use /recover-deferred {operation} <submissionId> to restore one input at a time."
                            ));
                        } else {
                            view.append(
                                "Shorten the current draft or remove an attachment before retrying.",
                            );
                        }
                        return;
                    }
                    let mut draft = view.draft_message(&text[..recovered_text_len]);
                    draft.images = recovery.images;
                    self.restore_draft(view, draft, DraftOrigin::default());
                    self.recovered_submissions.extend(recovery.fetched);
                    if recovery
                        .inventory
                        .iter()
                        .all(|id| self.recovered_submissions.contains(id))
                    {
                        self.recovered_operations.insert(operation);
                    }
                    view.append("Restored detached input. Press Enter to send the draft.");
                    return;
                }
                recovery.inventory = ids.clone();
                if recovery.selected.is_none() && ids.len() > 1 {
                    view.append(&format!(
                        "Detached submissions for {}: {}",
                        operation,
                        ids.iter()
                            .map(Uuid::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    ));
                }
                let ids: Vec<_> = ids
                    .into_iter()
                    .filter(|id| {
                        !self.recovered_submissions.contains(id)
                            && recovery.selected.is_none_or(|selected| selected == *id)
                    })
                    .collect();
                if ids.is_empty() {
                    if recovery.selected.is_none()
                        && recovery
                            .inventory
                            .iter()
                            .all(|id| self.recovered_submissions.contains(id))
                    {
                        self.recovered_operations.insert(*operation);
                        if recovery.discover && self.recovered_operations.len() < 1024 {
                            recovery.step = RecoveryStep::List {
                                cursor: None,
                                pages: 0,
                            };
                            self.recovery = Some(recovery);
                            return;
                        }
                    }
                    view.append(
                        "The requested detached input was not found or was already restored.",
                    );
                    return;
                }
                recovery.step = RecoveryStep::Input {
                    operation: *operation,
                    ids,
                    index: 0,
                };
            }
            RecoveryStep::Input {
                operation,
                ids,
                index,
            } => {
                if data["operationId"] != json!(*operation)
                    || data["submissionId"] != json!(ids[*index])
                {
                    view.append("Detached input identity mismatch.");
                    return;
                }
                let payload = &data["payload"];
                let mut text = Vec::new();
                let blocks = match payload["type"].as_str() {
                    Some("text") => {
                        if let Some(content) = payload["content"].as_str() {
                            text.push(content.to_owned());
                            Vec::new()
                        } else {
                            view.append("Invalid detached input.");
                            return;
                        }
                    }
                    Some("blocks") => match payload["blocks"].as_array() {
                        Some(blocks) => blocks.clone(),
                        None => {
                            view.append("Invalid detached input.");
                            return;
                        }
                    },
                    _ => {
                        view.append(&format!("Original input {} is unavailable. Use /recover-deferred {} <submissionId> for another input.", ids[*index], operation));
                        return;
                    }
                };
                for block in blocks {
                    match block["type"].as_str() {
                        Some("text") => {
                            if let Some(value) = block["text"].as_str() {
                                text.push(value.to_owned());
                            } else {
                                view.append("Invalid detached text.");
                                return;
                            }
                        }
                        Some("image") => {
                            match serde_json::from_value::<pi_rs::ImageContent>(block.clone()) {
                                Ok(image) if image.validate().is_ok() => {
                                    recovery.images.push(image)
                                }
                                _ => {
                                    view.append("Invalid detached image.");
                                    return;
                                }
                            }
                        }
                        _ => {
                            view.append("Unsupported detached input block.");
                            return;
                        }
                    }
                }
                recovery.bytes +=
                    serde_json::to_vec(payload).map_or(MAX_DEFERRED_DRAFT_BYTES + 1, |v| v.len());
                if recovery.bytes > MAX_DEFERRED_DRAFT_BYTES {
                    view.append(&format!("Detached input exceeds the recovery limit. Use /recover-deferred {} <submissionId>.", operation));
                    return;
                }
                recovery.fetched.push(ids[*index]);
                recovery.texts.push(text.join("\n"));
                *index += 1;
                if *index == ids.len() {
                    recovery.step = RecoveryStep::Status {
                        operation: *operation,
                        verify: true,
                    };
                }
            }
        }
        self.recovery = Some(recovery);
    }

    fn poll_deferred_status(
        &mut self,
        now: Instant,
        send: impl FnOnce(Value) -> Result<()>,
    ) -> Result<()> {
        let Some((&operation, query)) = self
            .deferred_status_queries
            .iter_mut()
            .find(|(_, query)| now >= query.next)
        else {
            return Ok(());
        };
        let request = Uuid::new_v4();
        send(json!({"type":"durable_get_deferred_compaction_status",
            "id":request,"operationId":operation}))?;
        query.request = Some(request);
        query.next = now + query.delay;
        query.delay = (query.delay * 2).min(Duration::from_secs(30));
        Ok(())
    }

    fn receive_deferred_status(&mut self, view: &mut View, response: &Value) {
        let Some(request) = response["id"]
            .as_str()
            .and_then(|id| Uuid::parse_str(id).ok())
        else {
            return;
        };
        let Some((&operation, query)) = self
            .deferred_status_queries
            .iter_mut()
            .find(|(_, query)| query.request == Some(request))
        else {
            return;
        };
        query.request = None;
        if response["success"] == true
            && self.settle_deferred_drafts(view, operation, &response["data"])
        {
            self.deferred_status_queries.remove(&operation);
        }
    }

    fn settle_deferred_drafts(&mut self, view: &mut View, operation: Uuid, status: &Value) -> bool {
        if !self
            .deferred_drafts
            .iter()
            .any(|draft| draft.operation == operation)
        {
            return true;
        }
        let ids = deferred_submission_ids(status);
        let disposition = status["disposition"].as_str();
        let Some(ids) = ids.filter(|_| {
            status["operationId"] == json!(operation)
                && matches!(disposition, Some("activated" | "detached"))
        }) else {
            return false;
        };

        let mut recovered = Vec::new();
        for draft in self
            .deferred_drafts
            .extract_if(.., |draft| draft.operation == operation)
        {
            if disposition == Some("detached") || !ids.contains(&draft.submission) {
                self.deferred_prompt_history.remove(&draft.submission);
                self.recovered_submissions.insert(draft.submission);
                recovered.push(draft);
            }
        }
        if !recovered.is_empty() {
            self.compaction_notice(view, "Restored deferred input to the draft.");
        }
        self.restore_deferred_drafts(view, recovered);
        true
    }

    fn clear_foreground_context(&mut self, view: &mut View) {
        self.foreground_children.clear();
        self.foreground_list_request = None;
        if self.foreground_choices.take().is_some() {
            view.picker = None;
        }
        if let Some(viewer) = self.foreground_viewer.take() {
            view.dialogs.retain(|dialog| dialog.id != viewer.dialog);
        }
    }

    fn choose_foreground(&mut self, view: &mut View) -> Value {
        self.tree = None;
        self.tree_request = None;
        let children = self.foreground_children.clone();
        let mut items = vec![Item {
            label: "main".into(),
            selection: Selection::Checkout(0),
        }];
        items.extend(
            children
                .iter()
                .enumerate()
                .map(|(index, &child)| foreground_choice_item(index, child)),
        );
        view.picker = Some(Picker::new("Conversations", items));
        self.foreground_choices = Some(children);
        let id = Uuid::new_v4();
        self.foreground_list_request = Some(id);
        json!({"type":"list_foreground_subagents","id":id})
    }

    fn receive_foreground_list(&mut self, view: &mut View, id: Option<Uuid>, event: &Value) {
        if id.is_none() || id != self.foreground_list_request {
            return;
        }
        let (Some(choices), Some(picker)) = (&mut self.foreground_choices, &mut view.picker) else {
            return;
        };
        if event["success"] != true {
            self.foreground_list_request = None;
            picker.show_feedback(Err(event["error"]
                .as_str()
                .unwrap_or("Saved subagent conversations unavailable")
                .into()));
            return;
        }
        if self.session_id.is_none()
            || event["data"]["sessionId"].as_str() != self.session_id.as_deref()
        {
            return;
        }
        self.foreground_list_request = None;
        let start = choices.len();
        let mut seen: HashSet<_> = choices.iter().copied().collect();
        choices.extend(
            event["data"]["conversationIds"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(entry_id)
                .filter(|child| seen.insert(*child)),
        );
        picker.append_items(
            choices[start..]
                .iter()
                .enumerate()
                .map(|(index, &child)| foreground_choice_item(start + index, child))
                .collect(),
        );
    }

    fn pick_foreground(&mut self, view: &mut View, key: Option<KeyEvent>, keys: &Keys) -> bool {
        let Some(choices) = self.foreground_choices.as_ref() else {
            return false;
        };
        let Some(picker) = view.picker.as_mut() else {
            return false;
        };
        let input = match key {
            Some(key) => picker.input(key, keys),
            None => picker.activate_mouse_selection(keys),
        };
        match input {
            Input::Cancel | Input::Select(Selection::Checkout(0)) => {
                view.picker = None;
                self.foreground_choices = None;
                self.foreground_list_request = None;
            }
            Input::Select(Selection::Checkout(row)) => {
                if let Some(&child) = choices.get((row - 1) as usize) {
                    view.picker = None;
                    self.foreground_choices = None;
                    self.foreground_list_request = None;
                    self.open_foreground_view(view, child);
                }
            }
            _ => {}
        }
        true
    }

    fn open_foreground_view(&mut self, view: &mut View, child: Uuid) {
        let dialog = Uuid::new_v4();
        let mut overlay = crate::ui::dialog::Dialog::new(
            dialog,
            pi_rs::UiRequest::Custom {
                title: format!("Subagent {child}"),
                lines: vec![],
                actions: vec![],
                timeout: None,
            },
        );
        overlay.refresh_transcript(vec![foreground_line("Loading conversation", "muted")]);
        view.dialogs.push_front(overlay);
        self.foreground_viewer = Some(ForegroundViewer {
            child,
            dialog,
            request: None,
            last_refresh: None,
            stopped: false,
            images: Vec::new(),
        });
    }

    fn foreground_input(&mut self, view: &mut View, key: KeyEvent, keys: &Keys) -> bool {
        let Some(viewer) = &self.foreground_viewer else {
            return false;
        };
        if let Some(dialog) = view
            .dialog_mut()
            .filter(|dialog| dialog.id == viewer.dialog)
            && dialog.input(key, keys).is_some()
        {
            view.dialogs.pop_front();
            self.foreground_viewer = None;
        }
        true
    }

    fn refresh_foreground_view(&mut self, send: impl FnOnce(Value) -> Result<()>) -> Result<()> {
        let Some(viewer) = self.foreground_viewer.as_mut() else {
            return Ok(());
        };
        let final_refresh = !self.foreground_children.contains(&viewer.child);
        if viewer.stopped
            || viewer.request.is_some()
            || viewer
                .last_refresh
                .is_some_and(|at| at.elapsed() < FOREGROUND_REFRESH)
        {
            return Ok(());
        }
        let id = Uuid::new_v4();
        send(json!({"type": "get_foreground_subagent", "conversationId": viewer.child, "id": id}))?;
        viewer.request = Some((id, final_refresh));
        viewer.last_refresh = Some(Instant::now());
        Ok(())
    }

    fn receive_foreground_view(&mut self, view: &mut View, id: Option<Uuid>, event: &Value) {
        let Some(viewer) = self.foreground_viewer.as_mut() else {
            return;
        };
        let Some((request, final_refresh)) = viewer.request else {
            return;
        };
        if id != Some(request) {
            return;
        }
        viewer.request = None;
        viewer.stopped = final_refresh && event["data"]["isRunning"] != true;
        let Some(dialog) = view
            .dialog_mut()
            .filter(|dialog| dialog.id == viewer.dialog)
        else {
            return;
        };
        if event["success"] == true
            && entry_id(&event["data"]["conversationId"]) == Some(viewer.child)
        {
            dialog.refresh_transcript(foreground_transcript(&event["data"], &mut viewer.images));
        } else {
            viewer.stopped = true;
            dialog.set_error(
                event["error"]
                    .as_str()
                    .unwrap_or("Subagent view unavailable")
                    .into(),
            );
        }
    }

    fn submit(
        &mut self,
        view: &mut View,
        follow_up: bool,
        send: impl FnOnce(&[u8]) -> Result<()>,
    ) -> Result<()> {
        if view.clipboard.is_some() || self.navigation_pending {
            return Ok(());
        }
        let text = &view.editor.text;
        if text.trim().is_empty() && view.draft_images.is_empty() {
            return Ok(());
        }
        let compaction = self.compaction_busy();
        let deferred = self.deferred_compaction_operation;
        if compaction && deferred.is_none() {
            if self.deferred_compaction_capability && self.compaction_request.is_some() {
                view.append("Waiting for the compaction acknowledgement before queuing input.");
                return Ok(());
            }
            if !follow_up {
                view.append("Compaction is in progress. Use follow-up to queue a message.");
                return Ok(());
            }
        }
        let id = Uuid::new_v4();
        let encoded = self.encode_draft_request(text, view.draft_images.iter(), id, follow_up)?;
        if encoded.len() >= MAX_RPC_REQUEST_BYTES {
            view.append("Durable request exceeds 4 MiB.");
            show_oversized_draft_edit_hint(view);
            return Ok(());
        }
        if deferred.is_some()
            && self
                .deferred_drafts
                .iter()
                .map(|draft| draft.size)
                .sum::<usize>()
                + encoded.len()
                > MAX_DEFERRED_DRAFT_BYTES
        {
            view.append("Deferred drafts exceed 16 MiB. Wait for compaction to finish.");
            return Ok(());
        }
        send(&encoded)?;
        let input = view.draft_message(text);
        let origin = self.take_submitted_origin(view);
        self.deferred_restorations = DeferredRestorations::default();
        if let Some(operation) = deferred {
            self.deferred_drafts.push(DeferredDraft {
                operation,
                submission: id,
                order: self.next_deferred_order,
                size: encoded.len(),
                acknowledged: false,
                follow_up,
                message: input,
                origin,
            });
            self.next_deferred_order += 1;
        } else {
            self.submissions.insert(id, (input, origin));
        }
        Ok(())
    }

    fn take_submitted_origin(&mut self, view: &mut View) -> DraftOrigin {
        self.draft_image_origins.truncate(view.draft_images.len());
        let origin = DraftOrigin {
            text: view.editor.session_bound_ranges().to_vec(),
            images: std::mem::take(&mut self.draft_image_origins),
        };
        // The pending submission owns the draft once the request has been sent.
        // Undo starts with an empty editor even before the RPC response arrives.
        view.editor.take();
        if origin.has_withdrawn_content() {
            view.editor.forget_sent_withdrawal();
        } else {
            view.editor.clear_undo_history();
        }
        view.history_index = None;
        view.draft_images.clear();
        origin
    }

    fn restore_withdrawn_draft(&mut self, view: &mut View, draft: pi_rs::QueuedMessage) {
        let origin = DraftOrigin::withdrawn(&draft);
        self.restore_draft(view, draft, origin);
    }

    fn restore_draft(
        &mut self,
        view: &mut View,
        mut draft: pi_rs::QueuedMessage,
        mut origin: DraftOrigin,
    ) {
        let text = &mut draft.input.content;
        if text.is_empty() && draft.images.is_empty() {
            return;
        }
        if !text.is_empty() {
            if !view.editor.text.is_empty() {
                let start = text.len();
                let bound_separator = covers_text(&origin.text, start)
                    || covers_text(view.editor.session_bound_ranges(), view.editor.text.len());
                text.push_str(DRAFT_SEPARATOR);
                if bound_separator {
                    origin.text.push(start..text.len());
                }
            }
            view.editor.prepend_draft(text, &origin.text);
        }
        // A rejected or recovered input is part of the next draft's undo baseline.
        view.editor.clear_undo_history();
        prepend_draft_images(
            view,
            &mut self.draft_image_origins,
            draft.images,
            origin.images,
        );
    }

    fn encode_draft_request<'a>(
        &self,
        text: &str,
        images: impl Iterator<Item = &'a pi_rs::ImageContent>,
        id: Uuid,
        follow_up: bool,
    ) -> serde_json::Result<Vec<u8>> {
        let compaction = self.compaction_busy();
        let deferred = self.deferred_compaction_operation;
        let images: Vec<_> = images
            .map(|image| json!({"type":"image", "mimeType":image.mime_type, "data":image.data}))
            .collect();
        let mut request = json!({"type": if compaction { "follow_up" } else { "prompt" },
            "id":id, "message":text, "images":images});
        if let Some(operation) = deferred {
            request["type"] = json!("durable_defer_compaction_input");
            request["operationId"] = json!(operation);
            request["submissionId"] = json!(id);
        }
        if self.busy() && (!compaction || deferred.is_some()) {
            request["streamingBehavior"] = json!(if follow_up { "followUp" } else { "steer" });
        }
        serde_json::to_vec(&request)
    }

    fn request_tree(&mut self, worker: &mut Companion, action: TreeAction) -> Result<()> {
        if self.tree_request.is_none() && !self.navigation_pending {
            let id = Uuid::new_v4();
            worker.send(json!({"type":"get_entries","id":id}))?;
            self.tree_request = Some(id);
            self.tree_action = action;
        }
        Ok(())
    }

    fn show_tree(&mut self, view: &mut View, args: &Cli, response: &Value, focus: Option<u64>) {
        let filter = TreeFilter::parse(args.settings.string("treeFilterMode").unwrap_or("default"));
        let result = if response["success"] == true {
            TerminalTree::from_rpc(&response["data"], filter)
        } else {
            Err(Error::Config(
                response["error"]
                    .as_str()
                    .unwrap_or("Session tree unavailable")
                    .into(),
            ))
        };
        match result {
            Ok(Some((mut picker, tree))) => {
                picker.title = match self.tree_action {
                    TreeAction::Checkout => "Session tree",
                    TreeAction::Fork => "Session tree (Enter to fork)",
                }
                .into();
                self.tree = Some(tree);
                if let (Some(focus), Some(old_picker)) = (focus, view.picker.as_mut()) {
                    old_picker.refresh_tree(picker, focus);
                } else {
                    view.picker = Some(picker);
                }
            }
            Ok(None) => view.append("No entries in session"),
            Err(error) => {
                if let Some(picker) = view.picker.as_mut() {
                    picker.show_feedback(Err(error.to_string()));
                } else {
                    view.append(&error.to_string());
                }
            }
        }
    }

    fn pick_tree(
        &mut self,
        view: &mut View,
        args: &Cli,
        key: Option<KeyEvent>,
        keys: &Keys,
        mut send: impl FnMut(Value) -> Result<()>,
    ) -> Result<bool> {
        let Some(tree) = &self.tree else {
            return Ok(false);
        };
        let Some(mut picker) = view.picker.take() else {
            return Ok(false);
        };
        if self.navigation_pending {
            if self.summary_pending
                && key.is_some_and(|key| keys.action(key, true) == Some("app.interrupt"))
            {
                send(json!({"type":"abort"}))?;
                self.summary_pending = false;
            }
            view.picker = Some(picker);
            return Ok(true);
        }
        let input = match key {
            Some(key) => picker.input(key, keys),
            None => picker.activate_mouse_selection(keys),
        };
        match input {
            Input::Cancel => {
                if let Some(original) = self.tree_before_summary.take() {
                    view.picker = Some(original);
                    return Ok(true);
                }
                self.tree = None;
                return Ok(true);
            }
            Input::Select(Selection::Checkout(record)) => {
                if let Some(row) = tree.row(record) {
                    if matches!(self.tree_action, TreeAction::Checkout)
                        && Some(row.id) == tree.leaf
                        && !row.is_user_input
                    {
                        // The picker can outlive the turn that produced its snapshot.
                        let request = Uuid::new_v4();
                        send(json!({"type":"get_entries","id":request,"since":row.id}))?;
                        self.tree_leaf_check = Some((request, row.id, record));
                        self.navigation_pending = true;
                    } else if self.busy() {
                        picker.show_feedback(Err(
                            "Wait for the current turn before changing the session position".into(),
                        ));
                    } else if matches!(self.tree_action, TreeAction::Fork)
                        && view.clipboard.is_some()
                    {
                        picker.show_feedback(Err(
                            "Wait for the clipboard read to finish before forking.".into(),
                        ));
                    } else if matches!(self.tree_action, TreeAction::Checkout)
                        && args.settings.value()["branchSummary"]["skipPrompt"] != true
                    {
                        view.picker = Some(tree_summary_picker(record));
                        self.tree_before_summary = Some(picker);
                        return Ok(true);
                    } else {
                        self.navigate(row.id, false, None, args, &mut send)?;
                    }
                }
            }
            Input::Select(
                Selection::CheckoutWithoutSummary(record) | Selection::CheckoutWithSummary(record),
            ) => {
                let summarize = matches!(input, Input::Select(Selection::CheckoutWithSummary(_)));
                if let Some(row) = tree.row(record) {
                    self.navigate(row.id, summarize, None, args, &mut send)?;
                }
                view.picker = self.tree_before_summary.take();
                if self.summary_pending
                    && let Some(picker) = &mut view.picker
                {
                    picker.show_feedback(Ok("Summarizing branch".into()));
                }
                return Ok(true);
            }
            Input::Select(Selection::EditBranchSummary(record)) => {
                view.local_editor = Some((
                    LocalEditor::BranchSummary(record),
                    crate::ui::dialog::Dialog::new(
                        Uuid::new_v4(),
                        pi_rs::UiRequest::Editor {
                            title: "Custom summarization instructions".into(),
                            initial_value: None,
                            timeout: None,
                        },
                    ),
                ));
                return Ok(true);
            }
            Input::CopyTreeRecord(record) => {
                if let Some(row) = tree.row(record) {
                    picker.show_feedback(
                        sessions::copy_text(&row.text)
                            .map(|()| "Copied entry".into())
                            .map_err(|error| error.to_string()),
                    );
                }
            }
            Input::SetTreeLabel(record, label) => {
                if let Some(row) = tree.row(record) {
                    let request = Uuid::new_v4();
                    send(json!({
                        "type":"set_session_label","target":row.id,"label":label,"id":request
                    }))?;
                    picker.track_tree_label(request, record);
                }
            }
            _ => {}
        }
        view.picker = Some(picker);
        Ok(true)
    }

    fn navigate(
        &mut self,
        entry: Uuid,
        summarize: bool,
        instructions: Option<String>,
        args: &Cli,
        send: impl FnOnce(Value) -> Result<()>,
    ) -> Result<()> {
        let command = match self.tree_action {
            TreeAction::Checkout => "navigate_entry",
            TreeAction::Fork => "fork_at_entry",
        };
        send(json!({
            "type":command, "entryId":entry, "summarize":summarize,
            "instructions":instructions, "reserve_tokens":branch_summary_reserve(args),
        }))?;
        self.navigation_pending = true;
        self.summary_pending = summarize;
        Ok(())
    }

    fn confirm_tree_pick(
        &mut self,
        view: &mut View,
        args: &Cli,
        response: &Value,
        send: impl FnOnce(Value) -> Result<()>,
    ) -> Result<bool> {
        let Some((request, selected, record)) = self.tree_leaf_check else {
            return Ok(false);
        };
        if response["type"] != "response"
            || response["command"] != "get_entries"
            || entry_id(&response["id"]) != Some(request)
        {
            return Ok(false);
        }
        self.tree_leaf_check = None;
        self.navigation_pending = false;
        if response["success"] != true {
            if let Some(picker) = view.picker.as_mut() {
                picker.show_feedback(Err(response["error"]
                    .as_str()
                    .unwrap_or("Session tree unavailable")
                    .into()));
            }
        } else if entry_id(&response["data"]["leafId"]) == Some(selected) {
            self.tree = None;
            view.picker = None;
            view.append("Already at this point");
        } else if self.busy() {
            if let Some(picker) = view.picker.as_mut() {
                picker.show_feedback(Err(
                    "Wait for the current turn before changing the session position".into(),
                ));
            }
        } else if args.settings.value()["branchSummary"]["skipPrompt"] != true {
            self.tree_before_summary = view.picker.take();
            view.picker = Some(tree_summary_picker(record));
        } else {
            self.navigate(selected, false, None, args, send)?;
        }
        Ok(true)
    }
}

fn foreground_choice_item(index: usize, child: Uuid) -> Item {
    Item {
        label: format!("Subagent {child}"),
        selection: Selection::Checkout(index as u64 + 1),
    }
}

fn foreground_line(text: &str, color: &'static str) -> TranscriptLine {
    TranscriptLine::Text {
        text: text.into(),
        color,
    }
}

fn foreground_image_line(
    block: &Value,
    previous: &[ForegroundImage],
    images: &mut Vec<ForegroundImage>,
) -> TranscriptLine {
    let digest = Sha256::new()
        .chain_update(block["mimeType"].as_str().unwrap_or_default())
        .chain_update([0])
        .chain_update(block["data"].as_str().unwrap_or_default())
        .finalize()
        .into();
    // Keep the same placement identity while the companion republishes a snapshot.
    let attachment = previous
        .get(images.len())
        .filter(|image| image.digest == digest)
        .map(|image| image.attachment.clone())
        .or_else(|| tool_result_image(block));
    let Some(attachment) = attachment else {
        return foreground_line("[image unavailable]", "toolOutput");
    };
    images.push(ForegroundImage {
        digest,
        attachment: attachment.clone(),
    });
    TranscriptLine::Image {
        attachment,
        placeholder: tool_image_placeholder(block),
    }
}

fn foreground_block_lines(
    blocks: &[Value],
    color: &'static str,
    previous_images: &[ForegroundImage],
    images: &mut Vec<ForegroundImage>,
    lines: &mut Vec<TranscriptLine>,
) {
    for block in blocks {
        match block["type"].as_str() {
            Some("image") => lines.push(foreground_image_line(block, previous_images, images)),
            Some("text") => {
                if let Some(text) = block["text"].as_str() {
                    foreground_text_lines(text, color, lines);
                }
            }
            _ => {}
        }
    }
}

fn foreground_text_lines(text: &str, color: &'static str, lines: &mut Vec<TranscriptLine>) {
    let cleaned;
    let text = if color == "toolOutput" {
        cleaned = crate::ui::render::strip_shell_ansi(text);
        cleaned.as_str()
    } else {
        text
    };
    lines.extend(text.lines().map(|line| foreground_line(line, color)));
}

fn foreground_content_lines(
    message: &Value,
    color: &'static str,
    previous_images: &[ForegroundImage],
    images: &mut Vec<ForegroundImage>,
) -> Vec<TranscriptLine> {
    let mut lines = Vec::new();
    let blocks = message["contentBlocks"].as_array();
    let content = message["content"].as_str().unwrap_or_default();
    let is_structured = message["is_structured"].as_bool();
    let projection = if color != "toolOutput" {
        None
    } else if let Some(blocks) = blocks {
        pi_rs::project_bound_tool_output_images(blocks, is_structured)
    } else {
        pi_rs::project_tool_output_images(content, is_structured)
    };
    if let Some(projected) = projection {
        foreground_block_lines(
            &projected.blocks,
            color,
            previous_images,
            images,
            &mut lines,
        );
        if let Some(blocks) = blocks {
            foreground_block_lines(&blocks[1..], color, previous_images, images, &mut lines);
        }
    } else if let Some(blocks) = blocks {
        foreground_block_lines(blocks, color, previous_images, images, &mut lines);
    } else {
        foreground_text_lines(content, color, &mut lines);
        if message["role"] == "user_with_images"
            && let Some(native_images) = message["images"].as_array()
        {
            for image in native_images {
                lines.push(foreground_image_line(image, previous_images, images));
            }
        }
    }
    lines
}

fn foreground_call_title(call: &Value, name: &str) -> String {
    let arguments = call["arguments"]
        .as_str()
        .and_then(|text| serde_json::from_str::<Value>(text).ok());
    let detail = arguments.as_ref().and_then(|args| {
        args.get("path")
            .or_else(|| args.get("command"))
            .or_else(|| args.get("pattern"))
            .and_then(Value::as_str)
    });
    match detail.filter(|detail| !detail.is_empty()) {
        Some(detail) => format!(
            "Tool · {name} {}",
            crate::ui::render::strip_shell_ansi(detail)
        ),
        None => format!("Tool · {name}"),
    }
}

fn foreground_transcript(data: &Value, images: &mut Vec<ForegroundImage>) -> Vec<TranscriptLine> {
    let previous_images = std::mem::take(images);
    let mut groups: Vec<Vec<TranscriptLine>> = Vec::new();
    let mut pending: HashMap<&str, VecDeque<usize>> = HashMap::new();
    for message in data["messages"].as_array().into_iter().flatten() {
        let (label, color) = match message["role"].as_str() {
            Some("user" | "user_with_images") => ("User", "userMessageText"),
            Some("assistant") => ("Assistant", "text"),
            Some("tool") => ("Tool", "toolOutput"),
            _ => continue,
        };
        let mut content = foreground_content_lines(message, color, &previous_images, images);
        let call_group = message["call_id"]
            .as_str()
            .filter(|_| label == "Tool")
            .and_then(|id| pending.get_mut(id))
            .and_then(VecDeque::pop_front);
        if let Some(index) = call_group {
            groups[index].append(&mut content);
        } else if label == "Tool" && content.is_empty() {
            groups.push(vec![foreground_line("Tool · no output", "toolTitle")]);
        } else if !content.is_empty() {
            let mut group = vec![foreground_line(label, "muted")];
            group.append(&mut content);
            groups.push(group);
        }
        if label == "Assistant" {
            for call in message["calls"].as_array().into_iter().flatten() {
                let Some(name) = call["name"].as_str().filter(|name| !name.is_empty()) else {
                    continue;
                };
                if let Some(id) = call["id"].as_str() {
                    pending.entry(id).or_default().push_back(groups.len());
                }
                groups.push(vec![foreground_line(
                    &foreground_call_title(call, name),
                    "toolTitle",
                )]);
            }
        }
    }
    if let Some(text) = data
        .pointer("/live/partial/text")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
    {
        let mut group = vec![foreground_line("Assistant", "muted")];
        foreground_text_lines(text, "text", &mut group);
        groups.push(group);
    }
    let tool_partial = &data["toolProgress"]["partial"];
    let tool_output = tool_partial["text"]
        .as_str()
        .filter(|text| !text.is_empty())
        .map_or_else(|| message_text(tool_partial), str::to_owned);
    let active_group = data["activeToolCallId"]
        .as_str()
        .and_then(|id| pending.get(id))
        .and_then(|indices| indices.front().copied());
    if let Some(index) = active_group {
        let group = &mut groups[index];
        if let TranscriptLine::Text { text, .. } = &mut group[0] {
            text.push_str(" (running)");
        }
        foreground_text_lines(&tool_output, "toolOutput", group);
    } else {
        let mut group = Vec::new();
        if let Some(name) = data["activeTool"].as_str().filter(|name| !name.is_empty()) {
            group.push(foreground_line(
                &format!("Tool · {name} (running)"),
                "toolTitle",
            ));
        } else if data["toolProgress"]["state"] == "running" {
            group.push(foreground_line("Tool running", "muted"));
        } else if !tool_output.is_empty() {
            group.push(foreground_line("Tool", "muted"));
        }
        foreground_text_lines(&tool_output, "toolOutput", &mut group);
        groups.push(group);
    }
    let mut lines: Vec<_> = groups.into_iter().flatten().collect();
    if lines.is_empty() {
        lines.push(foreground_line("Waiting for output", "muted"));
    }
    lines
}

fn entry_id(value: &Value) -> Option<Uuid> {
    Uuid::parse_str(value.as_str()?).ok()
}

fn restore_messages(view: &mut View, session_id: Option<&str>, data: &Value) {
    if let Some(messages) = data["messages"].as_array() {
        view.lines.clear();
        append_session_reference(view, session_id);
        for message in messages {
            append_message(view, message, true);
        }
    }
}

struct TerminalTree {
    rows: Vec<TreeRow>,
    leaf: Option<Uuid>,
}

struct TreeRow {
    id: Uuid,
    text: String,
    is_user_input: bool,
}

impl TerminalTree {
    fn row(&self, record: u64) -> Option<&TreeRow> {
        self.rows.get(usize::try_from(record.checked_sub(1)?).ok()?)
    }

    fn from_rpc(data: &Value, filter: TreeFilter) -> Result<Option<(Picker, Self)>> {
        use session_tree::{tree_description, tree_preview};

        let invalid = || Error::Config("Invalid Durable session history".into());
        let entries = data["entries"].as_array().ok_or_else(invalid)?;
        if entries.is_empty() {
            return Ok(None);
        }
        let mut ids = BTreeMap::new();
        let mut rows = Vec::with_capacity(entries.len());
        let mut parents = BTreeMap::new();
        let mut labels = BTreeMap::new();
        let mut timestamps = BTreeMap::new();
        let mut descriptions = BTreeMap::new();
        let mut items = Vec::with_capacity(entries.len());
        for entry in entries {
            let id = entry_id(&entry["id"]).ok_or_else(invalid)?;
            let record = rows.len() as u64 + 1;
            let parent = entry_id(&entry["parentId"]).and_then(|id| ids.get(&id).copied());
            if ids.insert(id, record).is_some() {
                return Err(invalid());
            }
            let message = &entry["message"];
            let (kind, heading, role, text) = match entry["type"].as_str() {
                Some("message") => {
                    let (kind, heading, role) = match message["role"].as_str() {
                        Some("user") => (TreeEntryKind::User, "user: ", "accent"),
                        Some("assistant") => (TreeEntryKind::Message, "assistant: ", "success"),
                        Some("toolResult") => (TreeEntryKind::Tool, "[tool]: ", "muted"),
                        _ => (TreeEntryKind::Message, "[system]: ", "dim"),
                    };
                    (kind, heading.to_owned(), role, message_text(message))
                }
                Some("compaction") => (
                    TreeEntryKind::Message,
                    "[compaction]: ".into(),
                    "borderAccent",
                    entry["summary"].as_str().unwrap_or_default().to_owned(),
                ),
                Some("branch_summary") => (
                    TreeEntryKind::Message,
                    "[branch summary]: ".into(),
                    "borderAccent",
                    entry["summary"].as_str().unwrap_or_default().to_owned(),
                ),
                Some("session_info") => (
                    TreeEntryKind::Bookkeeping,
                    "[title]: ".into(),
                    "dim",
                    entry["name"].as_str().unwrap_or_default().to_owned(),
                ),
                Some("label") => {
                    let value = entry["label"].as_str();
                    if let Some(target) =
                        entry_id(&entry["targetId"]).and_then(|id| ids.get(&id).copied())
                    {
                        if let Some(label) = value {
                            labels.insert(target, label.to_owned());
                            if let Some(timestamp) = entry["timestamp"].as_str() {
                                timestamps.insert(target, timestamp.to_owned());
                            }
                        } else {
                            labels.remove(&target);
                            timestamps.remove(&target);
                        }
                    }
                    (
                        TreeEntryKind::Bookkeeping,
                        "[label]: ".into(),
                        "dim",
                        value.unwrap_or_default().to_owned(),
                    )
                }
                Some("custom") => (
                    TreeEntryKind::Bookkeeping,
                    format!(
                        "[custom: {}]: ",
                        entry["customType"].as_str().unwrap_or_default()
                    ),
                    "dim",
                    entry.get("data").map(Value::to_string).unwrap_or_default(),
                ),
                _ => (
                    TreeEntryKind::Bookkeeping,
                    "[entry]".into(),
                    "dim",
                    String::new(),
                ),
            };
            let description = tree_description(heading, role, tree_preview(&text, 200));
            items.push(Item {
                label: format!("{id} {}{}", description.heading, description.body),
                selection: Selection::Checkout(record),
            });
            parents.insert(record, (parent, kind));
            descriptions.insert(record, description);
            rows.push(TreeRow {
                id,
                text,
                is_user_input: kind == TreeEntryKind::User,
            });
        }
        let leaf = entry_id(&data["leafId"]);
        let head = leaf
            .and_then(|id| ids.get(&id).copied())
            .unwrap_or_default();
        let mut picker = Picker::tree(items, parents, labels, head, filter);
        picker.set_tree_descriptions(descriptions);
        picker.set_label_timestamps(timestamps);
        Ok(Some((picker, Self { rows, leaf })))
    }
}

fn supports_detached_recovery(capability: &Value) -> bool {
    capability["version"] == 1
        && capability["detachedRecovery"] == true
        && capability["statusQuery"] == true
}

fn deferred_submission_ids(data: &Value) -> Option<HashSet<Uuid>> {
    let ids = data["submissionIds"].as_array()?;
    ids.iter()
        .map(|id| id.as_str().and_then(|id| Uuid::parse_str(id).ok()))
        .collect::<Option<HashSet<_>>>()
        .filter(|unique| unique.len() == ids.len())
}

fn append_session_reference(view: &mut View, session_id: Option<&str>) {
    if let Some(session) = session_id {
        let label = match view.session_name.as_deref() {
            Some(name) if name != session => format!("Durable session ID {session} · {name}"),
            _ => format!("Durable session ID {session}"),
        };
        view.append(&label);
    }
}

fn message_text(message: &Value) -> String {
    message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "text")
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

fn append_message(view: &mut View, message: &Value, remember_in_history: bool) {
    let text = message_text(message);
    match message["role"].as_str() {
        Some("branchSummary") => view.append_entry(Entry::Summary {
            id: view.lines.len() as u64 + 1,
            kind: SummaryKind::Branch,
            text,
            expanded: None,
        }),
        Some("user") => {
            if remember_in_history {
                view.remember_prompt(&text);
            }
            view.append_entry(Entry::User(text.into()));
            let attachments = message_images(message);
            if !attachments.is_empty() {
                view.append(&format!("{} attached image(s)", attachments.len()));
                view.add_images(&attachments);
            }
        }
        Some("assistant") => {
            if !text.is_empty() {
                view.append_entry(Entry::Assistant(text.into()));
            }
            if let Some(invocations) = message["durableInvocations"].as_array() {
                for invocation in invocations {
                    show_tool(view, invocation, &Value::Null);
                }
            }
        }
        Some("toolResult") => {
            show_tool(
                view,
                &message["durableInvocation"],
                &message["durableOutcome"],
            );
        }
        _ => {}
    }
}

fn show_tool(view: &mut View, invocation: &Value, outcome: &Value) {
    let Ok(invocation) = serde_json::from_value::<pi_rs::Invocation>(invocation.clone()) else {
        return;
    };
    let operation = invocation.operation_id.to_string();
    if !view
        .lines
        .iter()
        .rev()
        .any(|row| matches!(row, Entry::Tool { id, .. } if id == &operation))
    {
        view.add_tool(&invocation, None);
    }
    if let Ok(outcome) = serde_json::from_value::<pi_rs::Outcome>(outcome.clone()) {
        view.finish_tool(&operation, &outcome, None);
    }
}

fn message_images(message: &Value) -> Vec<pi_rs::ImageContent> {
    message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "image")
        .filter_map(|block| serde_json::from_value(block.clone()).ok())
        .collect()
}

// Older companions returned the two text queues and an untagged block list
// in admission order. Only use a complete, one-to-one match. Equal texts
// have no other identity on the wire, so keep their blocks in arrival order.
fn legacy_queue_order<'a>(data: &Value, inputs: &'a [Value]) -> Option<Vec<&'a Value>> {
    let steering = data["steering"].as_array()?;
    let follow_up = data["followUp"].as_array()?;
    if steering.is_empty()
        || follow_up.is_empty()
        || steering.len().checked_add(follow_up.len())? != inputs.len()
        || inputs.iter().any(|input| input.get("inputMode").is_some())
    {
        return None;
    }
    let mut by_text = BTreeMap::<_, VecDeque<_>>::new();
    for input in inputs {
        let text = input["content"][0]["text"].as_str().unwrap_or_default();
        by_text.entry(text).or_default().push_back(input);
    }
    steering
        .iter()
        .chain(follow_up)
        .map(|text| by_text.get_mut(text.as_str()?)?.pop_front())
        .collect()
}

fn decode_withdrawal_draft(view: &View, inputs: &[Value]) -> Option<pi_rs::QueuedMessage> {
    let mut ids = HashSet::new();
    let mut parts = Vec::with_capacity(inputs.len());
    for input in inputs {
        let id = Uuid::parse_str(input["submissionId"].as_str()?).ok()?;
        if id.is_nil() || !ids.insert(id) {
            return None;
        }
        let mut images = Vec::new();
        let mut texts = Vec::new();
        for block in input["content"].as_array()? {
            match block["type"].as_str()? {
                "text" => texts.push(block["text"].as_str()?),
                "image" => images.push(serde_json::from_value::<pi_rs::ImageContent>(block.clone()).ok()?),
                _ => return None,
            }
        }
        let text = texts.join("\n");
        if text.trim().is_empty() && images.is_empty()
            || images.iter().any(|image| image.validate().is_err())
        {
            return None;
        }
        parts.push((input["followUp"].as_bool()?, text, images));
    }
    parts.sort_by_key(|(follow_up, ..)| *follow_up);
    let mut draft = view.draft_message("");
    draft.images.clear();
    let mut texts = Vec::new();
    for (_, text, images) in parts {
        if !text.is_empty() {
            texts.push(text);
        }
        draft.images.extend(images);
    }
    draft.input.content = texts.join(DRAFT_SEPARATOR);
    Some(draft)
}

fn queue_draft(data: &Value, deferred: Vec<DeferredDraft>) -> pi_rs::QueuedMessage {
    let mut draft = pi_rs::QueuedMessage {
        input: pi_rs::QueuedInput {
            id: Uuid::nil(),
            kind: pi_rs::InputKind::FollowUp,
            content: String::new(),
        },
        images: Vec::new(),
    };
    let mut parts = if let Some(inputs) = data["inputs"].as_array() {
        let inputs = legacy_queue_order(data, inputs).unwrap_or_else(|| {
            let mut inputs: Vec<_> = inputs.iter().collect();
            inputs.sort_by_key(|input| input["inputMode"] == "followUp");
            inputs
        });
        inputs
            .into_iter()
            .map(|input| {
                (
                    input["inputMode"] == "followUp",
                    message_text(input),
                    message_images(input),
                )
            })
            .collect::<Vec<_>>()
    } else {
        [("steering", false), ("followUp", true)]
            .into_iter()
            .flat_map(|(key, follow_up)| {
                data[key]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(move |text| (follow_up, text.to_owned(), Vec::new()))
            })
            .collect()
    };
    if !deferred.is_empty() {
        // Scoped replies tag ordinary inputs. Within each mode, they precede
        // the locally held originals from the compaction queue.
        parts.extend(deferred.into_iter().map(|draft| {
            (
                draft.follow_up,
                draft.message.input.content,
                draft.message.images,
            )
        }));
        parts.sort_by_key(|(follow_up, _, _)| *follow_up);
    }
    let mut text = Vec::new();
    for (_, content, images) in parts {
        draft.images.extend(images);
        if !content.trim().is_empty() {
            text.push(content);
        }
    }
    draft.input.content = text.join(DRAFT_SEPARATOR);
    draft
}

fn show_oversized_draft_edit_hint(view: &mut View) {
    if !view.editor.text.is_empty() {
        view.append("Shorten the draft text before sending.");
    }
    if !view.draft_images.is_empty() {
        view.append(
            "With the text field empty, Backspace (or the configured backward-delete key) removes the last image.",
        );
    }
}

fn covers_text(ranges: &[Range<usize>], len: usize) -> bool {
    len != 0 && ranges.iter().map(|range| range.len()).sum::<usize>() == len
}

fn mark_separator_origin(editor: &mut Editor, offset: usize, len: usize) {
    if len != 0 {
        editor.mark_session_bound(offset, std::slice::from_ref(&(0..len)));
    }
}

fn prepend_draft_images(
    view: &mut View,
    current_origins: &mut Vec<bool>,
    mut images: Vec<pi_rs::ImageContent>,
    mut origins: Vec<bool>,
) {
    origins.resize(images.len(), false);
    current_origins.truncate(view.draft_images.len());
    origins.append(current_origins);
    images.append(&mut view.draft_images);
    view.draft_images = images;
    *current_origins = origins;
}

#[cfg(any(unix, windows))]
fn apply_color_snapshot(
    snapshot: Option<crate::ui::terminal_color_batch::ColorSnapshot>,
    args: &Cli,
    view: &mut View,
    theme: &mut Theme,
) -> bool {
    let Some(snapshot) = snapshot else {
        return false;
    };
    let (changed, redraw) = apply_terminal_color_snapshot(snapshot, theme);
    if changed {
        refresh_terminal_theme_selection(args, view, theme);
    }
    changed || redraw
}

#[cfg(any(unix, windows))]
fn terminal_color_reply(
    event: InputEvent,
    colors: &mut ColorQueries,
    args: &Cli,
    view: &mut View,
    theme: &mut Theme,
    output: &mut dyn Write,
) -> Result<bool> {
    let end_of_batch = matches!(event, InputEvent::PrimaryDeviceAttributes);
    let snapshot = match event {
        InputEvent::PrimaryDeviceAttributes => colors.receive_color_marker(output)?,
        InputEvent::TerminalColorInvalid { target } => {
            colors.record_invalid_color(target, output)?
        }
        InputEvent::TerminalPalette {
            index,
            red,
            green,
            blue,
        } => colors.record_color(index, [red, green, blue], output)?,
        InputEvent::TerminalColor {
            foreground,
            red,
            green,
            blue,
        } => colors.record_color(if foreground { 16 } else { 17 }, [red, green, blue], output)?,
        _ => return Ok(false),
    };
    let mut dirty = apply_color_snapshot(snapshot, args, view, theme);
    if end_of_batch && !colors.color_requery && colors.color_queries.is_empty() {
        dirty |= finish_initial_terminal_colors(theme);
    } else {
        dirty |= settle_complete_colors(colors, theme);
    }
    Ok(dirty)
}

fn durable_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
}

fn viewport_action(keys: &Keys, key: KeyEvent, mode: Option<TuiMode>) -> Option<&'static str> {
    (mode != Some(TuiMode::Regular))
        .then(|| keys.viewport_action(key))
        .flatten()
}

fn copy_selection_if_requested(
    view: &mut View,
    args: &Cli,
    keys: &Keys,
    key: KeyEvent,
    copy: impl FnOnce(&mut View, &str),
) -> bool {
    if let Some(text) = view.keyboard_selection_text(args, keys, key) {
        copy(view, &text);
        true
    } else {
        false
    }
}

fn prepare_view(args: &mut Cli) -> Result<View> {
    args.theme_paths = crate::resources::Resources::load(args)?.themes;
    Ok(View {
        graphics: Renderer::new(args.settings.terminal_image_override()),
        ..View::default()
    })
}

fn finish_terminal(view: &mut View, mode: Option<TuiMode>) -> Result<()> {
    if mode == Some(TuiMode::Regular) {
        view.finish_regular()?;
    }
    Ok(())
}

fn poll_theme(watcher: &mut ThemeWatcher, theme: &mut Theme, view: &mut View) -> bool {
    match watcher.poll(theme) {
        Ok(changed) => changed,
        Err(error) => {
            view.append(&format!("Theme reload: {error}"));
            true
        }
    }
}

/// The argument of a `command` draft, which may be empty.
fn slash_argument<'a>(draft: &'a str, command: &str) -> Option<&'a str> {
    let rest = draft.trim().strip_prefix(command)?;
    (rest.is_empty() || rest.starts_with(char::is_whitespace)).then(|| rest.trim())
}

fn model_command(draft: &str) -> Option<&str> {
    slash_argument(draft, "/model")
}

/// Show the model and provider the companion reports for the conversation.
fn adopt_model(args: &mut Cli, model: &Value) {
    if let Some(id) = model["id"].as_str() {
        args.model = id.to_owned();
    }
    if let Some(id) = model["provider"].as_str()
        && id != args.provider.id()
    {
        args.provider = args
            .model_profiles
            .provider(id)
            .unwrap_or_else(|| Provider::Custom {
                id: id.into(),
                adapter: crate::providers::Adapter::OpenAiResponses,
            });
    }
}

/// What ends one view of a conversation.
enum Leave {
    Exit,
    /// Start a conversation with the current model.
    New { provider: String, model: String },
    /// Choose a saved conversation; `current` stays if none is chosen.
    Resume { current: String },
}

pub(crate) fn run(executable: &Path, options: &[OsString]) -> Result<()> {
    if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
        return Err(Error::Config(
            "the Durable terminal interface requires a terminal".into(),
        ));
    }
    let mut options = options.to_vec();
    loop {
        match run_conversation(executable, &options)? {
            Leave::Exit => return Ok(()),
            Leave::New { provider, model } => {
                options = reopened(
                    &options,
                    ["--provider".into(), provider.into(), "--model".into(), model.into()],
                );
            }
            Leave::Resume { current } => {
                let listing = reopened(&options, ["--resume".into()]);
                let chosen = pick_conversation(executable, &listing)?.unwrap_or(current);
                options = reopened(&options, ["--conversation".into(), chosen.into()]);
            }
        }
    }
}

/// `options` with their choice of conversation and model replaced by `choice`.
fn reopened(options: &[OsString], choice: impl IntoIterator<Item = OsString>) -> Vec<OsString> {
    const VALUED: [&str; 4] = ["--conversation", "--session-id", "--model", "--provider"];
    const SWITCHES: [&str; 4] = ["--continue", "-c", "--resume", "-r"];
    let mut kept = Vec::new();
    let mut arguments = options.iter();
    while let Some(argument) = arguments.next() {
        let text = argument.to_string_lossy();
        if VALUED.contains(&text.as_ref()) {
            arguments.next();
        } else if !SWITCHES.contains(&text.as_ref())
            && !VALUED
                .iter()
                .any(|name| text.strip_prefix(name).is_some_and(|rest| rest.starts_with('=')))
        {
            kept.push(argument.clone());
        }
    }
    kept.extend(choice);
    kept
}

/// Run the companion's `--resume` list on this terminal. The companion's other
/// pipes belong to the interface, so it asks before the interface starts.
pub(crate) fn pick_conversation(executable: &Path, options: &[OsString]) -> Result<Option<String>> {
    let chosen = Command::new(executable)
        .args(options)
        .arg("--print-selected-conversation")
        .stdin(Stdio::inherit())
        .stderr(Stdio::inherit())
        .output()?;
    let id = String::from_utf8_lossy(&chosen.stdout).trim().to_owned();
    Ok((chosen.status.success() && !id.is_empty()).then_some(id))
}

fn run_conversation(executable: &Path, options: &[OsString]) -> Result<Leave> {
    // Each conversation has its own database unless one was named.
    let named_database = options.iter().any(|argument| {
        let argument = argument.to_string_lossy();
        argument == "--db" || argument.starts_with("--db=")
    });
    let mut args = Cli::try_parse_from(["pi", "--no-session"])
        .map_err(|error| Error::Config(error.to_string()))?;
    args.workspace = std::env::current_dir()?;
    args.provider = Provider::Custom {
        id: "openai".into(),
        adapter: crate::providers::Adapter::OpenAiResponses,
    };
    args.settings = crate::config::Settings::load(&args.workspace, false)?;
    args.tui_mode = if args.settings.string("tuiMode") == Some("regular") {
        Some(TuiMode::Regular)
    } else {
        Some(TuiMode::Fullscreen)
    };
    let runtime = durable_runtime()?;
    let _runtime_guard = runtime.enter();
    let mut worker = Companion::spawn(executable, options)?;
    worker.send(json!({"type":"get_state"}))?;
    worker.send(json!({"type":"get_messages"}))?;
    let mut view = prepare_view(&mut args)?;
    let deferred_compaction_opt_in = options
        .iter()
        .take_while(|arg| *arg != "--")
        .any(|arg| arg == "--resume-deferred-compaction-inputs");
    view.durable_queue.dequeue_blocked = deferred_compaction_opt_in;
    let mut conversation = Conversation {
        awaiting_history: true,
        deferred_compaction_opt_in,
        ..Default::default()
    };
    #[cfg(any(unix, windows))]
    let _pending_colors = crate::ui::theme::PendingTerminalColors::new();
    let mut theme = load_resolved_theme(
        args.theme_setting().unwrap_or("system"),
        &args.theme_paths,
        &args.workspace,
        false,
    )
    .unwrap_or_else(|_| Theme::system());
    let (mut keys, keybindings_warning) = Keys::load_with_warning()?;
    keys.enable_durable_agents_binding();
    if let Some(warning) = keybindings_warning {
        view.append(&format!("Warning: {warning}"));
        conversation.keybindings_warning = Some(warning);
    }
    let mut watcher = ThemeWatcher::new(&theme);
    let mut terminal = Terminal::enter(
        args.tui_mode,
        view.graphics.cleanup(),
        #[cfg(any(unix, windows))]
        None,
        #[cfg(any(unix, windows))]
        follows_terminal_appearance(args.theme_setting()),
    )?;
    let mut input = Reader::new()?;
    if view.graphics.enabled() {
        images::query_cell_size()?;
    }
    // Draw the first regular frame with the resolved palette. Repainting an
    // already committed provisional frame would clear the terminal scrollback.
    #[cfg(any(unix, windows))]
    let wait_for_initial_colors = args.tui_mode == Some(TuiMode::Regular)
        && terminal.colors.initial_started.is_some()
        && (theme.uses_terminal_colors() || follows_terminal_appearance(args.theme_setting()));
    #[cfg(not(any(unix, windows)))]
    let wait_for_initial_colors = false;
    let mut deferred_input = VecDeque::new();
    let mut dirty = true;
    let mut last_theme_check = Instant::now();
    let mut last_retry_seconds = None;
    let outcome = (|| -> Result<Leave> {
        loop {
            loop {
                match worker.events.try_recv() {
                    Ok(event) => {
                        let event = event?;
                        if !conversation.confirm_tree_pick(&mut view, &args, &event, |request| {
                            worker.send(request)
                        })? {
                            conversation.event(&mut view, &mut args, event);
                        }
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => {
                        let status = worker.child.wait()?;
                        return Err(Error::Config(format!(
                            "Durable companion exited ({status})"
                        )));
                    }
                }
                dirty = true;
            }
            view.durable_queue
                .refresh(Instant::now(), |request| worker.send(request))?;
            dirty |= view.expire_flash();
            conversation.poll_deferred_status(Instant::now(), |request| worker.send(request))?;
            dirty |= conversation.expire_recovery(&mut view, Instant::now());
            conversation.poll_recovery(|request| worker.send(request))?;
            conversation.refresh_foreground_view(|request| worker.send(request))?;
            dirty |= view.poll_clipboard();
            // The companion reports changes to the window, not each tick.
            let retry_seconds = view.durable_retry_seconds();
            dirty |= retry_seconds != last_retry_seconds;
            last_retry_seconds = retry_seconds;
            if last_theme_check.elapsed() >= Duration::from_millis(500) {
                dirty |= poll_theme(&mut watcher, &mut theme, &mut view);
                last_theme_check = Instant::now();
            }
            #[cfg(any(unix, windows))]
            {
                terminal.colors.poll_color_timeout()?;
                dirty |= apply_color_snapshot(
                    terminal.colors.timeout_color_batch(Instant::now()),
                    &args,
                    &mut view,
                    &mut theme,
                );
                dirty |= expire_initial_terminal_colors(&terminal.colors, &mut theme);
            }
            terminal.update_progress(args.settings.terminal_progress() && conversation.busy())?;
            let waiting_for_first_frame =
                wait_for_initial_colors && crate::ui::theme::terminal_colors_pending();
            if !waiting_for_first_frame
                && (dirty || wait_for_initial_colors && !view.regular.started)
            {
                view.draw(&args, &theme, conversation.busy(), &keys)?;
            }
            if !waiting_for_first_frame {
                conversation.acknowledge_withdrawal_draft(|request| worker.send(request))?;
            }
            let event = if !waiting_for_first_frame && !deferred_input.is_empty() {
                deferred_input.pop_front()
            } else {
                input.next(Duration::from_millis(32))?
            };
            dirty = true;
            match event {
                Some(event @ InputEvent::Event(_)) if waiting_for_first_frame => {
                    deferred_input.push_back(event);
                }
                Some(InputEvent::Event(Event::Key(key))) if key.kind != KeyEventKind::Release => {
                    if conversation.foreground_input(&mut view, key, &keys)
                        || conversation.pick_foreground(&mut view, Some(key), &keys)
                    {
                        continue;
                    }
                    if let Some((LocalEditor::BranchSummary(record), mut dialog)) =
                        view.local_editor.take()
                    {
                        match dialog.input(key, &keys) {
                            Some(pi_rs::UiResponse::Text(text)) => {
                                if let Some(row) =
                                    conversation.tree.as_ref().and_then(|tree| tree.row(record))
                                {
                                    conversation.navigate(
                                        row.id,
                                        true,
                                        Some(text),
                                        &args,
                                        |request| worker.send(request),
                                    )?;
                                }
                                view.picker = conversation.tree_before_summary.take();
                                if let Some(picker) = &mut view.picker {
                                    picker.show_feedback(Ok("Summarizing branch".into()));
                                }
                            }
                            Some(_) => view.picker = Some(tree_summary_picker(record)),
                            None => {
                                view.local_editor =
                                    Some((LocalEditor::BranchSummary(record), dialog))
                            }
                        }
                        continue;
                    }
                    if key.code == KeyCode::Esc && conversation.tree_request.take().is_some() {
                        continue;
                    }
                    if conversation.pick_tree(&mut view, &args, Some(key), &keys, |request| {
                        worker.send(request)
                    })? {
                        continue;
                    }
                    if let Some(action) = viewport_action(&keys, key, args.tui_mode) {
                        view.viewport.navigate(action);
                        view.scrollbar_activity = Some(Instant::now());
                        continue;
                    }
                    if copy_selection_if_requested(&mut view, &args, &keys, key, |view, text| {
                        conversation.copy_selection(view, text)
                    }) {
                        continue;
                    }
                    view.mouse.clear();
                    let action = keys
                        .action(
                            key,
                            view.editor.text.is_empty() && view.draft_images.is_empty(),
                        )
                        .unwrap_or("");
                    if view.draft_editor_action(action, key)
                        || view.editor_vertical_action(action)
                    {
                        conversation
                            .draft_image_origins
                            .truncate(view.draft_images.len());
                        continue;
                    }
                    match action {
                        "app.exit" => return Ok(Leave::Exit),
                        "app.message.copy" => conversation.request_copy(&mut worker, true)?,
                        "app.clear" => {
                            conversation.draft_image_origins.clear();
                            view.editor.take();
                            view.draft_images.clear();
                        }
                        "app.tools.expand" => view.set_expand_tools(!view.expand_tools),
                        "app.session.tree" => {
                            conversation.request_tree(&mut worker, TreeAction::Checkout)?
                        }
                        "app.session.fork" => {
                            conversation.request_tree(&mut worker, TreeAction::Fork)?
                        }
                        "app.session.agents" => {
                            worker.send(conversation.choose_foreground(&mut view))?
                        }
                        "app.clipboard.pasteImage" => view.paste_clipboard(&args),
                        "app.message.dequeue" => {
                            conversation.dequeue(&mut view, |request| worker.send(request))?;
                        }
                        "app.interrupt" if conversation.busy() => {
                            conversation.interrupt(&mut view, |request| worker.send(request))?;
                        }
                        "tui.input.submit" if view.editor.continued_line() => {}
                        "tui.input.submit"
                            if view.editor.text.trim() == "/copy"
                                && view.draft_images.is_empty() =>
                        {
                            view.editor.take();
                            conversation.request_copy(&mut worker, false)?;
                        }
                        "tui.input.submit"
                            if matches!(view.editor.text.trim(), "/tree" | "/fork")
                                && view.draft_images.is_empty() =>
                        {
                            let action = if view.editor.take().trim() == "/fork" {
                                TreeAction::Fork
                            } else {
                                TreeAction::Checkout
                            };
                            conversation.request_tree(&mut worker, action)?;
                        }
                        "tui.input.submit"
                            if view.editor.text.trim() == "/agents"
                                && view.draft_images.is_empty() =>
                        {
                            view.editor.take();
                            worker.send(conversation.choose_foreground(&mut view))?;
                        }
                        "tui.input.submit"
                            if matches!(view.editor.text.trim(), "/new" | "/resume")
                                && view.draft_images.is_empty() =>
                        {
                            match conversation.session_id.clone() {
                                _ if named_database => view.append(
                                    "This terminal was started with --db, which holds its own conversations.",
                                ),
                                Some(current) if !conversation.busy() => {
                                    return Ok(if view.editor.take().trim() == "/new" {
                                        Leave::New {
                                            provider: args.provider.id().to_owned(),
                                            model: args.model.clone(),
                                        }
                                    } else {
                                        Leave::Resume { current }
                                    });
                                }
                                _ => view.append("Wait for the current operation to finish."),
                            }
                        }
                        "tui.input.submit"
                            if slash_argument(&view.editor.text, "/name").is_some()
                                && view.draft_images.is_empty() =>
                        {
                            let name = view.editor.take();
                            match slash_argument(&name, "/name").unwrap_or_default() {
                                "" => view.append(&match &view.session_name {
                                    Some(name) => format!("Session name: {name}"),
                                    None => "Usage: /name <name>".into(),
                                }),
                                name => {
                                    worker.send(json!({
                                        "type":"set_session_name", "id":Uuid::new_v4(), "name":name
                                    }))?;
                                    view.session_name = Some(pi_rs::sanitize_session_name(name));
                                    view.append(&format!("Session name: {name}"));
                                }
                            }
                        }
                        "tui.input.submit"
                            if model_command(&view.editor.text).is_some()
                                && view.draft_images.is_empty() =>
                        {
                            conversation.change_model(&mut view, &args, |request| {
                                worker.send(request)
                            })?;
                        }
                        "tui.input.submit" | "app.message.followUp"
                            if matches!(
                                autocomplete::slash_submission(&view.editor.text),
                                Some(("/mcp", _))
                            ) =>
                        {
                            view.append(
                                "MCP management is unavailable in Durable mode. Use /mcp in the coding agent TUI.",
                            );
                        }
                        "tui.input.submit" | "app.message.followUp" => {
                            if action == "tui.input.submit"
                                && deferred_compaction_opt_in
                                && (conversation.start_withdrawal_recovery(&mut view, |request| {
                                    worker.send(request)
                                })? || conversation.start_recovery(&mut view))
                            {
                                continue;
                            }
                            if action == "tui.input.submit"
                                && conversation.submit_compaction(&mut view, &args, |request| {
                                    worker.send_json(request)
                                })?
                            {
                                continue;
                            }
                            conversation.submit(
                                &mut view,
                                action == "app.message.followUp",
                                |request| worker.send_json(request),
                            )?;
                        }
                        _ => {
                            if let KeyCode::Char(character) = key.code
                                && !key.modifiers.intersects(
                                    KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER,
                                )
                            {
                                view.editor.type_character(character);
                            }
                        }
                    }
                }
                Some(InputEvent::Event(Event::Mouse(mouse)))
                    if args.tui_mode != Some(TuiMode::Regular) && view.picker.is_some() =>
                {
                    let picker = view.picker.as_mut().expect("checked above");
                    if usize::from(mouse.column) < view.fullscreen_width
                        && let Some(row) =
                            usize::from(mouse.row).checked_sub(view.fullscreen_header_rows)
                    {
                        if matches!(picker.mouse(mouse.kind, row), MouseInput::Activate)
                            && !conversation.pick_foreground(&mut view, None, &keys)
                        {
                            conversation.pick_tree(&mut view, &args, None, &keys, |request| {
                                worker.send(request)
                            })?;
                        }
                    } else {
                        picker.clear_mouse_press();
                    }
                }
                Some(InputEvent::Event(Event::Mouse(mouse)))
                    if args.tui_mode != Some(TuiMode::Regular) =>
                {
                    dirty = view.fullscreen_mouse_with_copy(mouse, &args, |view, text| {
                        conversation.copy_selection(view, text)
                    });
                }
                Some(InputEvent::Event(Event::Paste(text))) => {
                    if conversation.foreground_viewer.is_some() {
                        continue;
                    }
                    if let Some((_, dialog)) = &mut view.local_editor {
                        dialog.paste(&text);
                    } else if let Some(picker) = &mut view.picker {
                        picker.paste(&text);
                    } else {
                        view.paste_editor_text(&text);
                    }
                }
                Some(InputEvent::Event(Event::Resize(_, _))) => {
                    view.mouse.clear();
                    if view.graphics.enabled() {
                        images::query_cell_size()?;
                    }
                    finish_terminal(&mut view, args.tui_mode)?;
                }
                #[cfg(any(unix, windows))]
                Some(InputEvent::CellSize { width, height }) => {
                    images::set_cell_dimensions(width, height);
                }
                #[cfg(unix)]
                Some(InputEvent::KeyboardEnhancementFlags(_)) => {
                    terminal.keyboard_reply(true)?;
                }
                #[cfg(any(unix, windows))]
                Some(
                    event @ (InputEvent::PrimaryDeviceAttributes
                    | InputEvent::TerminalColorInvalid { .. }
                    | InputEvent::TerminalPalette { .. }
                    | InputEvent::TerminalColor { .. }),
                ) => {
                    #[cfg(unix)]
                    let keyboard_marker = matches!(event, InputEvent::PrimaryDeviceAttributes);
                    dirty = terminal_color_reply(
                        event,
                        &mut terminal.colors,
                        &args,
                        &mut view,
                        &mut theme,
                        &mut std::io::stdout(),
                    )?;
                    #[cfg(unix)]
                    if keyboard_marker {
                        terminal.keyboard_reply(false)?;
                    }
                }
                #[cfg(any(unix, windows))]
                Some(InputEvent::Appearance { dark }) if terminal.appearance_notifications => {
                    let (changed, _) = handle_terminal_appearance(
                        &mut terminal.colors,
                        &mut theme,
                        dark,
                        &mut std::io::stdout(),
                    )?;
                    if changed {
                        refresh_terminal_theme_selection(&args, &mut view, &mut theme);
                    }
                }
                _ => dirty = false,
            }
        }
    })();
    let finish = finish_terminal(&mut view, args.tui_mode);
    outcome.and_then(|leave| finish.map(|()| leave))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn fork_regular_pty_preserves_scrollback() {
        use std::io::Read;
        use std::os::fd::{FromRawFd, RawFd};
        use std::os::unix::fs::PermissionsExt;

        const CHILD: &str = "PI_FORK_REGULAR_PTY_CHILD";
        if let Some(companion) = std::env::var_os(CHILD) {
            let _ = run(Path::new(&companion), &[]);
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("companion.py");
        std::fs::write(&script, r##"#!/usr/bin/env python3
import json,sys,time,os
from pathlib import Path
gate=Path(os.environ["PI_FORK_GATE"])
for line in sys.stdin:
    req=json.loads(line)
    if req['type']=='get_state':
        print(json.dumps({'type':'response','command':'get_state','success':True,'data':{'sessionId':'old-session','isStreaming':False}}),flush=True)
    if req['type']=='get_messages':
        def msg(text):
            content=[{'type':'text','text':text}]
            if text=='first-fork-history': content.append({'type':'image','mimeType':'image/png','data':'aW1hZ2U='})
            return {'role':'user','content':content}
        def send(session, texts):
            print(json.dumps({'type':'response','command':'fork_at_entry','success':True,'data':{'sessionId':session,'messages':[msg(t) for t in texts]}}),flush=True)
        print(json.dumps({'type':'message_start','message':msg('old-unique-history'),'durableUserEventSequence':1}),flush=True)
        time.sleep(.2)
        print(json.dumps({'type':'response','command':'get_messages','success':True,'data':{'messages':[msg('common-ancestor'),msg('old-unique-history')],'durableUserEventWatermark':1,'durableAssistantEventWatermark':0}}),flush=True)
        print(json.dumps({'type':'message_start','message':msg('startup-late'),'durableUserEventSequence':2}),flush=True)
        while not (gate/'first').exists(): time.sleep(.01)
        print(json.dumps({'type':'response','command':'get_state','success':True,'data':{'sessionId':'GATE-ONE','isStreaming':False}}),flush=True)
        time.sleep(.3)
        send('fork-one',['common-ancestor','first-fork-history'])
        time.sleep(.3)
        print(json.dumps({'type':'message_end','message':{'role':'assistant','content':[{'type':'text','text':'late-answer'}]}}),flush=True)
        while not (gate/'second').exists(): time.sleep(.01)
        send('fork-two',['common-ancestor','second-fork-history'])
        time.sleep(10)
"##).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let system_theme = std::env::var_os("PI_FORK_TEST_SYSTEM_THEME").is_some();
        let fullscreen = std::env::var_os("PI_FORK_TEST_FULLSCREEN").is_some();
        let settings = json!({"tuiMode": if fullscreen { "fullscreen" } else { "regular" }, "theme": if system_theme { "system" } else { "dark" }, "terminal": {"images":false}});
        std::fs::write(dir.path().join("settings.json"), settings.to_string()).unwrap();
        let (mut master, mut slave): (RawFd, RawFd) = (-1, -1);
        let mut size = libc::winsize {
            ws_row: 30,
            ws_col: 100,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master,
                    &mut slave,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::addr_of_mut!(size),
                )
            },
            0
        );
        let mut master = unsafe { std::fs::File::from_raw_fd(master) };
        let slave = unsafe { std::fs::File::from_raw_fd(slave) };
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args([
            "--exact",
            "interactive::durable::tests::fork_regular_pty_preserves_scrollback",
            "--nocapture",
        ])
        .env(CHILD, &script)
        .env("PI_FORK_GATE", dir.path())
        .env("PI_RS_HOME", dir.path())
        .env("TERM", "xterm-256color")
        .stdin(Stdio::from(slave.try_clone().unwrap()))
        .stdout(Stdio::from(slave.try_clone().unwrap()))
        .stderr(Stdio::from(slave));
        struct ChildGuard(std::process::Child);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        let mut child = ChildGuard(cmd.spawn().unwrap());
        use std::os::fd::AsRawFd;
        unsafe {
            libc::fcntl(master.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK);
        }
        let mut output = Vec::new();
        {
            let mut wait_for = |needle: &[u8]| {
                let deadline = Instant::now() + Duration::from_secs(15);
                while Instant::now() < deadline {
                    let mut bytes = [0u8; 8192];
                    match master.read(&mut bytes) {
                        Ok(n) => output.extend_from_slice(&bytes[..n]),
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(20));
                        }
                        Err(e) => panic!("PTY read: {e}"),
                    }
                    if output.windows(needle.len()).any(|w| w == needle) {
                        return;
                    }
                }
                panic!("missing PTY output: {}", String::from_utf8_lossy(needle));
            };
            wait_for(b"startup-late");
            std::thread::sleep(Duration::from_secs(2));
            std::fs::write(dir.path().join("first"), b"go").unwrap();
            wait_for(b"late-answer");
            std::fs::write(dir.path().join("second"), b"go").unwrap();
            wait_for(b"second-fork-history");
        }
        let _ = child.0.kill();
        let _ = child.0.wait();
        let text = String::from_utf8_lossy(&output);
        let old = text
            .find("old-unique-history")
            .expect("old transcript not rendered");
        let first = text
            .find("first-fork-history")
            .expect("first fork not rendered");
        let second = text
            .find("second-fork-history")
            .expect("second fork not rendered");
        let late = text.find("late-answer").expect("late event not rendered");
        let startup_late = text
            .find("startup-late")
            .expect("startup late input not rendered");
        assert!(
            old < startup_late && startup_late < first && first < late && late < second,
            "{text}"
        );
        if !fullscreen && !system_theme {
            assert_eq!(
                text.matches("common-ancestor").count(),
                3,
                "ancestor must appear once per session: {text}"
            );
        }
        for value in [
            "old-unique-history",
            "startup-late",
            "first-fork-history",
            "late-answer",
            "second-fork-history",
            "1 attached image(s)",
        ] {
            if !(fullscreen || system_theme && value == "old-unique-history") {
                assert_eq!(text.matches(value).count(), 1, "duplicate {value}: {text}");
            }
        }
        let boundary = text.find("GATE-ONE").expect("fork gate not rendered");
        if fullscreen {
            assert!(text.contains("\x1b[?1049h"), "fullscreen was not entered");
        } else if system_theme {
            eprintln!(
                "system theme startup purge: {}",
                text[..boundary].contains("\x1b[3J")
            );
            assert!(
                !text[boundary..].contains("\x1b[3J"),
                "scrollback purged after fork gate: {text}"
            );
        } else {
            assert!(!text.contains("\x1b[3J"), "scrollback purged: {text}");
        }
    }

    #[test]
    fn fork_restarts_regular_commit_without_purging_scrollback() {
        let mut view = View::default();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut conversation = Conversation::default();
        view.append("old transcript");
        view.regular.started = true;
        view.regular.committed = view.lines.len();
        view.regular.committed_rows = 3;
        view.regular.max_rows = 8;
        let theme = Theme::parse(include_str!("../../assets/themes/dark.json"), None).unwrap();
        for session in ["first", "second"] {
            view.regular.live_prefix.push(Line::plain(
                "a streamed row already in the original session's scrollback",
                crossterm::style::Color::Reset,
            ));
            view.streaming = "Old *paragraph*\n\n\nNext *paragraph*\n\n\nTail".into();
            view.render_live_markdown(&args, &theme, 80, false);
            assert!(view.assistant_markdown_cache.borrow().retained_blocks() > 0);
            conversation.event(&mut view, &mut args, json!({
                "type":"response", "command":"fork_at_entry", "success":true,
                "data":{"sessionId":session,"messages":[{"role":"user","content":[{"type":"text","text":"fork prompt"}]}]}
            }));
            assert_eq!(view.regular.committed, 0);
            assert_eq!(view.regular.committed_rows, 0);
            assert!(view.regular.live_prefix.is_empty());
            assert_eq!(view.regular.max_rows, 0);
            assert!(!view.regular.redraw);
            assert_eq!(view.session_name.as_deref(), Some(session));
            assert!(view.streaming.is_empty());
            assert_eq!(view.assistant_markdown_cache.borrow().retained_blocks(), 0);
            view.regular.committed = view.lines.len();
            view.regular.committed_rows = 3;
            view.regular.max_rows = 8;
        }
    }

    #[test]
    fn explicit_recovery_rechecks_inventory_and_preserves_draft() {
        let mut c = Conversation {
            detached_recovery_capability: true,
            ..Default::default()
        };
        let mut view = View::default();
        let operation = Uuid::new_v4();
        let submission = Uuid::new_v4();
        view.editor
            .replace(format!("/recover-deferred {operation}"));
        assert!(c.start_recovery(&mut view));
        view.editor.replace("later".into());
        let mut first = Value::Null;
        c.poll_recovery(|value| {
            first = value;
            Ok(())
        })
        .unwrap();
        let status = |req: &Value, op: Uuid, state: &str| json!({"type":"response","id":req["id"], "command":"durable_get_deferred_compaction_status", "success":true, "data":{"operationId":op,"disposition":state,"submissionIds":[submission]}});
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut stale = status(&first, operation, "detached");
        stale["id"] = json!(Uuid::new_v4());
        c.event(&mut view, &mut args, stale);
        assert_eq!(view.editor.text, "later");
        c.event(&mut view, &mut args, status(&first, operation, "detached"));
        let mut item = Value::Null;
        c.poll_recovery(|value| {
            item = value;
            Ok(())
        })
        .unwrap();
        c.event(&mut view, &mut args, json!({"type":"response","id":item["id"],"command":"durable_get_detached_compaction_input","success":true,"data":{"operationId":operation,"submissionId":submission,"payload":{"type":"blocks","blocks":[{"type":"text","text":"restored"},{"type":"image","mimeType":"image/png","data":"aW1hZ2U="}]}}}));
        assert_eq!(view.editor.text, "later");
        let mut final_query = Value::Null;
        c.poll_recovery(|value| {
            final_query = value;
            Ok(())
        })
        .unwrap();
        c.event(
            &mut view,
            &mut args,
            status(&final_query, operation, "detached"),
        );
        assert_eq!(view.editor.text, "restored\n\nlater");
        assert_eq!(view.draft_images.len(), 1);
        c.event(
            &mut view,
            &mut args,
            status(&final_query, operation, "detached"),
        );
        assert_eq!(view.editor.text, "restored\n\nlater");
        assert!(view.editor.action("tui.editor.undo"));
        assert_eq!(view.editor.text, "restored\n\nlater");
        c.submit(&mut view, false, |bytes| {
            let sent: Value = serde_json::from_slice(bytes)?;
            assert_eq!(sent["message"], "restored\n\nlater");
            assert_eq!(sent["images"][0]["data"], "aW1hZ2U=");
            Ok(())
        })
        .unwrap();
        assert!(view.editor.action("tui.editor.undo"));
        assert!(view.editor.text.is_empty());
        view.editor
            .replace(format!("/recover-deferred {operation}"));
        assert!(c.start_recovery(&mut view));
        assert!(c.recovery.is_none());
    }

    #[test]
    fn oversized_detached_batch_leaves_each_submission_available_for_retry() {
        // Cover a large plain-text batch and a smaller batch whose quotes
        // only exceed the limit after JSON escaping.
        for content in ["x".repeat(900 * 1024), "\"".repeat(450 * 1024)] {
            let operation = Uuid::new_v4();
            let submissions: [Uuid; 5] = std::array::from_fn(|_| Uuid::new_v4());
            let mut c = Conversation {
                detached_recovery_capability: true,
                ..Default::default()
            };
            let mut view = View::default();
            let mut args = Cli::try_parse_from(["pi"]).unwrap();
            let mut reply = |c: &mut Conversation, view: &mut View, command: &str, data: Value| {
                let mut request = Value::Null;
                c.poll_recovery(|value| {
                    request = value;
                    Ok(())
                })
                .unwrap();
                assert_eq!(request["type"], command);
                c.event(
                    view,
                    &mut args,
                    json!({"type":"response","id":request["id"],"command":command,"success":true,"data":data}),
                );
                request
            };
            let status = json!({
                "operationId":operation,"disposition":"detached","submissionIds":submissions
            });
            let payload = |submission| json!({
                "operationId":operation,"submissionId":submission,
                "payload":{"type":"text","content":content}
            });

            view.editor.replace(format!("/recover-deferred {operation}"));
            assert!(c.start_recovery(&mut view));
            view.editor.replace("newer draft".into());
            view.draft_images.push(pi_rs::ImageContent {
                mime_type: "image/png".into(),
                data: "aW1hZ2U=".into(),
            });
            let read_status = "durable_get_deferred_compaction_status";
            let read_input = "durable_get_detached_compaction_input";
            reply(&mut c, &mut view, read_status, status.clone());
            for submission in submissions {
                let request = reply(&mut c, &mut view, read_input, payload(submission));
                assert_eq!(request["submissionId"], json!(submission));
            }
            reply(&mut c, &mut view, read_status, status.clone());
            assert_eq!(view.editor.text, "newer draft");
            assert_eq!(view.draft_images[0].data, "aW1hZ2U=");
            assert!(c.recovery.is_none());
            assert!(c.recovered_operations.is_empty());
            assert!(c.recovered_submissions.is_empty());

            let selected = submissions[2];
            view.editor
                .replace(format!("/recover-deferred {operation} {selected}"));
            assert!(c.start_recovery(&mut view));
            view.editor.replace("newer draft".into());
            reply(&mut c, &mut view, read_status, status.clone());
            let request = reply(&mut c, &mut view, read_input, payload(selected));
            assert_eq!(request["submissionId"], json!(selected));
            reply(&mut c, &mut view, read_status, status);
            assert_eq!(c.recovered_submissions, HashSet::from([selected]));
            assert!(!c.recovered_operations.contains(&operation));

            let mut sent = false;
            c.submit(&mut view, false, |encoded| {
                assert!(encoded.len() < MAX_RPC_REQUEST_BYTES);
                let request: Value = serde_json::from_slice(encoded).unwrap();
                assert_eq!(request["message"], format!("{content}\n\nnewer draft"));
                assert_eq!(request["images"][0]["data"], "aW1hZ2U=");
                sent = true;
                Ok(())
            })
            .unwrap();
            assert!(sent);
        }
    }

    #[test]
    fn recovery_skips_batch_already_restored_live() {
        let operation = Uuid::new_v4();
        let submission = Uuid::new_v4();
        let mut c = Conversation {
            detached_recovery_capability: true,
            ..Default::default()
        };
        c.recovered_submissions.insert(submission);
        let mut view = View::default();
        view.editor.replace("/recover-deferred".into());
        assert!(c.start_recovery(&mut view));
        let mut list = Value::Null;
        c.poll_recovery(|v| {
            list = v;
            Ok(())
        })
        .unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        c.event(&mut view, &mut args, json!({"type":"response","id":list["id"],"command":"durable_list_detached_compaction_batches","success":true,"data":{"operationIds":[operation],"nextCursor":null}}));
        let mut status = Value::Null;
        c.poll_recovery(|v| {
            status = v;
            Ok(())
        })
        .unwrap();
        c.event(&mut view, &mut args, json!({"type":"response","id":status["id"],"command":"durable_get_deferred_compaction_status","success":true,"data":{"operationId":operation,"disposition":"detached","submissionIds":[submission]}}));
        assert!(c.recovery.is_some());
        assert!(c.recovered_operations.contains(&operation));
        assert!(view.editor.text.is_empty());
    }

    #[test]
    fn selective_recovery_accepts_128_and_timeout_allows_retry() {
        let operation = Uuid::new_v4();
        let ids: Vec<_> = (0..128).map(|_| Uuid::new_v4()).collect();
        let chosen = ids[127];
        let mut c = Conversation {
            detached_recovery_capability: true,
            ..Default::default()
        };
        let mut view = View::default();
        view.editor
            .replace(format!("/recover-deferred {operation} {chosen}"));
        assert!(c.start_recovery(&mut view));
        let mut request = Value::Null;
        c.poll_recovery(|v| {
            request = v;
            Ok(())
        })
        .unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let response = |q: &Value| json!({"type":"response","id":q["id"],"command":"durable_get_deferred_compaction_status","success":true,"data":{"operationId":operation,"disposition":"detached","submissionIds":ids}});
        c.event(&mut view, &mut args, response(&request));
        let mut item = Value::Null;
        c.poll_recovery(|v| {
            item = v;
            Ok(())
        })
        .unwrap();
        assert_eq!(item["submissionId"], json!(chosen));
        c.event(&mut view, &mut args, json!({"type":"response","id":item["id"],"command":"durable_get_detached_compaction_input","success":true,"data":{"operationId":operation,"submissionId":chosen,"payload":{"type":"text","content":"one"}}}));
        let mut verify = Value::Null;
        c.poll_recovery(|v| {
            verify = v;
            Ok(())
        })
        .unwrap();
        c.event(&mut view, &mut args, response(&verify));
        assert_eq!(view.editor.text, "one");
        assert!(c.recovered_submissions.contains(&chosen));
        assert!(!c.recovered_operations.contains(&operation));
        view.editor
            .replace(format!("/recover-deferred {operation} {}", ids[0]));
        assert!(c.start_recovery(&mut view));
        c.poll_recovery(|_| Ok(())).unwrap();
        view.editor.replace("later".into());
        let deadline = c.recovery.as_ref().unwrap().deadline.unwrap();
        assert!(!c.expire_recovery(&mut view, deadline - Duration::from_millis(1)));
        assert!(c.expire_recovery(&mut view, deadline));
        assert!(!c.expire_recovery(&mut view, deadline));
        assert!(c.recovery.is_none());
        assert_eq!(view.editor.text, "later");
        view.editor
            .replace(format!("/recover-deferred {operation} {}", ids[0]));
        assert!(c.start_recovery(&mut view));
        assert!(c.recovery.is_some());
    }

    #[test]
    fn recovery_unavailable_payload_leaves_images_and_draft_untouched() {
        let operation = Uuid::new_v4();
        let submission = Uuid::new_v4();
        let mut c = Conversation {
            detached_recovery_capability: true,
            ..Default::default()
        };
        let mut view = View::default();
        view.editor
            .replace(format!("/recover-deferred {operation}"));
        assert!(c.start_recovery(&mut view));
        view.editor.replace("existing".into());
        view.draft_images.push(pi_rs::ImageContent {
            mime_type: "image/png".into(),
            data: "aW1hZ2U=".into(),
        });
        let mut status = Value::Null;
        c.poll_recovery(|v| {
            status = v;
            Ok(())
        })
        .unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        c.event(&mut view, &mut args, json!({"type":"response","id":status["id"],"command":"durable_get_deferred_compaction_status","success":true,"data":{"operationId":operation,"disposition":"detached","submissionIds":[submission]}}));
        let mut item = Value::Null;
        c.poll_recovery(|v| {
            item = v;
            Ok(())
        })
        .unwrap();
        c.event(&mut view, &mut args, json!({"type":"response","id":item["id"],"command":"durable_get_detached_compaction_input","success":true,"data":{"operationId":operation,"submissionId":submission,"payload":{"type":"original_unavailable"}}}));
        assert_eq!(view.editor.text, "existing");
        assert_eq!(view.draft_images.len(), 1);
        assert!(c.recovery.is_none());
    }

    #[test]
    fn recovery_passes_cursor_opaque_and_rejects_activated() {
        let prior = Uuid::new_v4();
        let operation = Uuid::new_v4();
        let mut c = Conversation {
            detached_recovery_capability: true,
            ..Default::default()
        };
        c.recovered_operations.insert(prior);
        let mut view = View::default();
        view.editor.replace("/recover-deferred".into());
        assert!(c.start_recovery(&mut view));
        view.editor.replace("draft stays".into());
        let mut first = Value::Null;
        c.poll_recovery(|v| {
            first = v;
            Ok(())
        })
        .unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let cursor = json!({"version": 7, "offset": 64});
        c.event(&mut view, &mut args, json!({"type":"response","id":first["id"],"command":"durable_list_detached_compaction_batches","success":true,"data":{"operationIds":[prior],"nextCursor":cursor}}));
        let mut next = Value::Null;
        c.poll_recovery(|v| {
            next = v;
            Ok(())
        })
        .unwrap();
        assert_eq!(next["cursor"], cursor);
        c.event(&mut view, &mut args, json!({"type":"response","id":next["id"],"command":"durable_list_detached_compaction_batches","success":true,"data":{"operationIds":[operation],"nextCursor":null}}));
        let mut status = Value::Null;
        c.poll_recovery(|v| {
            status = v;
            Ok(())
        })
        .unwrap();
        c.event(&mut view, &mut args, json!({"type":"response","id":status["id"],"command":"durable_get_deferred_compaction_status","success":true,"data":{"operationId":operation,"disposition":"activated","submissionIds":[Uuid::new_v4()]}}));
        assert_eq!(view.editor.text, "draft stays");
        assert!(c.recovery.is_none());
    }

    #[test]
    fn recovery_rechecks_old_companions_without_consuming_a_new_draft() {
        for success in [true, false] {
            let mut args = Cli::try_parse_from(["pi"]).unwrap();
            let mut view = View::default();
            let mut c = Conversation::default();
            view.editor.replace(format!("/recover-deferred {}", Uuid::new_v4()));
            assert!(c.start_recovery(&mut view));
            assert!(view.editor.text.is_empty());
            let mut request = Value::Null;
            c.poll_recovery(|value| {
                request = value;
                Ok(())
            })
            .unwrap();
            assert_eq!(request["type"], "get_state");
            assert!(!request["id"].is_null());
            view.editor.replace("typed during capability check".into());
            let mut reply = json!({
                "type":"response", "id":request["id"], "command":"get_state", "success":success,
            });
            if success {
                reply["data"] = json!({});
            } else {
                reply["error"] = json!("unsupported durable RPC command");
            }
            c.event(&mut view, &mut args, reply);
            assert!(c.recovery.is_none());
            assert!(!c.detached_recovery_capability);
            assert_eq!(view.editor.text, "typed during capability check");
            c.poll_recovery(|_| panic!("an old companion cannot recover detached inputs"))
                .unwrap();
        }
    }

    #[test]
    fn recovery_rejects_wrong_operation() {
        let operation = Uuid::new_v4();
        let mut view = View::default();
        let mut c = Conversation {
            detached_recovery_capability: true,
            ..Default::default()
        };
        view.editor.replace(format!("/recover-deferred {operation}"));
        assert!(c.start_recovery(&mut view));
        view.editor.replace("still here".into());
        let mut request = Value::Null;
        c.poll_recovery(|value| {
            request = value;
            Ok(())
        })
        .unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        c.event(&mut view, &mut args, json!({"type":"response","id":request["id"],"command":"durable_get_deferred_compaction_status","success":true,"data":{"operationId":Uuid::new_v4(),"disposition":"detached","submissionIds":[Uuid::new_v4()]}}));
        assert_eq!(view.editor.text, "still here");
        assert!(c.recovery.is_none());
    }

    #[test]
    fn deferred_status_retries_without_restarting_or_losing_an_image() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let operation = Uuid::new_v4();
        let submission = Uuid::new_v4();
        let mut view = View::default();
        let mut message = view.draft_message("pending draft");
        message.images.push(pi_rs::ImageContent {
            mime_type: "image/png".into(),
            data: "held image".into(),
        });
        view.editor.replace("later".into());
        let mut c = Conversation {
            compaction_operation: Some(operation),
            deferred_compaction_operation: Some(operation),
            deferred_drafts: vec![DeferredDraft {
                operation,
                submission,
                order: 0,
                size: 100,
                acknowledged: false,
                follow_up: false,
                message,
                origin: DraftOrigin::default(),
            }],
            ..Default::default()
        };
        c.event(&mut view, &mut args, json!({
            "type":"durable_compaction_end","operationId":operation,"error":"confirmation unavailable",
        }));
        assert!(!c.busy());
        assert_eq!(view.editor.text, "later");
        let now = Instant::now();
        let mut first = Value::Null;
        c.poll_deferred_status(now, |request| {
            first = request;
            Ok(())
        })
        .unwrap();
        assert_eq!(first["type"], "durable_get_deferred_compaction_status");
        assert_eq!(first["operationId"], json!(operation));
        let response = |request: &Value, disposition| {
            json!({
                "type":"response","command":"durable_get_deferred_compaction_status",
                "id":request["id"],"success":true,"data":{"operationId":operation,
                    "disposition":disposition,"submissionIds":[submission]},
            })
        };
        c.event(&mut view, &mut args, response(&first, "pending"));
        assert_eq!(view.editor.text, "later");
        assert!(view.draft_images.is_empty());
        c.poll_deferred_status(now, |_| panic!("must wait for backoff"))
            .unwrap();
        let mut second = Value::Null;
        let later = now + Duration::from_secs(1);
        c.poll_deferred_status(later, |request| {
            second = request;
            Ok(())
        })
        .unwrap();
        assert_ne!(first["id"], second["id"]);
        c.event(&mut view, &mut args, response(&first, "detached"));
        assert_eq!(view.editor.text, "later");
        c.event(&mut view, &mut args, response(&second, "detached"));
        assert_eq!(view.editor.text, "pending draft\n\nlater");
        assert_eq!(view.draft_images[0].data, "held image");
        c.poll_deferred_status(later + Duration::from_secs(60), |_| {
            panic!("resolved operation must stop polling")
        })
        .unwrap();
    }

    fn restoration_draft(order: u64, text: &str) -> DeferredDraft {
        DeferredDraft {
            operation: Uuid::nil(),
            submission: Uuid::new_v4(),
            order,
            size: 100,
            acknowledged: false,
            follow_up: false,
            message: View::default().draft_message(text),
            origin: DraftOrigin::default(),
        }
    }

    #[test]
    fn deferred_restoration_keeps_edits_attached_to_their_draft() {
        for (newer, edit, newer_edit) in [
            ("", " 修正版\n\n次の段落", ""),
            ("newer", " 修正版", ""),
            ("newer", " 修正版\n\n次の段落", ""),
            ("newer", "\n\n追記", ""),
            ("newer", " 修正版", "も編集"),
            ("newer\n\n下書きの次段落", "\n\n追記", "も編集"),
        ] {
            let mut view = View::default();
            let image = |label: &str| pi_rs::ImageContent {
                mime_type: "image/png".into(),
                data: label.into(),
            };
            let draft = |order, text: &str| {
                let mut draft = restoration_draft(order, text);
                draft.message.images.push(image(text));
                draft
            };
            view.draft_images.push(image("later"));
            let mut restorations = DeferredRestorations::default();
            let mut origins = Vec::new();
            view.editor.replace(newer.into());
            restorations.restore(&mut view, &mut origins, vec![draft(2, "B")]);
            view.editor.cursor = 1;
            view.editor.insert(edit);
            let edit_cursor = view.editor.cursor;
            if !newer_edit.is_empty() {
                view.editor.cursor = view.editor.text.len();
                view.editor.paste(newer_edit);
                view.editor.cursor = edit_cursor;
            }
            let tail = if newer.is_empty() {
                String::new()
            } else {
                format!("\n\n{newer}{newer_edit}")
            };
            restorations.restore(&mut view, &mut origins, vec![draft(1, "A")]);
            assert_eq!(view.editor.text, format!("A\n\nB{edit}{tail}"));
            assert_eq!(view.editor.cursor, "A\n\nB".len() + edit.len());
            view.editor.cursor = "A\n\nB ".len();
            restorations.restore(&mut view, &mut origins, vec![draft(3, "C")]);
            assert_eq!(view.editor.text, format!("A\n\nB{edit}\n\nC{tail}"));
            assert_eq!(view.editor.cursor, "A\n\nB ".len());
            assert_eq!(
                view.draft_images,
                [image("A"), image("B"), image("C"), image("later")]
            );
        }
    }

    #[test]
    fn deferred_restoration_keeps_pasted_text_and_the_later_draft_cursor() {
        let mut view = View::default();
        view.editor.replace("next".into());
        let mut restorations = DeferredRestorations::default();
        let mut origins = Vec::new();
        let draft = restoration_draft;
        restorations.restore(&mut view, &mut origins, vec![draft(2, "B")]);
        view.editor.cursor = 1;
        let paste = "\n\n重複する段落\n".repeat(12);
        view.editor.paste(&paste);
        view.editor.cursor = view.editor.text.len();
        view.editor.insert(" edit");
        view.editor.cursor -= "edit".len();

        restorations.restore(&mut view, &mut origins, vec![draft(3, "C"), draft(1, "A")]);
        assert_eq!(view.editor.text, format!("A\n\nB{paste}\n\nC\n\nnext edit"));
        assert_eq!(view.editor.cursor, view.editor.text.len() - "edit".len());
        let (rows, _, _) = view.editor.visible_rows(80, 40);
        assert!(rows.iter().any(|line| line.contains("[paste #1")));
        assert!(view.editor.action("tui.editor.undo"));
        assert_eq!(view.editor.text, format!("B{paste}\n\nnext edit"));
    }

    #[test]
    fn deferred_restoration_preserves_text_across_a_deleted_separator() {
        let mut view = View::default();
        view.editor.replace("next".into());
        let mut restorations = DeferredRestorations::default();
        let mut origins = Vec::new();
        let draft = restoration_draft;
        restorations.restore(&mut view, &mut origins, vec![draft(2, "B")]);
        view.editor.cursor = 1;
        view.editor.delete();
        assert_eq!(view.editor.text, "B\nnext");

        restorations.restore(&mut view, &mut origins, vec![draft(3, "C"), draft(1, "A")]);
        assert_eq!(view.editor.text, "A\n\nC\n\nB\nnext");
        assert_eq!(view.editor.cursor, "A\n\nC\n\nB".len());
    }

    #[test]
    fn rejected_deferred_input_is_restored_before_compaction_settles() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let operation = Uuid::new_v4();
        let mut c = Conversation {
            compaction_operation: Some(operation),
            deferred_compaction_operation: Some(operation),
            ..Default::default()
        };
        let mut view = View::default();
        let image = |data: &str| pi_rs::ImageContent {
            mime_type: "image/png".into(),
            data: data.into(),
        };
        let stage = |c: &mut Conversation, view: &mut View, text: &str, attachment| {
            view.editor.replace(text.into());
            view.draft_images.push(image(attachment));
            let mut id = Value::Null;
            c.submit(view, false, |wire| {
                id = serde_json::from_slice::<Value>(wire).unwrap()["id"].clone();
                Ok(())
            })
            .unwrap();
            id
        };
        let first = stage(&mut c, &mut view, "first", "first-image");
        let accepted = stage(&mut c, &mut view, "accepted", "accepted-image");
        let unselected = stage(&mut c, &mut view, "unselected", "unselected-image");
        let image_only = stage(&mut c, &mut view, "", "image-only");
        let last = stage(&mut c, &mut view, "last", "last-image");
        view.editor.replace("newer draft".into());
        view.editor.cursor = 5;
        view.draft_images.push(image("newer-image"));

        let response = |id: &Value, success: bool, data: Value| {
            json!({"type":"response","command":"durable_defer_compaction_input",
                "id":id,"success":success,"data":data,"error":"deferred input too large"})
        };
        let reject = |id: &Value, operation| {
            response(
                id,
                false,
                json!({"disposition":"rejected","submissionId":id,"operationId":operation}),
            )
        };
        c.event(
            &mut view,
            &mut args,
            response(
                &accepted,
                true,
                json!({
                    "disposition":"deferred","submissionId":accepted,
                }),
            ),
        );
        c.event(&mut view, &mut args, reject(&accepted, operation));
        c.event(&mut view, &mut args, reject(&last, Uuid::new_v4()));
        c.event(&mut view, &mut args, response(&last, false, Value::Null));
        assert_eq!(view.editor.text, "newer draft");
        assert_eq!(view.draft_images, [image("newer-image")]);

        let last_rejected = reject(&last, operation);
        c.event(&mut view, &mut args, last_rejected.clone());
        assert_eq!(view.editor.text, "last\n\nnewer draft");
        assert_eq!(
            view.draft_images,
            [image("last-image"), image("newer-image")]
        );
        c.event(&mut view, &mut args, last_rejected);
        c.event(&mut view, &mut args, reject(&image_only, operation));
        c.event(&mut view, &mut args, reject(&first, operation));
        assert!(c.compaction_busy());
        assert_eq!(view.editor.text, "first\n\nlast\n\nnewer draft");
        assert_eq!(view.editor.cursor, "first\n\nlast\n\nnewer".len());
        assert_eq!(
            view.draft_images,
            [
                image("first-image"),
                image("image-only"),
                image("last-image"),
                image("newer-image")
            ]
        );
        assert_eq!(c.deferred_drafts.len(), 2);
        assert_eq!(json!(c.deferred_drafts[0].submission), accepted);

        // A provider failure can leave durable status pending. It must not
        // undo the immediate restoration or restore the admitted draft.
        c.event(
            &mut view,
            &mut args,
            json!({
                "type":"durable_compaction_end","operationId":operation,"error":"provider failed",
            }),
        );
        assert_eq!(view.editor.text, "first\n\nlast\n\nnewer draft");
        assert_eq!(c.deferred_drafts.len(), 2);
        assert!(c.deferred_status_queries.contains_key(&operation));
        let mut query = Value::Null;
        c.poll_deferred_status(Instant::now(), |request| {
            query = request;
            Ok(())
        })
        .unwrap();
        c.event(
            &mut view,
            &mut args,
            json!({
                "type":"response","command":"durable_get_deferred_compaction_status",
                "id":query["id"],"success":true,"data":{
                    "operationId":operation,"disposition":"activated","submissionIds":[accepted],
                },
            }),
        );
        assert_eq!(
            view.editor.text,
            "first\n\nunselected\n\nlast\n\nnewer draft"
        );
        assert_eq!(
            view.draft_images,
            [
                image("first-image"),
                image("unselected-image"),
                image("image-only"),
                image("last-image"),
                image("newer-image"),
            ]
        );
        let unselected = Uuid::parse_str(unselected.as_str().unwrap()).unwrap();
        assert!(c.recovered_submissions.contains(&unselected));
        assert!(c.deferred_drafts.is_empty());
        assert!(!c.deferred_status_queries.contains_key(&operation));
    }

    #[test]
    fn deferred_compaction_restores_only_drafts_that_will_not_run() {
        for disposition in ["activated", "detached"] {
            let mut args = Cli::try_parse_from(["pi"]).unwrap();
            let mut view = View::default();
            let mut c = Conversation::default();
            let operation = Uuid::new_v4();
            let prior = Uuid::new_v4();
            c.event(&mut view, &mut args, json!({
                "type":"response","command":"get_state","success":true,"data":{
                    "durableCompaction":{"version":1,"operationId":operation,"cancelWaiting":true},
                    "durableDeferredCompactionInputs":{"version":1,"operationId":operation,"terminalStatus":true,"statusQuery":true}
                },
            }));
            let mut submissions = Vec::new();
            for (text, follow_up) in [("first", false), ("second", true)] {
                view.editor.replace(text.into());
                view.draft_images = vec![pi_rs::ImageContent {
                    mime_type: "image/png".into(),
                    data: text.into(),
                }];
                let mut request = Value::Null;
                c.submit(&mut view, follow_up, |encoded| {
                    request = serde_json::from_slice(encoded).unwrap();
                    Ok(())
                })
                .unwrap();
                assert_eq!(request["type"], "durable_defer_compaction_input");
                assert_eq!(request["operationId"], json!(operation));
                assert_eq!(request["id"], request["submissionId"]);
                assert_eq!(request["images"][0]["data"], text);
                assert_eq!(
                    request["streamingBehavior"],
                    if follow_up { "followUp" } else { "steer" }
                );
                c.event(&mut view, &mut args, json!({
                    "type":"response","command":"durable_defer_compaction_input","id":request["id"],
                    "success":true,"data":{"submissionId":request["id"],"disposition":"deferred"},
                }));
                submissions.push(request["submissionId"].clone());
                assert!(view.editor.text.is_empty());
                assert!(view.draft_images.is_empty());
            }
            view.editor.replace("later draft".into());
            view.draft_images.push(pi_rs::ImageContent {
                mime_type: "image/png".into(),
                data: "later".into(),
            });
            c.event(
                &mut view,
                &mut args,
                json!({
                    "type":"durable_compaction_end","operationId":prior,
                    "status":"Applied","deferredInputs":{"operationId":prior,
                        "disposition":"activated","submissionIds":submissions},
                }),
            );
            assert!(c.busy());
            assert_eq!(view.editor.text, "later draft");
            let end = json!({
                "type":"durable_compaction_end","operationId":operation,
                "status":if disposition == "activated" { "Applied" } else { "Aborted" },
                "deferredInputs":{"operationId":operation,"disposition":disposition,
                    "submissionIds":[submissions[0]]}
            });
            c.event(&mut view, &mut args, end.clone());
            c.event(&mut view, &mut args, end);
            assert!(!c.busy());
            assert!(c.deferred_drafts.is_empty());
            let expected = if disposition == "activated" {
                ("second\n\nlater draft", vec!["second", "later"])
            } else {
                (
                    "first\n\nsecond\n\nlater draft",
                    vec!["first", "second", "later"],
                )
            };
            assert_eq!(view.editor.text, expected.0);
            assert_eq!(
                view.draft_images
                    .iter()
                    .map(|image| image.data.as_str())
                    .collect::<Vec<_>>(),
                expected.1
            );
        }
    }

    #[test]
    fn accepted_deferred_prompts_are_recalled_before_delivery_and_keep_their_order() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let operation = Uuid::new_v4();
        let mut c = Conversation {
            compaction_operation: Some(operation),
            deferred_compaction_operation: Some(operation),
            ..Default::default()
        };
        let mut view = View::default();
        let mut submissions = Vec::new();

        for (text, follow_up, expected) in [
            ("first", false, &[][..]),
            ("second", true, &["first"][..]),
        ] {
            view.editor.replace(text.into());
            let mut request = Value::Null;
            c.submit(&mut view, follow_up, |encoded| {
                request = serde_json::from_slice(encoded)?;
                Ok(())
            })
            .unwrap();
            assert!(view.editor.text.is_empty());
            assert_eq!(view.history.as_slice(), expected);
            let submission = request["submissionId"].clone();
            c.event(
                &mut view,
                &mut args,
                json!({
                    "type":"response","command":"durable_defer_compaction_input","id":submission,
                    "success":true,"data":{"submissionId":submission,"disposition":"deferred"},
                }),
            );
            submissions.push(submission);
            assert!(view.editor_vertical_action("tui.editor.cursorUp"));
            assert_eq!(view.editor.text, text);
        }

        c.event(
            &mut view,
            &mut args,
            json!({
                "type":"durable_compaction_end","operationId":operation,"status":"Applied",
                "deferredInputs":{"operationId":operation,"disposition":"activated",
                    "submissionIds":submissions},
            }),
        );
        for (submission, delivered_text) in
            submissions.iter().zip(["first", "second (image fitted)"])
        {
            c.event(
                &mut view,
                &mut args,
                json!({
                    "type":"message_start","durableSubmissionId":submission,
                    "message":{"role":"user","content":[{"type":"text","text":delivered_text}]},
                }),
            );
            assert!(matches!(
                view.lines.last(),
                Some(Entry::User(text)) if text.original == delivered_text
            ));
            assert_eq!(view.history, ["first", "second"]);
        }
        assert!(c.deferred_prompt_history.is_empty());
    }

    #[test]
    fn reconnected_pending_input_enters_history_only_when_delivered() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let session = Uuid::new_v4();
        let operation = Uuid::new_v4();
        let submission = Uuid::new_v4();
        let mut c = Conversation {
            awaiting_history: true,
            deferred_compaction_opt_in: true,
            ..Default::default()
        };
        let mut view = View::default();

        c.event(
            &mut view,
            &mut args,
            json!({
                "type":"response","command":"get_state","success":true,"data":{
                    "sessionId":session,"durablePendingInputs":1,"durableClearQueuePreservesActivated":1,
                    "durableCompaction":{"version":1,"operationId":operation},
                    "durableDeferredCompactionInputs":{
                        "version":1,"operationId":operation,"terminalStatus":true,"statusQuery":true
                    },
                },
            }),
        );
        c.event(
            &mut view,
            &mut args,
            json!({
                "type":"response","command":"get_messages","success":true,"data":{"messages":[
                    {"role":"user","content":[{"type":"text","text":"previous prompt"}]}
                ]},
            }),
        );
        let mut preview = Value::Null;
        view.durable_queue
            .refresh(Instant::now(), |request| {
                preview = request;
                Ok(())
            })
            .unwrap();
        assert_eq!(preview["type"], "durable_get_pending_inputs");
        c.event(
            &mut view,
            &mut args,
            json!({
                "type":"response","command":"durable_get_pending_inputs","id":preview["id"],
                "success":true,"data":{"sessionId":session,"total":1,"editable":0,
                    "inputs":[{"inputMode":"followUp","text":"queued before reconnect","editable":false}]},
            }),
        );
        assert!(view.editor_vertical_action("tui.editor.cursorUp"));
        assert_eq!(view.editor.text, "previous prompt");
        assert_eq!(view.history, ["previous prompt"]);

        c.event(
            &mut view,
            &mut args,
            json!({
                "type":"durable_compaction_end","operationId":operation,"status":"Applied",
                "deferredInputs":{"operationId":operation,"disposition":"activated",
                    "submissionIds":[submission]},
            }),
        );
        assert_eq!(view.history, ["previous prompt"]);
        c.event(
            &mut view,
            &mut args,
            json!({
                "type":"message_start","durableSubmissionId":submission,"message":{
                    "role":"user","content":[{"type":"text","text":"queued before reconnect"}]
                },
            }),
        );
        assert_eq!(view.history, ["previous prompt", "queued before reconnect"]);
    }

    #[test]
    fn late_copy_cannot_cross_a_fork_or_same_session_checkout() {
        let mut view = View::default();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut conversation = Conversation::default();
        for command in ["fork_at_entry", "navigate_entry"] {
            let id = Uuid::new_v4();
            conversation.copy_request = Some(CopyRequest {
                id,
                flash_confirmation: true,
            });
            conversation.event(
                &mut view,
                &mut args,
                json!({"type":"response","command":command,"success":true,
                    "data":{"sessionId":"same","messages":[]}}),
            );
            assert!(conversation.copy_request.is_none());
            let displayed = view.lines.len();
            conversation.event(
                &mut view,
                &mut args,
                json!({"type":"response","command":"get_last_assistant_text",
                    "id":id,"success":false,"error":"old context"}),
            );
            assert_eq!(view.lines.len(), displayed);
        }
    }

    #[test]
    fn assistant_copy_confirms_in_the_visible_terminal_region() {
        let event = json!({"success":true,"data":{"text":"answer"}});
        for (mode, shortcut, flash) in [
            (TuiMode::Regular, true, false),
            (TuiMode::Regular, false, false),
            (TuiMode::Fullscreen, true, true),
            (TuiMode::Fullscreen, false, false),
        ] {
            let mut view = View::default();
            view.editor.type_character('x');
            let request = CopyRequest {
                id: Uuid::new_v4(),
                flash_confirmation: shortcut,
            };
            request.apply(&mut view, Some(mode), &event, |text| {
                assert_eq!(text, "answer");
                Ok(())
            });
            assert_eq!(view.editor.text, "x");
            if flash {
                assert!(view.lines.is_empty());
                let (message, at) = view.flash.as_mut().unwrap();
                assert_eq!(message, "Copied!");
                *at = Instant::now() - Duration::from_secs(3);
                assert!(view.expire_flash());
                assert!(view.flash.is_none());
                assert!(!view.expire_flash());
            } else {
                assert!(view.flash.is_none());
                assert!(matches!(
                    view.lines.as_slice(),
                    [Entry::Status(text)] if text == "Copied last agent message to clipboard"
                ));
            }
        }
    }

    #[test]
    fn last_assistant_copy_requires_the_current_request_and_session() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation::default();
        let id = Uuid::new_v4();
        let request = || CopyRequest {
            id,
            flash_confirmation: true,
        };
        let failure = |id: Uuid| {
            json!({"type":"response","command":"get_last_assistant_text","id":id,
                "success":false,"error":"Copy request failed"})
        };
        conversation.copy_request = Some(request());
        conversation.event(&mut view, &mut args, failure(Uuid::new_v4()));
        assert!(conversation.copy_request.is_some());
        assert!(view.lines.is_empty());

        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"response","command":"get_last_assistant_text","id":id,
                "success":true,"data":{"text":null}}),
        );
        assert!(conversation.copy_request.is_none());
        assert!(view.lines.iter().any(
            |entry| matches!(entry, Entry::Notice(text) if text == "No agent messages to copy yet.")
        ));

        conversation.copy_request = Some(request());
        conversation.event(&mut view, &mut args, failure(id));
        assert!(conversation.copy_request.is_none());
        assert!(
            view.lines
                .iter()
                .any(|entry| matches!(entry, Entry::Notice(text) if text == "Copy request failed"))
        );

        conversation.copy_request = Some(request());
        conversation.session_id = Some(Uuid::new_v4().to_string());
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"response","command":"get_state","success":true,
                "data":{"sessionId":Uuid::new_v4()}}),
        );
        assert!(conversation.copy_request.is_none());
        let displayed = view.lines.len();
        conversation.event(&mut view, &mut args, failure(id));
        assert_eq!(view.lines.len(), displayed);
    }

    #[test]
    fn compaction_capability_ack_reopen_and_cancel_preserve_drafts() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut c = Conversation::default();
        view.editor.replace("/compact keep context".into());
        assert!(
            c.submit_compaction(&mut view, &args, |_| panic!("must wait for capabilities"))
                .unwrap()
        );
        assert_eq!(view.editor.text, "/compact keep context");
        c.event(&mut view, &mut args, json!({"type":"response","command":"get_state","success":true,"data":{"isStreaming":false}}));
        assert!(
            c.submit_compaction(&mut view, &args, |_| panic!(
                "old companion must not receive command"
            ))
            .unwrap()
        );
        assert_eq!(view.editor.text, "/compact keep context");
        c.event(&mut view, &mut args, json!({"type":"response","command":"get_state","success":true,"data":{"isStreaming":false,"durableCompaction":{"version":1,"operationId":null,"cancelWaiting":true}}}));
        let mut sent = None;
        c.submit_compaction(&mut view, &args, |bytes| {
            sent = Some(serde_json::from_slice::<Value>(bytes).unwrap());
            Ok(())
        })
        .unwrap();
        let request = sent.unwrap();
        assert_eq!(request["type"], "durable_compact_with_retry");
        assert_eq!(request["customInstructions"], "keep context");
        assert!(c.busy());
        assert_eq!(view.editor.text, "");
        view.editor.replace("typed while awaiting ack".into());
        c.event(&mut view, &mut args, json!({"type":"response","command":"durable_compact_with_retry","id":Uuid::new_v4(),"success":false,"error":"stale"}));
        assert!(c.busy());
        assert_eq!(view.editor.text, "typed while awaiting ack");
        let operation = Uuid::new_v4();
        c.event(&mut view, &mut args, json!({"type":"response","command":"durable_compact_with_retry","id":request["id"],"success":true,"data":{"operationId":operation}}));
        assert!(c.busy());
        assert_eq!(view.editor.text, "typed while awaiting ack");
        let before_stale = view.lines.len();
        c.event(&mut view, &mut args, json!({"type":"durable_compaction_end","operationId":Uuid::new_v4(),"status":"Applied","error":null}));
        assert_eq!(view.lines.len(), before_stale);
        assert!(
            c.busy(),
            "an older completion must not clear the current operation"
        );
        let mut staged = Value::Null;
        c.submit(&mut view, true, |bytes| {
            staged = serde_json::from_slice(bytes).unwrap();
            Ok(())
        })
        .unwrap();
        assert_eq!(staged["type"], "follow_up");
        assert_eq!(staged["message"], "typed while awaiting ack");
        c.event(&mut view, &mut args, json!({"type":"response","command":"follow_up","id":staged["id"],"success":true,"data":{"disposition":"queued"}}));
        view.editor.replace("later unsent draft".into());
        let mut cancelled = Vec::new();
        c.interrupt(&mut view, |request| {
            cancelled.push(request);
            Ok(())
        })
        .unwrap();
        assert_eq!(
            cancelled,
            vec![json!({"type":"durable_cancel_compaction","operationId":operation})]
        );
        c.event(&mut view, &mut args, json!({"type":"durable_compaction_end","operationId":operation,"status":"Aborted","error":null}));
        assert!(!c.busy());
        assert_eq!(view.editor.text, "later unsent draft");
        assert!(
            view.lines
                .iter()
                .any(|line| matches!(line, Entry::Notice(text) if text.contains("cancelled")))
        );

        let mut resumed = Conversation::default();
        resumed.event(&mut view, &mut args, json!({"type":"response","command":"get_state","success":true,"data":{"isStreaming":false,"durableCompaction":{"version":1,"operationId":operation},"durableCompactionRetry":{"at":42}}}));
        assert!(resumed.busy());
        assert_eq!(view.durable_retry.map(|w| w.deadline_ms), Some(42));
        resumed.event(&mut view, &mut args, json!({"type":"agent_end"}));
        assert!(resumed.busy());
        assert_eq!(view.durable_retry.map(|w| w.deadline_ms), Some(42));
        resumed.event(
            &mut view,
            &mut args,
            json!({"type":"durable_model_retry","window":null}),
        );
        resumed.event(
            &mut view,
            &mut args,
            json!({"type":"durable_compaction_retry","operationId":Uuid::new_v4(), "window":null}),
        );
        assert_eq!(view.durable_retry.map(|w| w.deadline_ms), Some(42));
        resumed.event(&mut view, &mut args, json!({"type":"durable_compaction_retry","operationId":operation,"window":{"from":2,"at":100,"attempt":2,"maxAttempts":3}}));
        assert_eq!(
            view.durable_retry,
            Some(RetryWindow {
                deadline_ms: 100,
                attempts: Some((2, 3))
            })
        );
        resumed.event(
            &mut view,
            &mut args,
            json!({"type":"durable_compaction_retry","operationId":operation,"window":null}),
        );
        assert_eq!(view.durable_retry, None);
        resumed.event(&mut view, &mut args, json!({"type":"durable_compaction_end","operationId":operation,"status":"Applied","error":null}));
        assert!(!resumed.busy());
        assert_eq!(view.editor.text, "later unsent draft");
        assert_eq!(view.durable_retry, None);
    }

    #[test]
    fn reconnected_withdrawal_requires_user_action_and_acknowledges_after_restoring() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.tui_mode = Some(TuiMode::Fullscreen);
        let mut view = View::default();
        let mut c = Conversation {
            awaiting_history: true,
            deferred_compaction_opt_in: true,
            ..Default::default()
        };
        let conversation = Uuid::new_v4();
        let operation = Uuid::new_v4();
        let withdrawal = Uuid::new_v4();
        let mut request = Value::Null;
        c.event(&mut view, &mut args, json!({
            "type":"response","command":"get_state","success":true,
            "data":{"sessionId":conversation,"sessionName":"Named","durableDeferredCompactionInputs":{
                "version":1,"withdrawalRecovery":1,"withdrawalDraftPending":true
            }}
        }));
        c.event(&mut view, &mut args, json!({
            "type":"response","command":"get_messages","success":true,
            "data":{"messages":[{"role":"user","content":[{"type":"text","text":"saved message"}]}]}
        }));
        assert!(view.lines.iter().any(|line| matches!(line, Entry::User(_))));
        assert_eq!(
            view.lines.iter().filter(|line| matches!(line, Entry::Notice(text)
                if text.contains("/recover-withdrawn"))).count(),
            1
        );
        assert!(view.editor.text.is_empty());
        c.acknowledge_withdrawal_draft(|_| panic!("startup must not acknowledge"))
            .unwrap();

        let mut start = |c: &mut Conversation, view: &mut View| {
            view.editor.replace("/recover-withdrawn".into());
            assert!(c.start_withdrawal_recovery(view, |value| {
                request = value;
                Ok(())
            }).unwrap());
            assert_eq!(request["type"], "durable_get_withdrawn_compaction_draft");
            request["id"].clone()
        };
        let id = start(&mut c, &mut view);
        view.editor.replace("new unsent draft".into());
        let mut reply = json!({
            "type":"response","command":"durable_get_withdrawn_compaction_draft",
            "success":true,"id":id,
            "data":{"conversationId":Uuid::new_v4(),"operationId":operation,"withdrawalId":withdrawal,
                "inputs":[
                    {"submissionId":Uuid::new_v4(),"followUp":true,"content":[
                        {"type":"text","text":"ordinary follow-up"}
                    ]},
                    {"submissionId":Uuid::new_v4(),"followUp":false,"content":[
                        {"type":"text","text":"ordinary steering"}
                    ]},
                    {"submissionId":Uuid::new_v4(),"followUp":false,"content":[
                        {"type":"text","text":"original deferred text"},
                        {"type":"image","mimeType":"image/jpeg","data":"YWJj"}
                    ]}
                ]
            }
        });
        c.event(&mut view, &mut args, reply.clone());
        assert_eq!(view.editor.text, "new unsent draft");
        c.acknowledge_withdrawal_draft(|_| panic!("foreign draft must not be acknowledged"))
            .unwrap();

        reply["data"]["conversationId"] = json!(conversation);
        reply["id"] = start(&mut c, &mut view);
        let oversized = "\\".repeat(MAX_RPC_REQUEST_BYTES / 2);
        view.editor.replace(oversized.clone());
        c.event(&mut view, &mut args, reply.clone());
        assert_eq!(view.editor.text, oversized);
        assert!(view.draft_images.is_empty());
        c.acknowledge_withdrawal_draft(|_| panic!("oversized recovery must remain saved"))
            .unwrap();

        reply["id"] = start(&mut c, &mut view);
        view.editor.replace("new unsent draft".into());
        view.editor.paste(" pasted while waiting");
        assert!(view.editor.action("tui.editor.undo"));
        c.event(&mut view, &mut args, reply.clone());
        let restored =
            "ordinary steering\n\noriginal deferred text\n\nordinary follow-up\n\nnew unsent draft";
        assert_eq!(view.editor.text, restored);
        assert_eq!(view.draft_images[0].data, "YWJj");
        assert_eq!(view.draft_images[0].mime_type, "image/jpeg");
        assert!(view.editor.action("tui.editor.undo"));
        assert_eq!(view.editor.text, restored);
        assert_eq!(view.draft_images.len(), 1);

        let first = Uuid::new_v4();
        let leaf = Uuid::new_v4();
        c.tree_action = TreeAction::Fork;
        c.show_tree(
            &mut view,
            &args,
            &json!({"success":true,"data":{"leafId":leaf,"entries":[
                {"id":first,"type":"message","message":{"role":"user","content":"Earlier prompt"}},
                {"id":leaf,"parentId":first,"type":"message",
                    "message":{"role":"user","content":"Latest prompt"}}
            ]}}),
            None,
        );
        let keys = Keys::default();
        assert!(
            c.pick_tree(
                &mut view,
                &args,
                Some(KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
                &keys,
                |_| panic!("moving the selection must not send a request"),
            )
            .unwrap()
        );
        let fork = |c: &mut Conversation, view: &mut View, args: &Cli| {
            assert!(
                c.pick_tree(
                    view,
                    args,
                    Some(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
                    &keys,
                    |request| {
                        assert_eq!(request, json!({"type":"fork_at_entry","entryId":first,
                            "summarize":false,"instructions":null,"reserve_tokens":branch_summary_reserve(args)}));
                        Ok(())
                    },
                )
                .unwrap()
            );
            assert!(c.navigation_pending);
        };
        fork(&mut c, &mut view, &args);
        c.acknowledge_withdrawal_draft(|_| panic!("fork is still pending"))
            .unwrap();
        c.event(
            &mut view,
            &mut args,
            json!({"type":"response","command":"fork_at_entry","success":false,"error":"Fork failed"}),
        );
        assert_eq!(view.session_name.as_deref(), Some("Named"));
        assert_eq!(c.session_id, Some(conversation.to_string()));
        assert_eq!(view.editor.text, restored);
        assert_eq!(view.draft_images.len(), 1);
        assert_eq!(view.draft_images[0].data, "YWJj");
        let mut confirmed = None;
        c.acknowledge_withdrawal_draft(|ack| {
            confirmed = Some(ack);
            Ok(())
        }).unwrap();
        assert_eq!(confirmed, Some(json!({"type":"durable_ack_withdrawn_compaction_draft",
            "operationId":operation,"withdrawalId":withdrawal})));

        c.event(&mut view, &mut args, reply);
        assert_eq!(view.editor.text, restored);
        assert_eq!(view.draft_images.len(), 1);
        c.acknowledge_withdrawal_draft(|_| panic!("duplicate reply must not acknowledge"))
            .unwrap();

        fork(&mut c, &mut view, &args);
        let child = Uuid::new_v4();
        c.event(
            &mut view,
            &mut args,
            json!({"type":"response","command":"fork_at_entry","success":true,
                "data":{"sessionId":child,"messages":[]}}),
        );
        assert_eq!(view.session_name, Some(child.to_string()));
        assert_eq!(view.editor.text, "new unsent draft");
        assert!(view.draft_images.is_empty());
        assert!(c.restored_withdrawal.is_none());
        view.editor.action("tui.editor.undo");
        assert_eq!(view.editor.text, "new unsent draft");
    }

    #[test]
    fn withdrawn_text_and_images_keep_their_origin_after_a_rejected_resubmission() {
        for deferred in [false, true] {
            let mut args = Cli::try_parse_from(["pi"]).unwrap();
            let session = Uuid::new_v4();
            let operation = Uuid::new_v4();
            let mut c = Conversation {
                session_id: Some(session.to_string()),
                ..Default::default()
            };
            let mut view = View::default();
            let image = |data: &str| pi_rs::ImageContent {
                mime_type: "image/png".into(),
                data: data.into(),
            };
            let (withdrawn, original, later) = (image("YWJj"), image("ZGVm"), image("Z2hp"));
            view.editor.replace("original draft".into());
            view.draft_images.push(original.clone());

            // The plain clear_queue reply has no recovery acknowledgement.
            c.dequeue(&mut view, |request| {
                assert_eq!(request, json!({"type":"clear_queue","includeContent":true}));
                Ok(())
            })
            .unwrap();
            c.event(
                &mut view,
                &mut args,
                json!({"type":"response","command":"clear_queue","success":true,"data":{
                    "inputs":[{"inputMode":"steer","content":[
                        {"type":"text","text":"withdrawn"},
                        {"type":"image","mimeType":"image/png","data":withdrawn.data}
                    ]}]
                }}),
            );
            assert_eq!(view.editor.text, "withdrawn\n\noriginal draft");
            assert_eq!(view.draft_images, [withdrawn.clone(), original.clone()]);

            if deferred {
                c.compaction_operation = Some(operation);
                c.deferred_compaction_operation = Some(operation);
            }
            let mut sent = Value::Null;
            c.submit(&mut view, false, |bytes| {
                sent = serde_json::from_slice(bytes).unwrap();
                Ok(())
            })
            .unwrap();
            assert_eq!(sent["message"], "withdrawn\n\noriginal draft");
            assert_eq!(sent["images"].as_array().unwrap().len(), 2);
            assert!(view.editor.action("tui.editor.undo"));
            assert!(view.editor.text.is_empty());
            assert!(view.draft_images.is_empty());
            c.submit(&mut view, false, |_| {
                panic!("the pending draft can only be sent once")
            })
            .unwrap();
            view.editor.paste("later draft");
            view.draft_images.push(later.clone());

            let mut reply = json!({"type":"response","command":sent["type"],"id":sent["id"],
                "success":false,"error":"rejected"});
            if deferred {
                reply["data"] = json!({"disposition":"rejected","operationId":operation,
                    "submissionId":sent["submissionId"]});
            }
            c.event(&mut view, &mut args, reply);
            let restored = "withdrawn\n\noriginal draft\n\nlater draft";
            assert_eq!(view.editor.text, restored);
            assert_eq!(
                view.draft_images,
                [withdrawn, original.clone(), later.clone()]
            );
            assert!(view.editor.action("tui.editor.undo"));
            assert_eq!(view.editor.text, restored);

            let pasted = "\n\n追記の段落".repeat(12);
            view.editor.paste(&pasted);
            assert_eq!(view.editor.text, format!("{restored}{pasted}"));
            assert!(view.editor.action("tui.editor.undo"));
            assert_eq!(view.editor.text, restored);
            view.editor.paste(&pasted);

            if deferred {
                c.event(
                    &mut view,
                    &mut args,
                    json!({"type":"durable_compaction_end",
                    "operationId":operation,"status":"Aborted"}),
                );
            }
            c.event(
                &mut view,
                &mut args,
                json!({"type":"response",
                "command":"fork_at_entry","success":false,"error":"fork refused"}),
            );
            assert_eq!(view.editor.text, format!("{restored}{pasted}"));
            assert_eq!(view.draft_images.len(), 3);

            c.event(
                &mut view,
                &mut args,
                json!({"type":"response",
                "command":"fork_at_entry","success":true,
                "data":{"sessionId":Uuid::new_v4(),"messages":[]}}),
            );
            let kept = format!("original draft\n\nlater draft{pasted}");
            assert_eq!(view.editor.text, kept);
            assert_eq!(view.draft_images, [original, later]);
            assert!(view.editor.action("tui.editor.undo"));
            assert_eq!(view.editor.text, kept);
        }
    }

    #[test]
    fn sent_inputs_stay_out_of_undo_before_and_after_acknowledgement() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        for deferred in [false, true] {
            for withdrawn in [false, true] {
                let operation = deferred.then(Uuid::new_v4);
                let mut c = Conversation {
                    compaction_operation: operation,
                    deferred_compaction_operation: operation,
                    ..Default::default()
                };
                let mut view = View::default();
                if withdrawn {
                    let draft = view.draft_message("one");
                    c.restore_withdrawn_draft(&mut view, draft);
                } else {
                    view.editor.paste("one");
                }
                view.editor.paste(" message");

                let mut sent = Value::Null;
                c.submit(&mut view, false, |bytes| {
                    sent = serde_json::from_slice(bytes)?;
                    Ok(())
                })
                .unwrap();
                let command = if deferred {
                    "durable_defer_compaction_input"
                } else {
                    "prompt"
                };
                assert_eq!(sent["type"], command);
                assert_eq!(sent["message"], "one message");
                assert!(view.editor.action("tui.editor.undo"));
                assert!(view.editor.text.is_empty());
                c.submit(&mut view, false, |_| {
                    panic!("undo must not resend a pending draft")
                })
                .unwrap();

                let data = if deferred {
                    json!({"disposition":"deferred","submissionId":sent["submissionId"]})
                } else {
                    json!({"disposition":"started"})
                };
                c.event(
                    &mut view,
                    &mut args,
                    json!({"type":"response","command":command,
                        "id":sent["id"],"success":true,"data":data}),
                );
                view.editor.paste("later draft");
                assert!(view.editor.action("tui.editor.undo"));
                assert!(view.editor.action("tui.editor.undo"));
                assert!(view.editor.text.is_empty());
                c.submit(&mut view, false, |_| {
                    panic!("undo must not resend an accepted draft")
                })
                .unwrap();
            }
        }
    }

    #[test]
    fn rejected_normal_inputs_keep_text_and_images_in_the_undo_baseline() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        for deferred in [false, true] {
            let operation = deferred.then(Uuid::new_v4);
            let mut c = Conversation {
                compaction_operation: operation,
                deferred_compaction_operation: operation,
                ..Default::default()
            };
            let mut view = View::default();
            let original = pi_rs::ImageContent {
                mime_type: "image/png".into(),
                data: "YWJj".into(),
            };
            let later = pi_rs::ImageContent {
                mime_type: "image/png".into(),
                data: "ZGVm".into(),
            };
            view.editor.paste("original");
            view.editor.paste(" draft");
            view.draft_images.push(original.clone());

            let result = c.submit(&mut view, false, |_| {
                Err(Error::Config("send failed".into()))
            });
            assert!(result.is_err());
            assert_eq!(view.editor.text, "original draft");
            assert_eq!(
                view.draft_images.as_slice(),
                std::slice::from_ref(&original)
            );
            assert!(view.editor.action("tui.editor.undo"));
            assert_eq!(view.editor.text, "original");
            view.editor.paste(" draft");

            let mut sent = Value::Null;
            c.submit(&mut view, false, |bytes| {
                sent = serde_json::from_slice(bytes)?;
                Ok(())
            })
            .unwrap();
            view.editor.paste("later draft");
            view.draft_images.push(later.clone());
            let mut reply = json!({"type":"response","command":sent["type"],"id":sent["id"],
                "success":false,"error":"rejected"});
            if deferred {
                reply["data"] = json!({"disposition":"rejected","operationId":operation,
                    "submissionId":sent["submissionId"]});
            }
            c.event(&mut view, &mut args, reply);

            let restored = "original draft\n\nlater draft";
            assert_eq!(view.editor.text, restored);
            assert_eq!(view.draft_images, [original.clone(), later.clone()]);
            assert!(view.editor.action("tui.editor.undo"));
            assert_eq!(view.editor.text, restored);
            view.editor.paste(" edited");
            assert!(view.editor.action("tui.editor.undo"));
            assert_eq!(view.editor.text, restored);
            c.submit(&mut view, false, |bytes| {
                let resend: Value = serde_json::from_slice(bytes)?;
                assert_eq!(resend["message"], restored);
                assert_eq!(resend["images"][0]["data"], original.data);
                assert_eq!(resend["images"][1]["data"], later.data);
                assert_eq!(resend["images"].as_array().unwrap().len(), 2);
                Ok(())
            })
            .unwrap();
        }
    }

    #[test]
    fn oversized_saved_withdrawal_can_restore_one_input_at_a_time() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let conversation = Uuid::new_v4();
        let operation = Uuid::new_v4();
        let withdrawal = Uuid::new_v4();
        let mut view = View {
            session_name: Some(conversation.to_string()),
            ..Default::default()
        };
        let mut c = Conversation {
            session_id: Some(conversation.to_string()),
            withdrawal_recovery_capability: true,
            ..Default::default()
        };
        let follow_up = Uuid::new_v4();
        let steer = Uuid::new_v4();
        let image = |group: &str| group.repeat(MAX_RPC_REQUEST_BYTES / 8 + 1);
        let saved = [
            json!({"submissionId":follow_up,"followUp":true,"content":[
                {"type":"text","text":"follow-up"},
                {"type":"image","mimeType":"image/png","data":image("AAEC")}
            ]}),
            json!({"submissionId":steer,"followUp":false,"content":[
                {"type":"text","text":"steering"},
                {"type":"image","mimeType":"image/png","data":image("AwQF")}
            ]}),
        ];
        let mut recover = |c: &mut Conversation,
                           view: &mut View,
                           command: &str,
                           inputs: &[Value],
                           partial: bool| {
            view.editor.replace(command.into());
            let mut request = Value::Null;
            assert!(c.start_withdrawal_recovery(view, |value| {
                request = value;
                Ok(())
            }).unwrap());
            assert_eq!(request["partialAcknowledgement"], true);
            c.event(view, &mut args, json!({
                "type":"response","command":"durable_get_withdrawn_compaction_draft",
                "success":true,"id":request["id"],
                "data":{"conversationId":conversation,"operationId":operation,"withdrawalId":withdrawal,
                    "inputs":inputs,"partialAcknowledgement":partial}
            }));
        };
        recover(&mut c, &mut view, "/recover-withdrawn", &saved, true);
        assert!(view.editor.text.is_empty());
        assert!(view.draft_images.is_empty());
        assert!(matches!(view.lines.last(), Some(Entry::Notice(text))
            if text.contains("/recover-withdrawn next")));
        c.acknowledge_withdrawal_draft(|_| panic!("the oversized batch must remain saved"))
            .unwrap();

        recover(&mut c, &mut view, "/recover-withdrawn next", &saved, false);
        assert!(view.editor.text.is_empty());
        c.acknowledge_withdrawal_draft(|_| panic!("the old companion cannot acknowledge one input"))
            .unwrap();

        let check_ack = |c: &mut Conversation, submission| {
            let mut called = false;
            c.acknowledge_withdrawal_draft(|ack| {
                assert_eq!(ack, json!({"type":"durable_ack_withdrawn_compaction_input",
                    "operationId":operation,"withdrawalId":withdrawal,"submissionId":submission}));
                called = true;
                Ok(())
            })
            .unwrap();
            assert!(called);
        };
        let submit = |c: &mut Conversation, view: &mut View, text: &str, original: &Value| {
            assert_eq!(view.editor.text, text);
            let mut called = false;
            c.submit(view, false, |bytes| {
                assert!(bytes.len() < MAX_RPC_REQUEST_BYTES);
                let request: Value = serde_json::from_slice(bytes).unwrap();
                assert_eq!(request["message"], text);
                assert_eq!(request["images"], json!([original["content"][1]]));
                called = true;
                Ok(())
            })
            .unwrap();
            assert!(called);
            assert!(view.draft_images.is_empty());
        };
        recover(&mut c, &mut view, "/recover-withdrawn next", &saved, true);
        check_ack(&mut c, steer);
        submit(&mut c, &mut view, "steering", &saved[1]);

        // A lost acknowledgement leaves the original snapshot on the server.
        recover(&mut c, &mut view, "/recover-withdrawn next", &saved, true);
        assert!(view.editor.text.is_empty());
        assert!(view.draft_images.is_empty());
        check_ack(&mut c, steer);

        recover(&mut c, &mut view, "/recover-withdrawn next", &saved[..1], true);
        check_ack(&mut c, follow_up);
        submit(&mut c, &mut view, "follow-up", &saved[0]);

        // This fits the legacy follow_up shape but not the TUI envelope.
        let text = "x".repeat(MAX_RPC_REQUEST_BYTES - 50);
        let legacy = json!({"type":"follow_up","message":text});
        assert!(serde_json::to_vec(&legacy).unwrap().len() < MAX_RPC_REQUEST_BYTES);
        let id = Uuid::new_v4();
        let last = [json!({"submissionId":id,"followUp":true,
            "content":[{"type":"text","text":text}]})];
        recover(&mut c, &mut view, "/recover-withdrawn next", &last, true);
        assert_eq!(view.editor.text, text);
        check_ack(&mut c, id);
        c.submit(&mut view, false, |_| panic!("the unedited input is too large"))
            .unwrap();
        assert_eq!(view.editor.text, text);
        view.editor.replace("shortened".into());
        c.submit(&mut view, false, |bytes| {
            let request: Value = serde_json::from_slice(bytes).unwrap();
            assert_eq!(request["message"], "shortened");
            Ok(())
        })
        .unwrap();
        assert!(view.editor.text.is_empty());
    }

    #[test]
    fn oversized_legacy_image_only_withdrawal_can_be_edited_and_sent() {
        let conversation = Uuid::new_v4();
        let operation = Uuid::new_v4();
        let withdrawal = Uuid::new_v4();
        let submission = Uuid::new_v4();
        let mut view = View {
            session_name: Some(conversation.to_string()),
            ..Default::default()
        };
        let mut c = Conversation {
            session_id: Some(conversation.to_string()),
            withdrawal_recovery_capability: true,
            ..Default::default()
        };

        // Fill a legacy line with distinct base64 payloads. This layer validates
        // the image type and base64, and preserves the bytes without decoding pixels.
        let mut legacy = json!({"type":"follow_up","message":"","images":[
            {"type":"image","mimeType":"image/png","data":""},
            {"type":"image","mimeType":"image/png","data":""}
        ]});
        let envelope_bytes = serde_json::to_vec(&legacy).unwrap().len() + 1;
        let groups = (MAX_RPC_REQUEST_BYTES - envelope_bytes) / 4;
        legacy["images"][0]["data"] = json!("AAEC".repeat(groups / 2));
        legacy["images"][1]["data"] = json!("AwQF".repeat(groups.div_ceil(2)));
        assert_eq!(serde_json::to_vec(&legacy).unwrap().len() + 1, 4_194_301);

        view.editor.replace("/recover-withdrawn next".into());
        let mut request = Value::Null;
        assert!(
            c.start_withdrawal_recovery(&mut view, |value| {
                request = value;
                Ok(())
            })
            .unwrap()
        );
        c.receive_withdrawal_recovery(
            &mut view,
            &json!({
                "id":request["id"], "success":true,
                "data":{
                    "conversationId":conversation,"operationId":operation,"withdrawalId":withdrawal,
                    "inputs":[{"submissionId":submission,"followUp":true,"content":legacy["images"]}],
                    "partialAcknowledgement":true
                }
            }),
        );
        assert!(view.editor.text.is_empty());
        assert_eq!(view.draft_images.len(), 2);
        assert!(view.editor.action("tui.editor.undo"));
        assert!(view.editor.text.is_empty());
        assert_eq!(view.draft_images.len(), 2);
        assert!(matches!(view.lines.last(), Some(Entry::Notice(text))
            if text.contains("Backspace") && text.contains("last image")));

        let mut acknowledgement = Value::Null;
        c.acknowledge_withdrawal_draft(|value| {
            acknowledgement = value;
            Ok(())
        })
        .unwrap();
        assert_eq!(acknowledgement, json!({"type":"durable_ack_withdrawn_compaction_input",
            "operationId":operation,"withdrawalId":withdrawal,"submissionId":submission}));

        c.submit(&mut view, false, |_| panic!("the restored pair is too large"))
            .unwrap();
        assert_eq!(view.draft_images.len(), 2);
        assert!(matches!(view.lines.last(), Some(Entry::Notice(text)) if text.contains("Backspace")));

        let keys = Keys::default();
        let key = KeyEvent::new(KeyCode::Backspace, KeyModifiers::NONE);
        assert!(view.draft_editor_action(keys.action(key, false).unwrap(), key));
        assert_eq!(view.draft_images.len(), 1);
        let mut sent = Value::Null;
        c.submit(&mut view, false, |bytes| {
            assert!(bytes.len() < MAX_RPC_REQUEST_BYTES);
            sent = serde_json::from_slice(bytes).unwrap();
            Ok(())
        })
        .unwrap();
        assert_eq!(sent["type"], "prompt");
        assert_eq!(sent["message"], "");
        assert_eq!(sent["images"], json!([legacy["images"][0]]));
        assert!(view.draft_images.is_empty());
        assert!(c.draft_image_origins.is_empty());
        view.editor.replace("later draft".into());
        c.finish_draft_fork(&mut view);
        assert_eq!(view.editor.text, "later draft");
        view.editor.action("tui.editor.undo");
        assert_eq!(view.editor.text, "later draft");
    }

    #[test]
    fn fork_distinguishes_undone_withdrawals_from_later_drafts() {
        let mut c = Conversation::default();
        let mut view = View::default();
        view.editor
            .prepend_draft("withdrawn", std::slice::from_ref(&(0.."withdrawn".len())));
        view.editor.take();
        assert!(!view.editor.has_session_bound_text());
        view.editor.action("tui.editor.undo");
        assert_eq!(view.editor.text, "withdrawn");
        c.finish_draft_fork(&mut view);
        assert!(view.editor.text.is_empty());
        view.editor.action("tui.editor.undo");
        assert!(view.editor.text.is_empty());

        c.draft_image_origins = vec![true];
        view.draft_images.push(pi_rs::ImageContent {
            mime_type: "image/png".into(),
            data: "YWJj".into(),
        });
        let key = KeyEvent::new(KeyCode::Backspace, KeyModifiers::NONE);
        assert!(view.draft_editor_action("tui.editor.deleteCharBackward", key));
        assert!(view.draft_images.is_empty());
        view.editor.insert("later draft");
        c.finish_draft_fork(&mut view);
        assert_eq!(view.editor.text, "later draft");
    }

    #[test]
    fn fork_checks_the_origin_of_the_yanked_draft() {
        let keys = Keys::default();
        let press = |view: &mut View, character, modifiers| {
            let key = KeyEvent::new(KeyCode::Char(character), modifiers);
            let empty = view.editor.text.is_empty() && view.draft_images.is_empty();
            assert!(view.draft_editor_action(keys.action(key, empty).unwrap(), key));
        };

        for (cycle_to_ordinary, delete_withdrawn, expected) in [
            (false, false, ""),
            (true, false, "ordinary draft"),
            (false, true, "ordinary "),
        ] {
            let mut args = Cli::try_parse_from(["pi"]).unwrap();
            let session = Uuid::new_v4();
            let mut view = View::default();
            let mut c = Conversation {
                session_id: Some(session.to_string()),
                withdrawal_recovery_capability: true,
                ..Default::default()
            };
            view.editor.replace("ordinary draft".into());
            press(&mut view, 'u', KeyModifiers::CONTROL);

            view.editor.replace("/recover-withdrawn".into());
            let mut request = Value::Null;
            assert!(
                c.start_withdrawal_recovery(&mut view, |value| {
                    request = value;
                    Ok(())
                })
                .unwrap()
            );
            c.receive_withdrawal_recovery(
                &mut view,
                &json!({
                    "id": request["id"], "success": true,
                    "data": {
                        "conversationId": session,
                        "operationId": Uuid::new_v4(),
                        "withdrawalId": Uuid::new_v4(),
                        "inputs": [{
                            "submissionId": Uuid::new_v4(), "followUp": true,
                            "content": [{"type": "text", "text": "secret"}]
                        }]
                    }
                }),
            );
            assert_eq!(view.editor.text, "secret");
            assert!(view.draft_images.is_empty());

            press(&mut view, 'u', KeyModifiers::CONTROL);
            assert!(view.editor.text.is_empty());
            if delete_withdrawn {
                view.editor.insert("ordinary ");
            }
            press(&mut view, 'y', KeyModifiers::CONTROL);
            assert!(view.editor.text.ends_with("secret"));
            if delete_withdrawn {
                press(&mut view, 'w', KeyModifiers::CONTROL);
                assert_eq!(view.editor.text, "ordinary ");
                assert!(!view.editor.has_session_bound_text());
            }

            if cycle_to_ordinary {
                press(&mut view, 'y', KeyModifiers::ALT);
                assert_eq!(view.editor.text, "ordinary draft");
            }
            if !expected.is_empty() {
                view.draft_images.push(pi_rs::ImageContent {
                    mime_type: "image/png".into(),
                    data: "YWJj".into(),
                });
            }

            c.event(
                &mut view,
                &mut args,
                json!({"type":"response","command":"fork_at_entry","success":true,
                    "data":{"sessionId":Uuid::new_v4(),"messages":[]}}),
            );
            assert_eq!(view.editor.text, expected);
            assert_eq!(
                view.draft_images.first().map(|image| image.data.as_str()),
                (!expected.is_empty()).then_some("YWJj"),
            );
            view.editor.action("tui.editor.undo");
            assert_eq!(view.editor.text, expected);
            press(&mut view, 'y', KeyModifiers::CONTROL);
            assert_eq!(view.editor.text, expected);
        }
    }

    #[test]
    fn detached_recovery_preserves_withdrawn_origin_until_fork() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let session = Uuid::new_v4();
        let operation = Uuid::new_v4();
        let submission = Uuid::new_v4();
        let mut c = Conversation {
            session_id: Some(session.to_string()),
            detached_recovery_capability: true,
            withdrawal_recovery_capability: true,
            ..Default::default()
        };
        let mut view = View::default();
        view.editor
            .replace(format!("/recover-deferred {operation}"));
        assert!(c.start_recovery(&mut view));

        let status = json!({
            "operationId": operation, "disposition": "detached", "submissionIds": [submission]
        });
        let mut detached_reply = |c: &mut Conversation, view: &mut View, data: Value| {
            let mut request = Value::Null;
            c.poll_recovery(|value| {
                request = value;
                Ok(())
            })
            .unwrap();
            assert_ne!(request, Value::Null);
            c.event(
                view,
                &mut args,
                json!({"type":"response","id":request["id"],"command":request["type"],
                    "success":true,"data":data}),
            );
        };
        detached_reply(&mut c, &mut view, status.clone());
        detached_reply(
            &mut c,
            &mut view,
            json!({"operationId":operation,"submissionId":submission,
                "payload":{"type":"text","content":"detached"}}),
        );

        view.editor.replace("/recover-withdrawn".into());
        let mut request = Value::Null;
        assert!(
            c.start_withdrawal_recovery(&mut view, |value| {
                request = value;
                Ok(())
            })
            .unwrap()
        );
        c.receive_withdrawal_recovery(
            &mut view,
            &json!({"id":request["id"],"success":true,"data":{
                "conversationId":session,"operationId":Uuid::new_v4(),"withdrawalId":Uuid::new_v4(),
                "inputs":[{"submissionId":Uuid::new_v4(),"followUp":true,
                    "content":[{"type":"text","text":"withdrawn"}]}]
            }}),
        );
        assert_eq!(view.editor.text, "withdrawn");
        detached_reply(&mut c, &mut view, status);
        assert_eq!(view.editor.text, "detached\n\nwithdrawn");
        assert!(view.editor.has_session_bound_text());

        c.event(
            &mut view,
            &mut args,
            json!({"type":"response","command":"fork_at_entry","success":true,
                "data":{"sessionId":Uuid::new_v4(),"messages":[]}}),
        );
        assert_eq!(view.editor.text, "detached");
    }

    #[test]
    fn successful_fork_invalidates_pending_withdrawal_recovery() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View {
            session_name: Some(Uuid::new_v4().to_string()),
            ..Default::default()
        };
        let mut c = Conversation {
            withdrawal_recovery_capability: true,
            ..Default::default()
        };
        view.editor.replace("/recover-withdrawn".into());
        let mut request = Value::Null;
        assert!(
            c.start_withdrawal_recovery(&mut view, |value| {
                request = value;
                Ok(())
            })
            .unwrap()
        );
        assert!(c.withdrawal_recovery_request.is_some());

        c.event(
            &mut view,
            &mut args,
            json!({"type":"response","command":"fork_at_entry","success":true,
                "data":{"sessionId":Uuid::new_v4(),"messages":[]}}),
        );
        assert!(c.withdrawal_recovery_request.is_none());
        view.editor.replace("new child draft".into());
        let line_count = view.lines.len();
        c.event(
            &mut view,
            &mut args,
            json!({"type":"response","command":"durable_get_withdrawn_compaction_draft",
                "id":request["id"],"success":false,"error":"Stale recovery failure"}),
        );
        assert_eq!(view.lines.len(), line_count);
        assert_eq!(view.editor.text, "new child draft");
        c.acknowledge_withdrawal_draft(|_| panic!("the old recovery was invalidated"))
            .unwrap();
    }

    #[test]
    fn dequeue_restores_only_confirmed_originals_in_queue_order() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut c = Conversation::default();
        c.event(&mut view, &mut args, json!({
            "type":"response", "command":"get_state", "success":true,
            "data":{"isStreaming":true, "durableCompaction":{"version":1}}
        }));
        assert!(!c.deferred_compaction_capability);
        c.event(&mut view, &mut args, json!({"type":"agent_end"}));
        view.editor.replace("/compact".into());
        let mut compact = Value::Null;
        c.submit_compaction(&mut view, &args, |bytes| {
            compact = serde_json::from_slice(bytes).unwrap();
            Ok(())
        }).unwrap();
        let operation = Uuid::new_v4();
        c.event(&mut view, &mut args, json!({
            "type":"response", "command":"durable_compact_with_retry", "id":compact["id"],
            "success":true, "data":{"operationId":operation, "deferredInputAdmission":true}
        }));

        let mut submit = |c: &mut Conversation, view: &mut View, text, follow_up, image| {
            view.editor.replace(text);
            view.draft_images.push(pi_rs::ImageContent {
                mime_type: "image/png".into(),
                data: image,
            });
            let mut request = Value::Null;
            c.submit(view, follow_up, |bytes| {
                request = serde_json::from_slice(bytes).unwrap();
                Ok(())
            }).unwrap();
            assert_eq!(request["type"], "durable_defer_compaction_input");
            assert_eq!(request["operationId"], json!(operation));
            assert_eq!(request["streamingBehavior"], if follow_up { "followUp" } else { "steer" });
            c.event(view, &mut args, json!({
                "type":"response", "command":"durable_defer_compaction_input", "id":request["id"],
                "success":true, "data":{"submissionId":request["submissionId"], "disposition":"deferred"}
            }));
            request["submissionId"].clone()
        };
        let follow = submit(&mut c, &mut view, "deferred follow-up".into(), true, "Zg==".into());
        let steer = submit(&mut c, &mut view, "deferred steering".into(), false, "cw==".into());
        let kept = submit(&mut c, &mut view, "kept deferred".into(), true, "aw==".into());
        view.editor.replace("unfinished draft".into());
        let dequeue = |c: &mut Conversation, view: &mut View| {
            let mut clear = Value::Null;
            c.dequeue(view, |request| {
                clear = request;
                Ok(())
            })
            .unwrap();
            clear
        };
        let clear = dequeue(&mut c, &mut view);
        assert_eq!(clear["type"], "clear_queue");
        assert_eq!(clear["includeContent"], true);
        assert_eq!(clear["deferredCompaction"]["operationId"], json!(operation));
        assert_eq!(
            clear["deferredCompaction"]["submissionIds"],
            json!([follow, steer, kept])
        );
        let combined = "deferred follow-up\n\ndeferred steering\n\nkept deferred\n\nunfinished draft";
        let encoded = c
            .encode_draft_request(
                combined,
                c.deferred_drafts.iter().flat_map(|draft| &draft.message.images),
                Uuid::nil(),
                true,
            )
            .unwrap();
        assert_eq!(
            clear["deferredCompaction"]["draftRequestSize"],
            json!({"bytes":encoded.len() + 1,"hasText":true,"hasImages":true})
        );
        assert_eq!(view.editor.text, "unfinished draft");

        c.event(&mut view, &mut args, json!({
            "type":"response", "command":"clear_queue", "id":clear["id"], "success":false,
            "error":"queue busy",
            "data":{"deferredCompaction":{"operationId":operation, "submissionIds":[follow]}}
        }));
        assert_eq!(c.deferred_drafts.len(), 3);
        assert!(matches!(view.lines.last(), Some(Entry::Notice(text)) if text == "queue busy"));

        let clear = dequeue(&mut c, &mut view);
        c.event(&mut view, &mut args, json!({
            "type":"response", "command":"clear_queue", "id":clear["id"], "success":true,
            "data":{"deferredCompaction":{"operationId":Uuid::new_v4(), "submissionIds":[follow]}}
        }));
        assert_eq!(c.deferred_drafts.len(), 3);
        assert_eq!(view.editor.text, "unfinished draft");
        assert!(matches!(view.lines.last(), Some(Entry::Notice(text))
            if text == "Could not confirm deferred input withdrawal."));

        c.withdrawal_recovery_capability = true;
        let clear = dequeue(&mut c, &mut view);
        assert_eq!(clear["deferredCompaction"]["retainForRecovery"], 1);
        let reply = json!({
            "type":"response", "command":"clear_queue", "id":clear["id"], "success":true,
            "data":{
                "inputs":[
                    {"inputMode":"followUp", "content":[{"type":"text","text":"ordinary follow-up"}]},
                    {"inputMode":"steer", "content":[{"type":"text","text":"ordinary steering"}]}
                ],
                "deferredCompaction":{"operationId":operation, "submissionIds":[follow, steer],
                    "withdrawalId":clear["id"]}
            }
        });
        let line_count = view.lines.len();
        c.event(&mut view, &mut args, reply);
        assert_eq!(view.lines.len(), line_count);
        assert_eq!(c.deferred_drafts.len(), 1);
        assert_eq!(json!(c.deferred_drafts[0].submission), kept);
        let restored = "ordinary steering\n\ndeferred steering\n\nordinary follow-up\n\ndeferred follow-up\n\nunfinished draft";
        assert_eq!(view.editor.text, restored);
        assert_eq!(
            view.draft_images.iter().map(|image| image.data.as_str()).collect::<Vec<_>>(),
            ["cw==", "Zg=="]
        );

        c.acknowledge_withdrawal_draft(|ack| {
            assert_eq!(ack["operationId"], json!(operation));
            assert_eq!(ack["withdrawalId"], clear["id"]);
            Ok(())
        }).unwrap();

        c.event(&mut view, &mut args, json!({
            "type":"durable_compaction_end", "operationId":operation, "status":"Applied",
            "deferredInputs":{"operationId":operation, "submissionIds":[kept], "disposition":"activated"}
        }));
        assert!(c.deferred_drafts.is_empty());
        assert_eq!(view.editor.text, restored);
        assert_eq!(view.draft_images.len(), 2);
    }

    #[test]
    fn oversized_deferred_image_withdrawal_keeps_the_queue_and_editor() {
        use base64::Engine as _;

        let mut view = View::default();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let operation = Uuid::new_v4();
        let mut c = Conversation {
            compaction_operation: Some(operation),
            deferred_compaction_operation: Some(operation),
            withdrawal_recovery_capability: true,
            ..Conversation::default()
        };
        let mut images = Vec::new();
        for (index, mut random) in [1_u32, 2].into_iter().enumerate() {
            // Incompressible pixels keep both valid PNGs individually below
            // the RPC limit while their encoded data alone exceeds it together.
            let pixels = std::iter::repeat_with(|| {
                random ^= random << 13;
                random ^= random >> 17;
                random ^= random << 5;
                random as u8
            })
            .take(900 * 640 * 3)
            .collect();
            let pixels = image::RgbImage::from_raw(900, 640, pixels).unwrap();
            let png = pi_rs_coding_agent::coding::prepare_image_with_resize(
                image::DynamicImage::ImageRgb8(pixels),
                false,
            )
            .unwrap();
            let image = pi_rs::ImageContent {
                mime_type: "image/png".into(),
                data: base64::engine::general_purpose::STANDARD.encode(png.png),
            };
            view.editor.replace(format!("deferred {index}"));
            view.draft_images.push(image.clone());
            let mut request = Value::Null;
            c.submit(&mut view, index == 1, |bytes| {
                assert!(bytes.len() < MAX_RPC_REQUEST_BYTES);
                request = serde_json::from_slice(bytes)?;
                Ok(())
            })
            .unwrap();
            assert_eq!(request["type"], "durable_defer_compaction_input");
            c.event(&mut view, &mut args, json!({
                "type":"response", "command":"durable_defer_compaction_input",
                "id":request["id"], "success":true,
                "data":{"submissionId":request["submissionId"],"disposition":"deferred"}
            }));
            images.push(image);
        }
        assert!(images.iter().map(|image| image.data.len()).sum::<usize>() > MAX_RPC_REQUEST_BYTES);

        view.editor.replace("unfinished draft".into());
        view.editor.cursor = 3;
        let draft_attachment = pi_rs::ImageContent {
            mime_type: "image/png".into(),
            data: "YQ==".into(),
        };
        view.draft_images.push(draft_attachment.clone());
        c.dequeue(&mut view, |_| {
            panic!("oversized withdrawal must leave ordinary and deferred inputs queued")
        })
        .unwrap();

        assert_eq!(view.editor.text, "unfinished draft");
        assert_eq!(view.editor.cursor, 3);
        assert_eq!(view.draft_images, [draft_attachment]);
        assert!(c.deferred_dequeues.is_empty());
        assert_eq!(c.deferred_drafts.len(), 2);
        for (draft, original) in c.deferred_drafts.iter().zip(images) {
            assert!(draft.acknowledged);
            assert_eq!(draft.message.images, [original]);
        }
        c.acknowledge_withdrawal_draft(|_| panic!("nothing was withdrawn"))
            .unwrap();
        assert!(matches!(view.lines.last(), Some(Entry::Notice(text)) if text.contains("4 MiB")));
    }

    #[test]
    fn dequeue_acknowledges_a_saved_ordinary_only_withdrawal() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        view.editor.replace("new draft".into());
        let operation = Uuid::new_v4();
        let mut conversation = Conversation {
            compaction_operation: Some(operation),
            deferred_compaction_operation: Some(operation),
            withdrawal_recovery_capability: true,
            ..Default::default()
        };
        let mut request = Value::Null;
        conversation
            .dequeue(&mut view, |sent| {
                request = sent;
                Ok(())
            })
            .unwrap();
        assert_eq!(request["deferredCompaction"]["submissionIds"], json!([]));
        assert_eq!(request["deferredCompaction"]["retainForRecovery"], 1);
        let withdrawal = &request["id"];
        conversation.event(&mut view, &mut args, json!({
            "type":"response", "command":"clear_queue", "id":withdrawal, "success":true,
            "data":{
                "inputs":[{"inputMode":"steer","content":[{"type":"text","text":"ordinary input"}]}],
                "deferredCompaction":{
                    "operationId":operation,"submissionIds":[],"withdrawalId":withdrawal
                }
            }
        }));
        assert_eq!(view.editor.text, "ordinary input\n\nnew draft");
        let mut ack = None;
        conversation
            .acknowledge_withdrawal_draft(|request| {
                ack = Some(request);
                Ok(())
            })
            .unwrap();
        assert_eq!(
            ack,
            Some(json!({
                "type":"durable_ack_withdrawn_compaction_draft",
                "operationId":operation,"withdrawalId":withdrawal
            }))
        );
    }

    #[test]
    fn opted_in_interrupt_requires_activated_input_protection_for_queue_restore() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        view.editor.replace("unsent draft".into());
        let mut conversation = Conversation {
            deferred_compaction_opt_in: true,
            ..Default::default()
        };
        for (data, expected) in [
            (json!({"isStreaming":true}), json!({"type":"abort"})),
            (
                json!({"isStreaming":true,"durableAbortRestore":1,"durableClearQueuePreservesActivated":1}),
                json!({"type":"abort"}),
            ),
            (
                json!({"isStreaming":true,"durableAbortRestore":1,"durableAbortRestorePreservesActivated":1}),
                json!({"type":"abort","restoreQueue":true}),
            ),
        ] {
            conversation.event(
                &mut view,
                &mut args,
                json!({
                    "type":"response","command":"get_state","success":true,"data":data
                }),
            );
            let mut sent = Vec::new();
            conversation
                .interrupt(&mut view, |request| {
                    sent.push(request);
                    Ok(())
                })
                .unwrap();
            assert_eq!(sent, [expected]);
            assert_eq!(view.editor.text, "unsent draft");
        }
    }

    #[test]
    fn opted_in_escape_and_dequeue_restore_parked_inputs_to_the_editor() {
        let session = Uuid::new_v4();
        let operation = Uuid::new_v4();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        for command in ["abort", "clear_queue"] {
            let mut view = View::default();
            let mut c = Conversation {
                deferred_compaction_opt_in: true,
                ..Default::default()
            };
            c.event(
                &mut view,
                &mut args,
                json!({
                    "type":"response","command":"get_state","success":true,
                    "data":{"sessionId":session,"isStreaming":command == "abort",
                        "durableAbortRestore":1,"durableAbortRestorePreservesActivated":1,
                        "durableClearQueuePreservesActivated":1,
                        "durableDeferredCompactionInputs":{
                            "version":1,"withdrawalRecovery":1,"parkedRecovery":1,
                            "parkedInputs":command == "clear_queue"
                        }}
                }),
            );
            view.editor.replace("unsent draft".into());
            let (bytes, ..) = c
                .withdrawal_request_size(&view, std::iter::empty())
                .unwrap();
            let mut requests = Vec::new();
            let mut send = |request| {
                requests.push(request);
                Ok(())
            };
            if command == "abort" {
                c.interrupt(&mut view, &mut send).unwrap();
                c.event(&mut view, &mut args, json!({"type":"agent_end"}));
            } else {
                c.dequeue(&mut view, &mut send).unwrap();
            }
            assert_eq!(requests.len(), 1);
            let request = &requests[0];
            assert_eq!(request["type"], command);
            assert_eq!(request["recoverParkedDeferred"], 1);
            assert_eq!(
                request["draftRequestSize"],
                json!({"bytes":bytes,"hasText":true,"hasImages":false})
            );
            let withdrawal = entry_id(&request["id"]).unwrap();
            let response = json!({
                "type":"response","command":command,"id":withdrawal,"success":true,
                "data":{"parkedWithdrawal":{
                    "sessionId":session,"operationId":operation,"withdrawalId":withdrawal
                },"inputs":[{"inputMode":"followUp","content":[
                    {"type":"text","text":"parked follow-up"},
                    {"type":"image","mimeType":"image/png","data":"YWJj"}
                ]}]}
            });
            c.event(&mut view, &mut args, response.clone());
            // A duplicate response cannot restore the same input again.
            c.event(&mut view, &mut args, response);
            assert_eq!(view.editor.text, "parked follow-up\n\nunsent draft");
            assert_eq!(view.draft_images.len(), 1);
            assert_eq!(view.draft_images[0].data, "YWJj");
            assert!(view.editor.has_session_bound_text());
            assert!(!c.busy());

            c.navigation_pending = true;
            c.event(
                &mut view,
                &mut args,
                json!({"type":"response","command":"navigate_entry","success":true,
                    "data":{"sessionId":session,"messages":[{"role":"branchSummary","content":[
                        {"type":"text","text":"summary after restoring"}
                    ]}],"editorDraft":{"role":"user","content":[
                        {"type":"text","text":"historical input"}
                    ]}}
                }),
            );
            assert_eq!(view.editor.text, "parked follow-up\n\nunsent draft");
            assert_eq!(view.draft_images.len(), 1);
            assert!(view.lines.iter().any(|entry| matches!(entry,
                Entry::Summary { text, .. } if text == "summary after restoring"
            )));

            let mut acknowledgements = Vec::new();
            c.acknowledge_withdrawal_draft(|request| {
                acknowledgements.push(request);
                Ok(())
            })
            .unwrap();
            assert_eq!(
                acknowledgements,
                [json!({
                    "type":"durable_ack_withdrawn_compaction_draft",
                    "operationId":operation,"withdrawalId":withdrawal
                })]
            );
            let mut sends = Vec::new();
            c.submit(&mut view, false, |bytes| {
                sends.push(serde_json::from_slice::<Value>(bytes)?);
                Ok(())
            })
            .unwrap();
            assert_eq!(sends.len(), 1);
            assert_eq!(sends[0]["type"], "prompt");
            assert_eq!(sends[0]["message"], "parked follow-up\n\nunsent draft");
            assert_eq!(sends[0]["images"][0]["data"], "YWJj");
            assert_eq!(view.editor.text, "");
        }
    }

    #[test]
    fn recover_next_can_request_a_single_parked_input() {
        let mut c = Conversation {
            withdrawal_recovery_capability: true,
            parked_recovery_capability: true,
            ..Default::default()
        };
        let mut view = View::default();
        view.editor.replace("/recover-withdrawn next".into());
        assert!(
            c.start_withdrawal_recovery(&mut view, |request| {
                assert_eq!(request["type"], "durable_get_withdrawn_compaction_draft");
                assert_eq!(request["partialAcknowledgement"], true);
                assert_eq!(request["recoverNextParked"], 1);
                Ok(())
            })
            .unwrap()
        );
        assert!(view.editor.text.is_empty());
    }

    #[test]
    fn graph_interrupt_restores_the_queue_in_the_abort_request() {
        let mut view = View::default();
        view.editor.replace("unsent".into());
        let mut sent = None;
        let mut c = Conversation::default();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        c.event(&mut view, &mut args, json!({"type":"response","command":"get_state","success":true,"data":{"isStreaming":true,"durableAbortRestore":1}}));
        c.interrupt(&mut view, |request| {
            sent = Some(request);
            Ok(())
        })
        .unwrap();
        assert_eq!(sent, Some(json!({"type":"abort","restoreQueue":true})));
        assert_eq!(view.editor.text, "unsent");
    }

    #[test]
    fn graph_interrupt_uses_the_advertised_queue_protocol() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut c = Conversation::default();
        for (data, modern) in [
            (json!({"isStreaming":true, "durableAbortRestore":1}), true),
            (json!({"isStreaming":true}), false),
            (json!({"isStreaming":true, "durableAbortRestore":2}), false),
        ] {
            c.event(
                &mut view,
                &mut args,
                json!({"type":"response","command":"get_state","success":true,"data":data}),
            );
            assert!(c.busy());
            view.editor.replace("draft".into());
            let mut sent = Vec::new();
            c.interrupt(&mut view, |request| {
                sent.push(request);
                Ok(())
            })
            .unwrap();
            let command = if modern {
                assert_eq!(sent, [json!({"type":"abort","restoreQueue":true})]);
                "abort"
            } else {
                assert_eq!(
                    sent,
                    [
                        json!({"type":"clear_queue","includeContent":true}),
                        json!({"type":"abort"}),
                    ]
                );
                "clear_queue"
            };
            assert_eq!(view.editor.text, "draft");
            c.event(
                &mut view,
                &mut args,
                json!({
                    "type":"response", "command":command, "success":true,
                    "data":{"inputs":[
                        {"inputMode":"followUp","content":[{"type":"text","text":"later"}]},
                        {"inputMode":"steer","content":[{"type":"text","text":"first"},
                            {"type":"image","mimeType":"image/png","data":"YWJj"}]}
                    ]}
                }),
            );
            if !modern {
                c.event(
                    &mut view,
                    &mut args,
                    json!({"type":"response","command":"abort","success":true}),
                );
            }
            assert_eq!(view.editor.text, "first\n\nlater\n\ndraft");
            assert_eq!(view.draft_images.len(), 1);
            assert_eq!(view.draft_images[0].data, "YWJj");
            view.draft_images.clear();
        }
    }

    #[test]
    fn restores_untagged_inputs_by_queue_without_losing_repeated_text_or_images() {
        let input = |text, image| {
            json!({"content":[
                {"type":"text","text":text},
                {"type":"image","mimeType":"image/png","data":image}
            ]})
        };
        let mut view = View::default();
        view.editor.replace("draft".into());
        let mut data = json!({
            "steering":["first", "", "same"],
            "followUp":["later", "same"],
            "inputs":[
                input("later","MQ=="), input("first","Mg=="), input("","Mw=="),
                input("same","NA=="), input("same","NQ==")
            ]
        });
        Conversation::default().restore_withdrawn_draft(&mut view, queue_draft(&data, Vec::new()));
        assert_eq!(view.editor.text, "first\n\nsame\n\nlater\n\nsame\n\ndraft");
        let images = |v: &View| {
            v.draft_images
                .iter()
                .map(|image| image.data.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(images(&view), ["Mg==", "Mw==", "NA==", "MQ==", "NQ=="]);

        // An incomplete match must not discard any original payload.
        data["steering"][2] = json!("unknown");
        let mut view = View::default();
        Conversation::default().restore_withdrawn_draft(&mut view, queue_draft(&data, Vec::new()));
        assert_eq!(view.editor.text, "later\n\nfirst\n\nsame\n\nsame");
        assert_eq!(images(&view), ["MQ==", "Mg==", "Mw==", "NA==", "NQ=="]);
    }

    #[test]
    fn compaction_interrupt_does_not_fallback_to_graph_abort() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut c = Conversation::default();
        let operation = Uuid::new_v4();
        c.event(&mut view, &mut args, json!({"type":"response","command":"get_state","success":true,"data":{"durableCompaction":{"version":1,"operationId":operation}}}));
        view.editor.replace("unsent".into());
        c.interrupt(&mut view, |_| {
            panic!("older companion must not receive graph abort")
        })
        .unwrap();
        assert!(c.busy());
        assert_eq!(view.editor.text, "unsent");
        assert!(view.lines.iter().any(
            |line| matches!(line, Entry::Notice(text) if text.contains("cannot safely cancel"))
        ));
        c.compaction_operation = None;
        c.compaction_request = Some(Uuid::new_v4());
        c.interrupt(&mut view, |_| {
            panic!("cannot cancel before operation ID is known")
        })
        .unwrap();
        assert_eq!(view.editor.text, "unsent");
    }

    #[test]
    fn compaction_rejection_restores_command_and_later_draft() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut c = Conversation::default();
        c.event(&mut view, &mut args, json!({"type":"response","command":"get_state","success":true,"data":{"durableCompaction":{"version":1,"operationId":null}}}));
        view.editor.replace("/compact rules".into());
        let mut request = Value::Null;
        c.submit_compaction(&mut view, &args, |bytes| {
            request = serde_json::from_slice(bytes).unwrap();
            Ok(())
        })
        .unwrap();
        view.editor.replace("later draft".into());
        c.event(&mut view, &mut args, json!({"type":"response","command":"durable_compact_with_retry","id":request["id"],"success":false,"error":"busy"}));
        assert!(!c.busy());
        assert_eq!(view.editor.text, "/compact rules\n\nlater draft");
    }

    #[test]
    fn startup_compaction_end_keeps_the_retry_from_an_already_settled_snapshot() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let state = json!({
            "type":"response","command":"get_state","success":true,"data":{
                "isStreaming":true,"durableCompaction":{"version":1,"operationId":null},
                "durableModelRetry":{"at":42,"attempt":1,"maxAttempts":3}
            }
        });
        let end = json!({
            "type":"durable_compaction_end","operationId":Uuid::new_v4(),"status":"Applied"
        });
        for frames in [[end.clone(), state.clone()], [state, end]] {
            let mut view = View::default();
            let mut conversation = Conversation {
                awaiting_history: true,
                ..Default::default()
            };
            for frame in frames {
                conversation.event(&mut view, &mut args, frame);
            }
            assert!(view.lines.is_empty());
            conversation.event(
                &mut view,
                &mut args,
                json!({
                    "type":"response","command":"get_messages","success":true,"data":{"messages":[]}
                }),
            );
            assert!(conversation.busy());
            assert_eq!(view.durable_retry.map(|retry| retry.deadline_ms), Some(42));
            assert!(matches!(view.lines.as_slice(), [Entry::Notice(text)]
                if text == "Compaction completed."));
        }
    }

    #[test]
    fn startup_compaction_end_keeps_newer_operation_and_retry_status() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut c = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let old = Uuid::new_v4();
        let current = Uuid::new_v4();
        c.event(&mut view, &mut args, json!({"type":"durable_compaction_end","operationId":old,"status":"Applied","error":null}));
        c.event(&mut view, &mut args, json!({"type":"response","command":"get_state","success":true,"data":{"durableCompaction":{"version":1,"operationId":current,"cancelWaiting":true},"durableCompactionRetry":{"at":42}}}));
        c.event(&mut view, &mut args, json!({"type":"response","command":"get_messages","success":true,"data":{"messages":[]}}));
        assert_eq!(c.compaction_operation, Some(current));
        assert!(c.busy());
        assert_eq!(view.durable_retry.map(|w| w.deadline_ms), Some(42));
        assert!(
            !view
                .lines
                .iter()
                .any(|line| matches!(line, Entry::Notice(text) if text == "Compaction completed."))
        );
        let count = view.lines.len();
        c.event(&mut view, &mut args, json!({"type":"durable_compaction_end","operationId":Uuid::new_v4(),"status":"Applied","error":null}));
        assert_eq!(view.lines.len(), count);
        assert_eq!(c.compaction_operation, Some(current));
    }

    #[test]
    fn startup_tracks_deferred_turn_retry_and_settlement_before_history() {
        let clear = json!({"type":"durable_model_retry","window":null});
        let aborted = json!({"type":"agent_end","success":false});
        for (tail, expected_attempt, active) in [
            (vec![], Some(2), true),
            (vec![clear.clone()], None, true),
            (vec![clear, aborted], None, false),
        ] {
            let mut args = Cli::try_parse_from(["pi"]).unwrap();
            let mut view = View::default();
            let mut conversation = Conversation {
                awaiting_history: true,
                deferred_compaction_opt_in: true,
                ..Default::default()
            };
            let operation = Uuid::new_v4();
            let previous = Uuid::new_v4();
            for event in [
                json!({"type":"durable_compaction_end","operationId":previous,"status":"Aborted"}),
                json!({
                    "type":"response", "command":"get_state", "success":true,
                    "data":{
                        "isStreaming":false, "durableAbortRestore":1,
                        "durableAbortRestorePreservesActivated":1,
                        "durableCompaction":{"version":1,"operationId":operation,"cancelWaiting":true},
                        "durableCompactionRetry":{"at":1,"attempt":3,"maxAttempts":3}
                    }
                }),
                json!({"type":"durable_compaction_retry","operationId":operation,"window":null}),
                json!({
                    "type":"durable_compaction_end","operationId":operation,"status":"Applied",
                    "deferredInputs":{"operationId":operation,"disposition":"activated","submissionIds":[Uuid::new_v4()]}
                }),
                json!({"type":"agent_start"}),
                json!({"type":"durable_model_retry","window":{"at":2,"attempt":1,"maxAttempts":3}}),
                json!({"type":"durable_model_retry","window":null}),
                json!({"type":"durable_model_retry","window":{"at":3,"attempt":2,"maxAttempts":3}}),
            ]
            .into_iter()
            .chain(tail)
            {
                conversation.event(&mut view, &mut args, event);
            }
            let expected_retry = expected_attempt.map(|attempt| RetryWindow {
                deadline_ms: 3,
                attempts: Some((attempt, 3)),
            });
            assert!(conversation.compaction_operation.is_none());
            assert_eq!(conversation.busy(), active);
            assert_eq!(view.durable_retry, expected_retry);
            assert!(view.lines.is_empty());

            conversation.event(
                &mut view,
                &mut args,
                json!({
                    "type":"response","command":"get_messages","success":true,"data":{"messages":[]}
                }),
            );
            assert_eq!(conversation.busy(), active);
            assert_eq!(view.durable_retry, expected_retry);
            assert!(matches!(view.lines.as_slice(), [Entry::Notice(text)]
                if text == "Compaction completed."));
        }
    }

    #[test]
    fn startup_interrupt_restores_a_parked_follow_up_once() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            deferred_compaction_opt_in: true,
            ..Default::default()
        };
        let session = Uuid::new_v4();
        let operation = Uuid::new_v4();
        let running = Uuid::new_v4();
        let prompt =
            json!({"role":"user","content":[{"type":"text","text":"started deferred input"}]});
        conversation.event(&mut view, &mut args, json!({
            "type":"response","command":"get_state","success":true,"data":{
                "sessionId":session,"isStreaming":false,"durableAbortRestore":1,
                "durableAbortRestorePreservesActivated":1,"durableClearQueuePreservesActivated":1,
                "durableCompaction":{"version":1,"operationId":operation,"cancelWaiting":true},
                "durableDeferredCompactionInputs":{"version":1,"operationId":operation,
                    "terminalStatus":true,"statusQuery":true,"withdrawalRecovery":1,"parkedRecovery":1}
            }
        }));

        view.editor.replace("parked follow-up".into());
        let mut deferred = Value::Null;
        conversation
            .submit(&mut view, true, |bytes| {
                deferred = serde_json::from_slice(bytes)?;
                Ok(())
            })
            .unwrap();
        assert_eq!(deferred["type"], "durable_defer_compaction_input");
        let follow_up = &deferred["submissionId"];
        let unsent_draft = "未送信の下書き\n\"quoted\"";
        view.editor.replace(unsent_draft.into());
        for event in [
            json!({
                "type":"response","command":"durable_defer_compaction_input","id":follow_up,
                "success":true,"data":{"disposition":"deferred","submissionId":follow_up}
            }),
            json!({
                "type":"durable_compaction_end","operationId":operation,"status":"Applied",
                "deferredInputs":{"operationId":operation,"disposition":"activated",
                    "submissionIds":[running, follow_up]}
            }),
            json!({"type":"agent_start"}),
            json!({
                "type":"message_start","durableSubmissionId":running,
                "durableUserEventSequence":1,"message":prompt
            }),
            json!({"type":"durable_model_retry","window":{"at":3,"attempt":2,"maxAttempts":3}}),
        ] {
            conversation.event(&mut view, &mut args, event);
        }
        assert!(conversation.awaiting_history);
        assert!(conversation.busy());
        assert!(conversation.deferred_drafts.is_empty());
        assert_eq!(view.editor.text, unsent_draft);
        assert_eq!(
            view.durable_retry.and_then(|retry| retry.attempts),
            Some((2, 3))
        );

        let mut requests = Vec::new();
        conversation
            .interrupt(&mut view, |request| {
                requests.push(request);
                Ok(())
            })
            .unwrap();
        let [request] = requests.as_slice() else {
            panic!("expected one generation abort, got {requests:?}");
        };
        let withdrawal = entry_id(&request["id"]).unwrap();
        assert!(!withdrawal.is_nil());
        let pending_follow_up = json!({
            "type": "prompt",
            "id": Uuid::nil(),
            "message": unsent_draft,
            "images": [],
            "streamingBehavior": "followUp"
        });
        // Count the encoded bytes of the current draft, including the RPC newline.
        let draft_bytes = serde_json::to_vec(&pending_follow_up).unwrap().len() + 1;
        assert_eq!(
            *request,
            json!({
                "type": "abort",
                "restoreQueue": true,
                "recoverParkedDeferred": 1,
                "id": withdrawal,
                "draftRequestSize": {"bytes": draft_bytes, "hasText": true, "hasImages": false}
            })
        );

        for event in [
            json!({"type":"durable_model_retry","window":null}),
            json!({"type":"agent_end","success":false}),
            json!({
                "type":"response","command":"abort","id":withdrawal,"success":true,
                "data":{"parkedWithdrawal":{
                    "sessionId":session,"operationId":operation,"withdrawalId":withdrawal
                },"inputs":[{"inputMode":"followUp","content":[
                    {"type":"text","text":"parked follow-up"}
                ]}]}
            }),
        ] {
            conversation.event(&mut view, &mut args, event);
        }
        let restored_draft = format!("parked follow-up\n\n{unsent_draft}");
        assert_eq!(view.editor.text, restored_draft);
        assert!(!conversation.busy());
        assert_eq!(view.durable_retry, None);

        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"response","command":"get_messages","success":true,
                "data":{"messages":[prompt],"durableUserEventWatermark":1}
            }),
        );
        assert_eq!(view.editor.text, restored_draft);
        assert!(conversation.deferred_drafts.is_empty());
        assert!(!conversation.busy());
        assert_eq!(view.durable_retry, None);
        assert!(
            matches!(view.lines.as_slice(), [Entry::Notice(_), Entry::User(_), Entry::Notice(text)]
            if text == "Compaction completed.")
        );
    }

    #[test]
    fn legacy_identical_history_and_live_input_are_both_retained() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let message =
            json!({"role":"user","content":[{"type":"text","text":"same"}],"timestamp":0});
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"message_start","message":message}),
        );
        conversation.event(&mut view, &mut args, json!({"type":"response","command":"get_messages","success":true,"data":{"messages":[message]}}));
        assert_eq!(
            view.lines
                .iter()
                .filter(|row| matches!(row, Entry::User(_)))
                .count(),
            2
        );
    }

    #[test]
    fn assistant_after_snapshot_is_retained_even_if_frame_arrives_first() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let message = json!({"role":"assistant","content":[{"type":"text","text":"answer"}],"timestamp":0,"stopReason":"stop"});
        conversation.event(&mut view, &mut args, json!({"type":"message_end","message":message,"durableCommitted":true,"durableAssistantEventSequence":1}));
        conversation.event(&mut view, &mut args, json!({"type":"response","command":"get_messages","success":true,"data":{"messages":[],"durableUserEventWatermark":0,"durableAssistantEventWatermark":0}}));
        assert_eq!(
            view.lines
                .iter()
                .filter(|row| matches!(row, Entry::Assistant(_)))
                .count(),
            1
        );
    }

    #[test]
    fn snapshot_tool_call_suppresses_later_assistant_by_operation_identity() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let invocation = pi_rs::Invocation {
            operation_id: Uuid::new_v4(),
            call: pi_rs::ToolCall {
                id: "call".into(),
                name: "edit".into(),
                arguments: "{}".into(),
            },
        };
        let message = json!({"role":"assistant","content":[{"type":"text","text":"same"}],"durableInvocations":[invocation]});
        conversation.event(&mut view, &mut args, json!({"type":"response","command":"get_messages","success":true,"data":{"messages":[message],"durableUserEventWatermark":0}}));
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"message_end","message":message,"durableCommitted":true,"durableAssistantEventSequence":1}),
        );
        let distinct = pi_rs::Invocation {
            operation_id: Uuid::new_v4(),
            ..invocation
        };
        let other = json!({"role":"assistant","content":[{"type":"text","text":"same"}],"durableInvocations":[distinct]});
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"message_end","message":other,"durableCommitted":true}),
        );
        assert_eq!(
            view.lines
                .iter()
                .filter(|row| matches!(row, Entry::Assistant(_)))
                .count(),
            2
        );
        assert_eq!(
            view.lines
                .iter()
                .filter(|row| matches!(row, Entry::Tool { .. }))
                .count(),
            2
        );
    }

    #[test]
    fn snapshot_answer_suppresses_later_event_by_answer_identity() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let message = json!({"role":"assistant","content":[{"type":"text","text":"same"}],"timestamp":0,"stopReason":"stop"});
        let covered = Uuid::new_v4();
        let distinct = Uuid::new_v4();
        conversation.event(&mut view, &mut args, json!({"type":"response","command":"get_messages","success":true,"data":{"messages":[message],"durableUserEventWatermark":0,"durablePendingVisibleAnswerIds":[covered]}}));
        conversation.event(&mut view, &mut args, json!({"type":"message_end","message":message,"durableCommitted":true,"durableAnswerId":covered}));
        conversation.event(&mut view, &mut args, json!({"type":"message_end","message":message,"durableCommitted":true,"durableAnswerId":distinct}));
        assert_eq!(
            view.lines
                .iter()
                .filter(|row| matches!(row, Entry::Assistant(_)))
                .count(),
            2
        );
    }

    #[test]
    fn snapshot_occurrence_suppresses_late_committed_answer_but_not_distinct_equal_answer() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let id = Uuid::new_v4();
        let other = Uuid::new_v4();
        let message = json!({"role":"assistant","content":[{"type":"text","text":"same"}],"durableMessageId":id});
        conversation.event(&mut view, &mut args, json!({"type":"response","command":"get_messages","success":true,"data":{"messages":[message],"durableAssistantEventWatermark":0}}));
        conversation.event(&mut view, &mut args, json!({"type":"message_end","message":message,"durableCommitted":true,"durableAssistantEventSequence":1}));
        let distinct = json!({"role":"assistant","content":[{"type":"text","text":"same"}],"durableMessageId":other});
        conversation.event(&mut view, &mut args, json!({"type":"message_end","message":distinct,"durableCommitted":true,"durableAssistantEventSequence":2}));
        assert_eq!(
            view.lines
                .iter()
                .filter(|row| matches!(row, Entry::Assistant(_)))
                .count(),
            2
        );
    }

    #[test]
    fn transient_assistant_is_not_deduplicated_against_equal_history() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let message = json!({"role":"assistant","content":[{"type":"text","text":"same"}],"timestamp":0,"stopReason":"error"});
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"message_end","message":message,"durableCommitted":false}),
        );
        conversation.event(&mut view, &mut args, json!({"type":"response","command":"get_messages","success":true,"data":{"messages":[message],"durableUserEventWatermark":0,"durableAssistantEventWatermark":1}}));
        assert_eq!(
            view.lines
                .iter()
                .filter(|row| matches!(row, Entry::Assistant(_)))
                .count(),
            2
        );
    }

    #[test]
    fn committed_assistant_is_not_replayed_after_history() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let message = json!({"role":"assistant","content":[{"type":"text","text":"done"}],"timestamp":0,"stopReason":"stop"});
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"message_end","message":message,"durableCommitted":true,"durableAssistantEventSequence":1}),
        );
        conversation.event(&mut view, &mut args, json!({"type":"response","command":"get_messages","success":true,"data":{"messages":[message],"durableUserEventWatermark":0,"durableAssistantEventWatermark":1}}));
        assert_eq!(
            view.lines
                .iter()
                .filter(|row| matches!(row, Entry::Assistant(_)))
                .count(),
            1
        );
    }

    #[test]
    fn snapshot_input_suppresses_later_event_by_submission_identity() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.tui_mode = Some(TuiMode::Regular);
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let message =
            json!({"role":"user","content":[{"type":"text","text":"same"}],"timestamp":0});
        let covered = Uuid::new_v4();
        let distinct = Uuid::new_v4();
        conversation.event(&mut view, &mut args, json!({"type":"response","command":"get_messages","success":true,"data":{"messages":[message],"durableUserEventWatermark":0,"durablePendingVisibleInputIds":[covered]}}));
        conversation.event(&mut view, &mut args, json!({"type":"message_start","message":message,"durableUserEventSequence":1,"durableSubmissionId":covered}));
        conversation.event(&mut view, &mut args, json!({"type":"message_start","message":message,"durableUserEventSequence":2,"durableSubmissionId":distinct}));
        assert_eq!(
            view.lines
                .iter()
                .filter(|row| matches!(row, Entry::User(_)))
                .count(),
            2
        );
    }

    #[test]
    fn history_overlap_preserves_user_assistant_user_order() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.tui_mode = Some(TuiMode::Regular);
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let first = json!({"role":"user","content":[{"type":"text","text":"first"}],"timestamp":0});
        let answer = json!({"role":"assistant","content":[{"type":"text","text":"answer"}],"timestamp":0,"stopReason":"stop"});
        let last = json!({"role":"user","content":[{"type":"text","text":"last"}],"timestamp":0});
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"message_start","message":first,"durableUserEventSequence":1}),
        );
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"message_end","message":answer,"durableCommitted":true,"durableAssistantEventSequence":1}),
        );
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"message_start","message":last,"durableUserEventSequence":2}),
        );
        let later = json!({"role":"user","content":[{"type":"text","text":"later"}],"timestamp":0});
        conversation.event(&mut view, &mut args, json!({"type":"response","command":"get_messages","success":true,"data":{"messages":[first,answer,last,later],"durableUserEventWatermark":2,"durableAssistantEventWatermark":1}}));
        assert_eq!(view.lines.len(), 4);
        assert!(matches!(view.lines[0], Entry::User(_)));
        assert!(matches!(view.lines[1], Entry::Assistant(_)));
        assert!(matches!(view.lines[2], Entry::User(_)));
    }

    #[test]
    fn history_overlap_includes_watermarked_user_after_assistant() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.tui_mode = Some(TuiMode::Regular);
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let assistant = json!({"role":"assistant","content":[{"type":"text","text":"answer"}],"timestamp":0,"stopReason":"stop"});
        let user = json!({"role":"user","content":[{"type":"text","text":"next"}],"timestamp":0});
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"message_end","message":assistant,"durableCommitted":true,"durableAssistantEventSequence":1}),
        );
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"message_start","message":user,"durableUserEventSequence":1}),
        );
        conversation.event(&mut view, &mut args, json!({"type":"response","command":"get_messages","success":true,"data":{"messages":[assistant,{"role":"toolResult"},user],"durableUserEventWatermark":1,"durableAssistantEventWatermark":1}}));
        assert_eq!(view.lines.len(), 2);
    }

    #[test]
    fn history_watermark_distinguishes_identical_user_messages() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.tui_mode = Some(TuiMode::Regular);
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let message =
            json!({"role":"user","content":[{"type":"text","text":"same"}],"timestamp":0});
        for sequence in [1, 2] {
            conversation.event(&mut view, &mut args, json!({"type":"message_start", "message":message, "durableUserEventSequence":sequence}));
        }
        assert!(view.lines.is_empty());
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"response", "command":"get_messages", "success":true,
            "data":{"messages":[message],"durableUserEventWatermark":1}}),
        );
        assert_eq!(
            view.lines
                .iter()
                .filter(|entry| matches!(entry, Entry::User(_)))
                .count(),
            2
        );
    }

    #[test]
    fn retry_border_reserves_two_cells_for_a_single_regional_indicator() {
        let theme = Theme::parse(include_str!("../../assets/themes/dark.json"), None).unwrap();
        let mut view = View::default();
        let status = "🇯";
        assert_eq!(view.input_border(status, 4, &theme).spans[0].text, "🇯──");
        view.durable_retry = RetryWindow::read(&json!({"at": 1}));
        let border = view.input_border(status, 4, &theme);
        assert_eq!(border.spans[0].text, status);
        assert_eq!(border.spans[1].text, "──");
    }

    #[test]
    fn retry_attempts_follow_the_snapshot_and_live_window_without_hiding_cancel() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation::default();
        let keys = Keys::default();
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"response", "command":"get_state", "success":true,
                "data":{"isStreaming":true,"durableModelRetry":{"at":1,"attempt":1,"maxAttempts":3}}
            }),
        );
        for mode in [TuiMode::Regular, TuiMode::Fullscreen] {
            args.tui_mode = Some(mode);
            let status = |width| {
                view.border_status(&args, conversation.busy(), Instant::now(), width, &keys)
            };
            let full = status(80);
            assert!(full.contains("再試行待ち (1/3) 0s"), "{full}");
            let width = text_width(&full);
            assert!(status(width).contains("(1/3)"));
            let narrow = status(width - 1);
            assert!(!narrow.contains("(1/3)"));
            assert!(
                narrow.contains("0s") && narrow.contains("Escで取消"),
                "{narrow}"
            );
        }
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"durable_model_retry","window":{"at":2,"attempt":2,"maxAttempts":3}
            }),
        );
        assert!(
            view.border_status(&args, true, Instant::now(), 80, &keys)
                .contains("(2/3)")
        );
        for window in [
            json!({"at":3}),
            json!({"at":3,"attempt":1}),
            json!({"at":3,"attempt":0,"maxAttempts":3}),
            json!({"at":3,"attempt":4,"maxAttempts":3}),
            json!({"at":3,"attempt":1,"maxAttempts":u64::MAX}),
        ] {
            conversation.event(
                &mut view,
                &mut args,
                json!({"type":"durable_model_retry","window":window}),
            );
            assert_eq!(
                view.durable_retry,
                Some(RetryWindow {
                    deadline_ms: 3,
                    attempts: None
                })
            );
        }
    }

    #[test]
    fn retry_status_recovers_then_follows_live_events() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation::default();
        let keys = Keys::default();
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"response", "command":"get_state", "success":true,
                "data":{"isStreaming":true,"durableModelRetry":{"from":0,"at":1}}
            }),
        );
        for mode in [TuiMode::Regular, TuiMode::Fullscreen] {
            args.tui_mode = Some(mode);
            let status = view.border_status(&args, conversation.busy(), Instant::now(), 80, &keys);
            assert!(status.contains("再試行待ち 0s"), "{status}");
            assert!(status.contains("Escで取消"), "{status}");
            for palette in [
                include_str!("../../assets/themes/dark.json"),
                include_str!("../../assets/themes/light.json"),
            ] {
                let theme = Theme::parse(palette, None).unwrap();
                let border = view.input_border(&status, 80, &theme);
                assert_eq!(border.spans[0].color, theme.color("warning"));
                assert_eq!(border.spans[1].color, theme.color("border"));
            }
        }
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"durable_model_retry","window":null}),
        );
        assert!(conversation.busy());
        assert!(!view.working_phase().contains("再試行"));
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"durable_model_retry","window":{"from":2,"at":3}}),
        );
        assert_eq!(
            view.durable_retry,
            Some(RetryWindow {
                deadline_ms: 3,
                attempts: None
            })
        );
        conversation.event(&mut view, &mut args, json!({"type":"agent_end"}));
        assert!(!conversation.busy());
        assert_eq!(view.durable_retry, None);
        assert!(view.lines.is_empty());
    }

    #[test]
    fn keybinding_warning_survives_history_loading() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.tui_mode = Some(TuiMode::Regular);
        let mut view = View::default();
        let mut conversation = Conversation {
            keybindings_warning: Some("Invalid keybindings file fixture".into()),
            ..Default::default()
        };
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"response", "command":"get_state", "success":true,
                "data":{"sessionId":"00000000-0000-0000-0000-000000000001"}
            }),
        );
        view.append("Warning: Invalid keybindings file fixture");
        assert_eq!(view.lines.len(), 2); // session and warning are visible before history
        // Simulate an earlier regular-screen draw before the delayed history reply.
        view.regular.started = true;
        view.regular.committed = view.lines.len();
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"response", "command":"get_messages", "success":true,
                "data":{"messages":[
                    {"role":"user","content":[{"type":"text","text":"first saved message"}]},
                    {"role":"user","content":[{"type":"text","text":"second saved message"}]},
                    {"role":"user","content":[{"type":"text","text":"third saved message"}]}
                ]}
            }),
        );
        assert_eq!(view.regular.committed, 2);
        assert!(!view.regular.redraw);
        assert_eq!(
            view.lines
                .iter()
                .filter(|entry| matches!(entry, Entry::User(_)))
                .count(),
            3
        );
        assert_eq!(
            view.lines
                .iter()
                .filter(|entry| matches!(entry,
            Entry::Notice(text) if text.contains("Warning: Invalid keybindings file fixture")))
                .count(),
            1
        );
    }

    #[test]
    fn history_error_releases_buffered_events() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        conversation.event(&mut view, &mut args, json!({"type":"message_start", "message":{"role":"user","content":[{"type":"text","text":"pending input"}]}}));
        assert!(view.lines.is_empty());
        conversation.event(&mut view, &mut args, json!({"type":"response", "command":"get_messages", "success":false, "error":"history unavailable"}));
        assert!(!conversation.awaiting_history);
        assert!(conversation.pending_events.is_empty());
        assert!(
            view.lines
                .iter()
                .any(|entry| matches!(entry, Entry::User(_)))
        );
        assert!(view.lines.iter().any(
            |entry| matches!(entry, Entry::Notice(text) if text.contains("history unavailable"))
        ));
    }

    #[test]
    fn foreground_transcript_names_running_tool_before_first_output() {
        let lines = foreground_transcript(
            &json!({
                "messages": [{"role":"user","content":"child prompt"}],
                "activeTool": "bash",
                "toolProgress": {"state":"running","partial":{"content":[]}}
            }),
            &mut Vec::new(),
        );
        assert!(matches!(
            lines.last(),
            Some(TranscriptLine::Text { text, color: "toolTitle" })
                if text == "Tool · bash (running)"
        ));
    }

    #[test]
    fn foreground_transcript_restores_quiet_calls_and_pairs_each_saved_result() {
        let png = foreground_test_png();
        let plain_json =
            r#"{"data":{"content":[{"type":"image","data":"AA=="}]},"attachments":[]}"#;
        let mut images = Vec::new();
        let lines = foreground_transcript(
            &json!({
                "messages": [
                    {"role":"assistant","content":"","calls":[
                        {"id":"reused","name":"read","arguments":"{\"path\":\"empty.txt\"}"},
                        {"id":"image","name":"read","arguments":"{\"path\":\"sample.png\"}"}
                    ]},
                    {"role":"tool","call_id":"reused","content":"","is_structured":false},
                    {"role":"tool","call_id":"image","content":"","contentBlocks":[
                        {"type":"text","text":"before image"},
                        {"type":"image","data":png,"mimeType":"image/png"},
                        {"type":"text","text":"after image"}
                    ]},
                    {"role":"assistant","content":"","calls":[
                        {"id":"reused","name":"read","arguments":"{\"path\":\"plain.json\"}"}
                    ]},
                    {"role":"tool","call_id":"reused","content":"","is_structured":false,"contentBlocks":[
                        {"type":"text","text":plain_json}
                    ]},
                    {"role":"assistant","content":"saved answer"}
                ],
                "activeTool":null, "toolProgress":null,
            }),
            &mut images,
        );
        let rendered: Vec<_> = lines
            .iter()
            .map(|line| match line {
                TranscriptLine::Text { text, .. } => text.as_str(),
                TranscriptLine::Image { placeholder, .. } => placeholder.as_str(),
            })
            .collect();
        assert_eq!(
            rendered,
            [
                "Tool · read empty.txt",
                "Tool · read sample.png",
                "before image",
                "[image · image/png]",
                "after image",
                "Tool · read plain.json",
                plain_json,
                "Assistant",
                "saved answer",
            ]
        );
        assert_eq!(images.len(), 1);
    }

    #[test]
    fn foreground_transcript_keeps_empty_results_without_their_calls() {
        let lines = foreground_transcript(
            &json!({
                "messages": [
                    {"role":"tool","call_id":"older-native-call","content":"","is_structured":false},
                    {"role":"tool","call_id":"older-block-call","content":"",
                        "contentBlocks":[{"type":"text","text":""}]},
                    {"role":"assistant","content":"saved answer"}
                ]
            }),
            &mut Vec::new(),
        );
        let text: Vec<_> = lines
            .iter()
            .map(|line| match line {
                TranscriptLine::Text { text, color } => (text.as_str(), *color),
                TranscriptLine::Image { .. } => panic!("unexpected image"),
            })
            .collect();
        assert_eq!(
            text,
            [
                ("Tool · no output", "toolTitle"),
                ("Tool · no output", "toolTitle"),
                ("Assistant", "muted"),
                ("saved answer", "text"),
            ]
        );
    }

    #[test]
    fn foreground_transcript_keeps_wrapped_image_payload_out_of_text() {
        let png = foreground_test_png();
        let outcome = pi_rs::Outcome::Structured {
            data: json!({"content":[{"type":"image","data":png,"mimeType":"image/png"}]}),
            attachments: vec![],
        };
        let body = format!(
            "{}\n[WARN metadata_truncated] tool result metadata exceeded 65536 bytes",
            outcome.tool_content()
        );
        let lines = foreground_transcript(
            &json!({
                "messages":[{"role":"tool","content":"","contentBlocks":[
                    {"type":"text","text":body},
                    {"type":"text","text":"after block"}
                ]}]
            }),
            &mut Vec::new(),
        );
        assert!(matches!(
            lines.as_slice(),
            [
                TranscriptLine::Text { text: label, .. },
                TranscriptLine::Image { placeholder, .. },
                TranscriptLine::Text { text: diagnostic, .. },
                TranscriptLine::Text { text: tail, .. }
            ] if label == "Tool"
                && placeholder == "[image · image/png]"
                && diagnostic.contains("metadata_truncated")
                && tail == "after block"
        ));
    }

    #[test]
    fn foreground_transcript_marks_the_saved_call_when_progress_is_null() {
        let lines = foreground_transcript(
            &json!({
                "messages":[{"role":"assistant","content":"","calls":[
                    {"id":"quiet","name":"read","arguments":"{\"path\":\"empty.txt\"}"}
                ]}],
                "activeTool":"read",
                "activeToolCallId":"quiet",
                "toolProgress":null,
            }),
            &mut Vec::new(),
        );
        assert!(matches!(
            lines.as_slice(),
            [TranscriptLine::Text { text, color: "toolTitle" }]
                if text == "Tool · read empty.txt (running)"
        ));
    }

    #[test]
    fn foreground_transcript_keeps_checkpointable_tool_progress() {
        let lines = foreground_transcript(
            &json!({"toolProgress": {"partial": {"text": "checkpoint saved"}}}),
            &mut Vec::new(),
        );
        assert!(matches!(
            lines.as_slice(),
            [
                TranscriptLine::Text { text: label, color: "muted" },
                TranscriptLine::Text { text, color: "toolOutput" },
            ] if label == "Tool" && text == "checkpoint saved"
        ));
    }

    fn foreground_test_png() -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(include_bytes!(
            "../../tests/fixtures/gemini-decision-images/sample.png"
        ))
    }

    #[test]
    fn foreground_user_images_use_the_parent_image_settings() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View {
            graphics: Renderer::test_with_protocol(Some(images::Protocol::Kitty)),
            ..View::default()
        };
        let mut conversation = Conversation::default();
        let child = Uuid::new_v4();
        conversation.open_foreground_view(&mut view, child);
        let mut request = Value::Null;
        conversation
            .refresh_foreground_view(|frame| {
                request = frame;
                Ok(())
            })
            .unwrap();

        let png = foreground_test_png();
        let native = |text: &str| {
            json!(pi_rs::Message::UserWithImages {
                content: text.into(),
                images: vec![pi_rs::ImageContent {
                    data: png.clone(),
                    mime_type: "image/png".into(),
                }],
            })
        };
        let mut ordered = native("fallback text");
        ordered["contentBlocks"] = json!([
            {"type":"image","data":png,"mimeType":"image/png"},
            {"type":"text","text":"ordered text"}
        ]);
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"response","command":"get_foreground_subagent","id":request["id"],
                "success":true,"data":{"conversationId":child,"messages":[
                    native("native text"), native(""), ordered
                ]}
            }),
        );
        assert_eq!(
            conversation
                .foreground_viewer
                .as_ref()
                .unwrap()
                .images
                .len(),
            3
        );

        let theme = Theme::system();
        let keys = Keys::default();
        let settings = tempfile::tempdir().unwrap();
        let path = settings.path().join("settings.json");
        for show_images in [true, false] {
            let content = json!({"terminal":{"showImages":show_images,"imageWidthCells":1}});
            std::fs::write(&path, content.to_string()).unwrap();
            args.settings =
                crate::config::Settings::load_from_paths(settings.path(), false, &path).unwrap();
            let rows = view.regular_overlay(&args, &theme, 100, 48, 50, &keys).rows;
            assert_eq!(rows.iter().any(|row| row.image.is_some()), show_images);
            let text = rows
                .iter()
                .flat_map(|row| &row.spans)
                .map(|span| span.text.as_str())
                .collect::<String>();
            assert!(!text.contains(png.as_str()));
            assert!(!text.contains("fallback text"));
            if show_images {
                assert!(text.contains("Usernative textUserUserordered text"));
                assert!(!text.contains("[image · image/png]"));
            } else {
                assert!(text.contains(concat!(
                    "Usernative text[image · image/png]",
                    "User[image · image/png]",
                    "User[image · image/png]ordered text",
                )));
                assert_eq!(text.matches("[image · image/png]").count(), 3);
            }
        }
    }

    #[test]
    fn foreground_completed_tool_image_uses_the_parent_image_settings() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View {
            graphics: Renderer::test_with_protocol(Some(images::Protocol::Kitty)),
            ..View::default()
        };
        let mut conversation = Conversation::default();
        let child = Uuid::new_v4();
        conversation.open_foreground_view(&mut view, child);
        let mut request = Value::Null;
        conversation
            .refresh_foreground_view(|value| {
                request = value;
                Ok(())
            })
            .unwrap();

        let png = foreground_test_png();
        let outcome = pi_rs::Outcome::Structured {
            data: json!({"content": [
                {"type":"text","text":"before image"},
                {"type":"image","data":png,"mimeType":"image/png"},
                {"type":"text","text":"after image"}
            ]}),
            attachments: vec![],
        };
        let mut result = outcome.tool_content();
        result.push_str("\r\n[WARN metadata_truncated] tool result metadata exceeded 65536 bytes");
        let plain_json = r#"{"data":{"content":[{"type":"image","mimeType":"image/png","data":"AA=="}]},"status":"pending"}"#;
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"response","command":"get_foreground_subagent","id":request["id"],
                "success":true,"data":{"conversationId":child,"messages":[
                    {"role":"tool","content":result,"is_structured":true},
                    {"role":"tool","content":plain_json,"is_structured":false},
                    {"role":"assistant","content":"final answer"}
                ]}
            }),
        );
        assert_eq!(
            conversation
                .foreground_viewer
                .as_ref()
                .unwrap()
                .images
                .len(),
            1
        );
        let theme = Theme::system();
        let keys = Keys::default();
        let settings = tempfile::tempdir().unwrap();
        let path = settings.path().join("settings.json");
        let load_settings = |show_images| {
            let content = json!({"terminal":{"showImages":show_images,"imageWidthCells":1}});
            std::fs::write(&path, content.to_string()).unwrap();
            crate::config::Settings::load_from_paths(settings.path(), false, &path).unwrap()
        };
        args.settings = load_settings(true);
        let draw =
            |view: &View, args: &Cli| view.regular_overlay(args, &theme, 100, 48, 50, &keys).rows;
        let joined = |lines: &[Line]| {
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .map(|span| span.text.as_str())
                .collect::<String>()
        };

        let rendered = draw(&view, &args);
        let image_row = rendered.iter().position(|row| row.image.is_some()).unwrap();
        assert!(joined(&rendered[..image_row]).contains("before image"));
        assert!(joined(&rendered[image_row..]).contains("after image"));
        let text = joined(&rendered);
        assert!(text.contains("tool result metadata exceeded"));
        assert!(text.contains(plain_json));
        assert!(text.contains("final answer"));
        assert!(!text.contains(png.as_str()));
        assert!(!text.contains("[image · image/png]"));

        args.settings = load_settings(false);
        let hidden = draw(&view, &args);
        assert!(hidden.iter().all(|row| row.image.is_none()));
        let text = joined(&hidden);
        assert!(text.contains("before image[image · image/png]after image"));
        assert!(text.contains(plain_json));
        assert!(!text.contains(png.as_str()));

        view.graphics = Renderer::test_with_protocol(None);
        args.settings = load_settings(true);
        let unsupported = draw(&view, &args);
        assert!(unsupported.iter().all(|row| row.image.is_none()));
        let text = joined(&unsupported);
        assert!(text.contains("before image[image · image/png]after image"));
        assert!(text.contains(plain_json));
        assert!(!text.contains(png.as_str()));
    }

    #[test]
    fn foreground_legacy_image_results_accept_only_complete_json_with_line_notes() {
        let png = foreground_test_png();
        let content = pi_rs::Outcome::Structured {
            data: json!({"content": [{"type":"image","data":png,"mimeType":"image/png"}]}),
            attachments: vec![],
        }
        .tool_content();
        for (text, expected_image, expected_note) in [
            (content.clone(), true, None),
            (format!("{content}\nnote"), true, Some("note")),
            (format!("{content}\r\n\r\nnote"), true, Some("note")),
            (format!("{content} same line"), false, None),
            (format!("{content}\ronly CR"), false, None),
            (
                format!("{}\r\nnote", content.strip_suffix('}').unwrap()),
                false,
                None,
            ),
        ] {
            for message in [
                json!({"role":"tool","content":text}),
                json!({"role":"tool","content":"","contentBlocks":[{"type":"text","text":text}]}),
            ] {
                let mut images = Vec::new();
                let lines = foreground_transcript(&json!({"messages":[message]}), &mut images);
                assert_eq!(images.len(), usize::from(expected_image), "{text:?}");
                if expected_image {
                    assert!(matches!(
                        lines.as_slice(),
                        [TranscriptLine::Text { .. }, TranscriptLine::Image { .. }, ..]
                    ));
                    let note = match &lines[2..] {
                        [TranscriptLine::Text { text, .. }] => Some(text.as_str()),
                        [] => None,
                        other => panic!("unexpected note lines: {}", other.len()),
                    };
                    assert_eq!(note, expected_note);
                }
            }
        }
    }

    #[test]
    fn foreground_saved_images_keep_quotes_references_and_warnings() {
        let png = foreground_test_png();
        let quote = pi_rs::Outcome::Structured {
            data: json!({"content":[{"type":"image","mimeType":"image/png","data":png}]}),
            attachments: vec![],
        }
        .tool_content();
        let warning = "[warn] saved tool result";
        let mut images = Vec::new();
        let native = json!({"messages":[
            {"role":"tool","content":"","is_structured":true,"contentBlocks":[
                {"type":"text","text":quote},
                {"type":"image","data":png,"mimeType":"image/png"},
                {"type":"text","text":warning}
            ]}
        ]});
        let lines = foreground_transcript(&native, &mut images);
        assert_eq!(images.len(), 1);
        assert!(matches!(
            lines.as_slice(),
            [_, TranscriptLine::Text { text: caption, .. }, TranscriptLine::Image { .. },
                TranscriptLine::Text { text: note, .. }] if caption == &quote && note == warning
        ));

        let mut envelope: Value = serde_json::from_str(&quote).unwrap();
        envelope["attachments"] = json!([{"id":"asset","media_type":"image/png"}]);
        envelope["data"]["content"]
            .as_array_mut()
            .unwrap()
            .push(json!({"type":"image","id":"asset","mimeType":"image/png"}));
        let wrapped = |envelope: &Value| {
            json!({"messages":[
                {"role":"tool","content":format!("{envelope}\r\n{warning}"),"is_structured":true}
            ]})
        };
        let lines = foreground_transcript(&wrapped(&envelope), &mut images);
        assert_eq!(images.len(), 1);
        assert!(matches!(
            lines.as_slice(),
            [_, TranscriptLine::Text { text: residual, .. }, TranscriptLine::Image { .. },
                TranscriptLine::Text { text: note, .. }]
                if residual.contains("asset") && !residual.contains(png.as_str()) && note == warning
        ));
        envelope["data"]["content"][0]["data"] = json!("!");
        let lines = foreground_transcript(&wrapped(&envelope), &mut images);
        assert!(images.is_empty());
        assert!(matches!(
            lines.as_slice(),
            [_, TranscriptLine::Text { text: residual, .. }, TranscriptLine::Text { text: note, .. }]
                if residual == &envelope.to_string() && note == warning
        ));
    }

    #[test]
    fn foreground_legacy_inline_json_read_stays_literal() {
        let png = foreground_test_png();
        let content = json!({
            "data":{"content":[{"type":"image","data":png,"mimeType":"image/png"}]},
            "status":"pending"
        })
        .to_string();
        let mut images = Vec::new();
        let lines = foreground_transcript(
            &json!({"messages":[{"role":"tool","content":content}]}),
            &mut images,
        );
        assert!(images.is_empty());
        assert!(matches!(
            lines.as_slice(),
            [TranscriptLine::Text { .. }, TranscriptLine::Text { text, .. }] if text == &content
        ));
    }

    #[test]
    fn switching_foreground_children_ignores_the_first_childs_late_image_response() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation::default();
        let keys = Keys::default();
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);
        let png = foreground_test_png();
        view.editor.replace("keep this draft".into());
        view.draft_images.push(pi_rs::ImageContent {
            data: png.clone(),
            mime_type: "image/png".into(),
        });
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"durable_foreground_subagents","conversationIds":[first,second]
            }),
        );
        let choose = |conversation: &mut Conversation, view: &mut View, index| {
            let _ = conversation.choose_foreground(view);
            for _ in 0..index {
                assert!(conversation.pick_foreground(view, Some(key(KeyCode::Down)), &keys));
            }
            assert!(conversation.pick_foreground(view, Some(key(KeyCode::Enter)), &keys));
            let mut request = Value::Null;
            conversation
                .refresh_foreground_view(|value| {
                    request = value;
                    Ok(())
                })
                .unwrap();
            request
        };
        let first_request = choose(&mut conversation, &mut view, 1);
        assert_eq!(first_request["conversationId"], json!(first));
        assert!(conversation.foreground_input(&mut view, key(KeyCode::Esc), &keys));
        let second_request = choose(&mut conversation, &mut view, 2);
        assert_eq!(second_request["conversationId"], json!(second));
        assert_ne!(first_request["id"], second_request["id"]);

        let old = pi_rs::Outcome::Structured {
            data: json!({"content": [
                {"type":"text","text":"first child output"},
                {"type":"image","data":png,"mimeType":"image/png"}
            ]}),
            attachments: vec![],
        };
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"response","command":"get_foreground_subagent","id":first_request["id"],
                "success":true,"data":{"conversationId":first,"messages":[
                    {"role":"tool","content":old.tool_content()}
                ]}
            }),
        );
        let displayed = |view: &View| {
            view.dialog()
                .unwrap()
                .render(&Theme::system(), 100, 16, &keys)
                .into_iter()
                .flat_map(|line| line.spans)
                .map(|span| span.text)
                .collect::<String>()
        };
        assert!(displayed(&view).contains("Loading conversation"));
        assert!(!displayed(&view).contains("first child output"));
        assert!(
            conversation
                .foreground_viewer
                .as_ref()
                .unwrap()
                .images
                .is_empty()
        );

        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"response","command":"get_foreground_subagent","id":second_request["id"],
                "success":true,"data":{"conversationId":second,"messages":[
                    {"role":"assistant","content":"second child output"}
                ]}
            }),
        );
        assert!(displayed(&view).contains("second child output"));
        assert!(!displayed(&view).contains("first child output"));
        assert!(conversation.foreground_input(&mut view, key(KeyCode::Esc), &keys));
        assert!(view.dialog().is_none());
        assert_eq!(view.editor.text, "keep this draft");
        assert_eq!(view.draft_images[0].data, png);
    }

    #[test]
    fn foreground_picker_opens_saved_child_and_ignores_lists_from_other_sessions() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation::default();
        let keys = Keys::default();
        let source = Uuid::new_v4();
        let destination = Uuid::new_v4();
        let old_child = Uuid::new_v4();
        let saved_child = Uuid::new_v4();
        let state = |session| {
            json!({
                "type":"response","command":"get_state","success":true,
                "data":{"sessionId":session}
            })
        };
        let listing = |id: &Value, session, child| {
            json!({
                "type":"response","command":"list_foreground_subagents","success":true,"id":id,
                "data":{"sessionId":session,"conversationIds":[child]}
            })
        };

        view.editor.replace("parent draft".into());
        conversation.event(&mut view, &mut args, state(source));
        let old = conversation.choose_foreground(&mut view);
        conversation.event(&mut view, &mut args, state(destination));
        let current = conversation.choose_foreground(&mut view);
        for response in [
            listing(&old["id"], destination, old_child),
            listing(&current["id"], source, old_child),
        ] {
            conversation.event(&mut view, &mut args, response);
            assert_eq!(conversation.foreground_choices.as_deref(), Some(&[][..]));
        }
        conversation.event(
            &mut view,
            &mut args,
            listing(&current["id"], destination, saved_child),
        );
        assert_eq!(
            conversation.foreground_choices.as_deref(),
            Some(&[saved_child][..])
        );
        assert!(conversation.foreground_children.is_empty());

        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        assert!(conversation.pick_foreground(&mut view, Some(key(KeyCode::Down)), &keys));
        assert!(conversation.pick_foreground(&mut view, Some(key(KeyCode::Enter)), &keys));
        let mut request = Value::Null;
        conversation
            .refresh_foreground_view(|frame| {
                request = frame;
                Ok(())
            })
            .unwrap();
        assert_eq!(request["conversationId"], json!(saved_child));
        conversation.event(&mut view, &mut args, json!({
            "type":"response","command":"get_foreground_subagent","success":true,"id":request["id"],
            "data":{"conversationId":saved_child,"isRunning":true,"activeTool":"bash"}
        }));
        let viewer = conversation.foreground_viewer.as_mut().unwrap();
        assert!(!viewer.stopped, "the child is still running");
        viewer.last_refresh = None;
        conversation
            .refresh_foreground_view(|frame| {
                request = frame;
                Ok(())
            })
            .unwrap();

        conversation.event(&mut view, &mut args, json!({
            "type":"response","command":"get_foreground_subagent","success":true,"id":request["id"],
            "data":{"conversationId":saved_child,"isRunning":false,
                "messages":[{"role":"assistant","content":"saved answer"}]}
        }));
        assert!(conversation.foreground_viewer.as_ref().unwrap().stopped);
        let lines = view
            .dialog()
            .unwrap()
            .render(&Theme::system(), 80, 16, &keys);
        assert!(
            lines
                .iter()
                .flat_map(|line| &line.spans)
                .any(|span| span.text == "saved answer")
        );

        assert!(conversation.foreground_input(&mut view, key(KeyCode::Esc), &keys));
        assert_eq!(view.editor.text, "parent draft");
    }

    #[test]
    fn foreground_context_changes_with_the_session_id_rather_than_the_title() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation::default();
        let source = Uuid::new_v4();
        let child = Uuid::new_v4();
        let state = |session, title| {
            json!({
                "type":"response","command":"get_state","success":true,
                "data":{"sessionId":session,"sessionName":title}
            })
        };
        conversation.event(&mut view, &mut args, state(source, "Original title"));
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"durable_foreground_subagents","conversationIds":[child]}),
        );
        conversation.open_foreground_view(&mut view, child);
        let dialog = conversation.foreground_viewer.as_ref().unwrap().dialog;

        conversation.event(&mut view, &mut args, state(source, "Renamed session"));
        assert_eq!(view.session_name.as_deref(), Some("Renamed session"));
        assert_eq!(conversation.foreground_children, [child]);
        assert!(view.dialogs.iter().any(|entry| entry.id == dialog));

        conversation.event(
            &mut view,
            &mut args,
            state(Uuid::new_v4(), "Renamed session"),
        );
        assert_eq!(view.session_name.as_deref(), Some("Renamed session"));
        assert!(conversation.foreground_children.is_empty());
        assert!(conversation.foreground_viewer.is_none());
        assert!(view.dialogs.iter().all(|entry| entry.id != dialog));
    }

    #[test]
    fn foreground_view_stays_after_failed_fork_and_is_cleared_on_success() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation::default();
        view.editor.replace("parent draft".into());
        let source = Uuid::new_v4();
        let fork = Uuid::new_v4();
        let child = Uuid::new_v4();
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"durable_foreground_subagents","conversationIds":[child]}),
        );
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"response","command":"get_state","success":true,
                "data":{"sessionId":source}}),
        );
        assert_eq!(conversation.foreground_children, [child]);
        conversation.open_foreground_view(&mut view, child);
        let dialog = conversation.foreground_viewer.as_ref().unwrap().dialog;
        let mut request = Value::Null;
        conversation
            .refresh_foreground_view(|value| {
                request = value;
                Ok(())
            })
            .unwrap();
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"response","command":"fork_at_entry","success":false,"error":"fixture refused the fork"}),
        );
        assert_eq!(conversation.foreground_children, [child]);
        assert!(view.dialogs.iter().any(|entry| entry.id == dialog));

        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"response","command":"fork_at_entry","success":true,
                "data":{"sessionId":fork,"messages":[]}}),
        );
        assert!(conversation.foreground_children.is_empty());
        assert!(conversation.foreground_viewer.is_none());
        assert!(view.dialogs.iter().all(|entry| entry.id != dialog));

        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"response","command":"get_foreground_subagent","id":request["id"],
                "success":true,"data":{"conversationId":child,"live":"old output"}}),
        );
        conversation
            .refresh_foreground_view(|_| panic!("old child was polled after the fork"))
            .unwrap();
        assert_eq!(view.editor.text, "parent draft");
    }

    #[test]
    fn foreground_overlay_follows_the_child_and_preserves_the_parent_draft() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let keys = Keys::default();
        let mut view = View::default();
        let mut conversation = Conversation::default();
        let child = Uuid::from_u128(1);
        view.editor.replace("keep this draft".into());
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"durable_foreground_subagents", "conversationIds":[child]}),
        );
        let _ = conversation.choose_foreground(&mut view);
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        assert!(conversation.pick_foreground(&mut view, Some(key(KeyCode::Down)), &keys));
        assert!(conversation.pick_foreground(&mut view, Some(key(KeyCode::Enter)), &keys));
        let mut request = None;
        conversation
            .refresh_foreground_view(|frame| {
                request = Some(frame);
                Ok(())
            })
            .unwrap();
        let request = request.unwrap();
        assert_eq!(request["conversationId"], json!(child));
        assert_eq!(request["type"], "get_foreground_subagent");
        conversation
            .refresh_foreground_view(|_| panic!("request is still pending"))
            .unwrap();
        let response = |id, text| {
            json!({
                "type":"response","command":"get_foreground_subagent","success":true,"id":id,
                "data":{"conversationId":child,"messages":[{"role":"user","content":"child prompt"}],
                "live":{"state":"running","partial":{"text":text}},
                "toolProgress":{"partial":{"content":[
                    {"type":"text","text":"\u{1b}[32mfirst shell line\u{1b}[0m"},
                    {"type":"image","text":"unsupported content"},
                    {"type":"text","text":"second shell line"}
                ]}}}
            })
        };
        conversation.event(&mut view, &mut args, response(json!(Uuid::nil()), "stale"));
        conversation.event(
            &mut view,
            &mut args,
            response(request["id"].clone(), "live output"),
        );
        let drawn = view
            .dialog()
            .unwrap()
            .render(&Theme::system(), 100, 16, &keys)
            .into_iter()
            .flat_map(|line| line.spans)
            .map(|span| span.text)
            .collect::<String>();
        assert!(drawn.contains("child prompt"));
        assert!(drawn.contains("live output"));
        assert!(drawn.contains("first shell line"));
        assert!(drawn.contains("second shell line"));
        assert!(!drawn.contains("unsupported content"));
        assert!(!drawn.contains('\u{1b}'));
        assert!(!drawn.contains("[32m"), "running ANSI leaked: {drawn:?}");
        assert!(!drawn.contains("stale"));

        conversation.event(&mut view, &mut args, json!({
            "type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"parent answer"}]}
        }));
        conversation.event(&mut view, &mut args, json!({"type":"agent_end"}));
        conversation
            .foreground_viewer
            .as_mut()
            .unwrap()
            .last_refresh = None;
        let mut last = None;
        conversation
            .refresh_foreground_view(|frame| {
                last = Some(frame);
                Ok(())
            })
            .unwrap();
        let last = last.unwrap();
        conversation.event(
            &mut view,
            &mut args,
            json!({"type":"response", "command":"get_foreground_subagent", "success":true,
            "id":last["id"], "data":{"conversationId":child,"messages":[
                {"role":"tool","content":"\u{1b}[31mfinished\u{1b}[0m"},
                {"role":"assistant","content":"final answer"}
            ]}}),
        );
        let drawn = view
            .dialog()
            .unwrap()
            .render(&Theme::system(), 100, 16, &keys)
            .into_iter()
            .flat_map(|line| line.spans)
            .map(|span| span.text)
            .collect::<String>();
        assert!(drawn.contains("final answer"));
        assert!(drawn.contains("finished"));
        assert!(!drawn.contains("[31m"), "completed ANSI leaked: {drawn:?}");
        conversation
            .refresh_foreground_view(|_| panic!("final snapshot was already received"))
            .unwrap();
        assert!(conversation.foreground_input(&mut view, key(KeyCode::Esc), &keys));
        assert!(view.dialog().is_none());
        assert_eq!(view.editor.text, "keep this draft");
        assert!(matches!(view.lines.last(), Some(Entry::Assistant(_))));
    }

    #[test]
    fn runtime_drives_spawned_terminal_tasks() {
        let runtime = durable_runtime().unwrap();
        let _guard = runtime.enter();
        let (send, receive) = std::sync::mpsc::channel();
        tokio::spawn(async move { send.send(()).unwrap() });
        receive.recv_timeout(Duration::from_secs(5)).unwrap();
    }

    #[test]
    fn regular_paging_reaches_the_editor_and_exit_finishes_its_region() {
        let keys = Keys::default();
        for code in [KeyCode::PageUp, KeyCode::PageDown] {
            let key = KeyEvent::new(code, KeyModifiers::NONE);
            assert!(viewport_action(&keys, key, Some(TuiMode::Regular)).is_none());
            assert!(viewport_action(&keys, key, Some(TuiMode::Fullscreen)).is_some());
            assert!(
                keys.action(key, false)
                    .unwrap()
                    .starts_with("tui.editor.page")
            );
        }
        let mut view = View::default();
        view.regular.started = true;
        view.regular.region_height = 3;
        view.regular.cursor_row = 0;
        finish_terminal(&mut view, Some(TuiMode::Regular)).unwrap();
        assert!(!view.regular.started);
    }

    #[test]
    fn copy_shortcuts_keep_the_current_draft_and_images() {
        let directory = tempfile::tempdir().unwrap();
        let settings = directory.path().join("settings.json");
        std::fs::write(&settings, r#"{"fullscreenCopyOnSelect":false}"#).unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.tui_mode = Some(TuiMode::Fullscreen);
        args.settings =
            crate::config::Settings::load_from_paths(directory.path(), false, &settings).unwrap();
        let keys = Keys::default();
        let mut view = View::default();
        view.editor.replace("draft".into());
        view.draft_images.push(
            serde_json::from_value(json!({
                "type":"image", "mimeType":"image/png", "data":"aW1hZ2U="
            }))
            .unwrap(),
        );
        view.mouse.update(
            &[Line::plain("selected text", crossterm::style::Color::Reset)],
            0,
            0..1,
        );
        view.mouse.press(0, 0, Instant::now());
        assert!(view.mouse.release(7, 0));
        for action in ["tui.input.copy", "app.message.copy"] {
            let key = keys.first_binding(action).unwrap();
            let mut copied = None;
            assert!(copy_selection_if_requested(
                &mut view,
                &args,
                &keys,
                key,
                |_, text| {
                    copied = Some(text.to_owned());
                }
            ));
            assert_eq!(copied.as_deref(), Some("selected"));
            assert_eq!(view.editor.text, "draft");
            assert_eq!(view.draft_images.len(), 1);
        }
    }

    #[test]
    fn configured_theme_and_image_protocol_are_used() {
        const CHILD: &str = "PI_DURABLE_THEME_IMAGE_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let root = tempfile::tempdir().unwrap();
            let agent = root.path().join("agent");
            let workspace = root.path().join("workspace");
            std::fs::create_dir_all(agent.join("themes")).unwrap();
            std::fs::create_dir_all(&workspace).unwrap();
            let mut theme: Value =
                serde_json::from_str(include_str!("../../assets/themes/dark.json")).unwrap();
            theme["name"] = json!("durable-fixture");
            std::fs::write(agent.join("themes/custom.json"), theme.to_string()).unwrap();
            let status = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "interactive::durable::tests::configured_theme_and_image_protocol_are_used",
                ])
                .env(CHILD, "1")
                .env("PI_RS_HOME", &agent)
                .current_dir(&workspace)
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        let workspace = std::env::current_dir().unwrap();
        let settings_path = crate::config::agent_dir().join("settings.json");
        for (value, expected) in [
            (json!(false), None),
            (json!("kitty"), Some(images::Protocol::Kitty)),
            (json!("iterm2"), Some(images::Protocol::Iterm2)),
        ] {
            std::fs::write(
                &settings_path,
                json!({"theme":"durable-fixture", "terminal":{"images":value}}).to_string(),
            )
            .unwrap();
            let mut args = Cli::try_parse_from(["pi", "--no-session"]).unwrap();
            args.workspace = workspace.clone();
            args.settings = crate::config::Settings::load(&workspace, false).unwrap();
            let view = prepare_view(&mut args).unwrap();
            assert_eq!(view.graphics.protocol(), expected);
            let theme = load_resolved_theme(
                args.theme_setting().unwrap_or("system"),
                &args.theme_paths,
                &args.workspace,
                false,
            )
            .unwrap();
            assert_eq!(theme.name, "durable-fixture");
        }
    }

    #[test]
    fn invalid_theme_reload_keeps_the_draft_and_last_valid_theme() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("theme.json");
        let mut value: Value =
            serde_json::from_str(include_str!("../../assets/themes/dark.json")).unwrap();
        value["name"] = json!("before");
        std::fs::write(&path, value.to_string()).unwrap();
        let mut theme = Theme::parse(&value.to_string(), Some(path.clone())).unwrap();
        let mut watcher = ThemeWatcher::new(&theme);
        let mut view = View::default();
        view.editor.text = "unsent draft".into();
        std::fs::write(&path, "{invalid json").unwrap();
        assert!(poll_theme(&mut watcher, &mut theme, &mut view));
        assert_eq!(theme.name, "before");
        assert_eq!(view.editor.text, "unsent draft");
        assert!(
            view.lines.iter().any(
                |entry| matches!(entry, Entry::Notice(text) if text.contains("Theme reload:"))
            )
        );
        value["name"] = json!("after");
        std::fs::write(&path, value.to_string()).unwrap();
        assert!(poll_theme(&mut watcher, &mut theme, &mut view));
        assert_eq!(theme.name, "after");
        assert_eq!(view.editor.text, "unsent draft");
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn durable_terminal_applies_palette_and_accepts_a_new_query_after_da1() {
        const CHILD: &str = "PI_DURABLE_TERMINAL_COLOR_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "interactive::durable::tests::durable_terminal_applies_palette_and_accepts_a_new_query_after_da1",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }

        crate::ui::theme::reset_terminal_background();
        let _pending = crate::ui::theme::PendingTerminalColors::new();
        let mut theme = Theme::system();
        let args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut colors = ColorQueries::default();
        let mut output = Vec::new();
        colors.query_terminal_colors(&mut output).unwrap();
        let inputs = [
            InputEvent::TerminalColor {
                foreground: false,
                red: 0,
                green: 0,
                blue: 0,
            },
            InputEvent::TerminalColor {
                foreground: true,
                red: 255,
                green: 255,
                blue: 255,
            },
        ]
        .into_iter()
        .chain((0..16).map(|index| InputEvent::TerminalPalette {
            index,
            red: 10 + index,
            green: 40 + index,
            blue: 70 + index,
        }))
        .chain([InputEvent::PrimaryDeviceAttributes]);
        let mut redraw = false;
        for event in inputs {
            redraw |= terminal_color_reply(
                event,
                &mut colors,
                &args,
                &mut view,
                &mut theme,
                &mut output,
            )
            .unwrap();
        }
        assert!(redraw);
        assert!(matches!(
            theme.color("accent"),
            crossterm::style::Color::Rgb { .. }
        ));
        assert!(colors.color_queries.is_empty());

        let bytes = output.len();
        colors.query_terminal_colors(&mut output).unwrap();
        assert!(output.len() > bytes);
        terminal_color_reply(
            InputEvent::PrimaryDeviceAttributes,
            &mut colors,
            &args,
            &mut view,
            &mut theme,
            &mut output,
        )
        .unwrap();
        assert!(colors.color_queries.is_empty());
    }

    #[test]
    fn oversized_prompt_preserves_the_entire_draft_and_never_writes_to_rpc() {
        let mut view = View::default();
        let mut conversation = Conversation::default();
        // JSON escaping doubles these bytes even though the editor text fits.
        let text = "\\".repeat(MAX_RPC_REQUEST_BYTES / 2);
        let image = pi_rs::ImageContent {
            data: "YQ==".into(),
            mime_type: "image/png".into(),
        };
        view.editor.replace(text.clone());
        view.editor.cursor = 2;
        view.draft_images.push(image.clone());
        conversation
            .submit(&mut view, false, |_| panic!("oversized prompt was sent"))
            .unwrap();
        assert_eq!(view.editor.text, text);
        assert_eq!(view.editor.cursor, 2);
        assert_eq!(view.draft_images, [image]);
        assert!(conversation.submissions.is_empty());
        assert!(matches!(
            &view.lines[..],
            [Entry::Notice(limit), Entry::Notice(text), Entry::Notice(image)]
                if limit.contains("4 MiB")
                    && text.contains("Shorten the draft text")
                    && image.contains("removes the last image")
        ));

        view.editor.replace("shortened".into());
        conversation
            .submit(&mut view, false, |request| {
                let request: Value = serde_json::from_slice(request)?;
                assert_eq!(request["message"], "shortened");
                assert_eq!(request["images"][0]["data"], "YQ==");
                Ok(())
            })
            .unwrap();
        assert!(view.editor.text.is_empty());
        assert!(view.draft_images.is_empty());
        assert_eq!(conversation.submissions.len(), 1);
    }

    #[test]
    fn prompt_limit_counts_the_wire_newline() {
        let mut view = View::default();
        let prefix_bytes = serde_json::to_vec(
            &json!({"type":"prompt", "id":Uuid::nil(), "message":"", "images":[]}),
        )
        .unwrap()
        .len();
        let mut conversation = Conversation::default();
        view.editor
            .replace("a".repeat(MAX_RPC_REQUEST_BYTES - prefix_bytes));
        conversation
            .submit(&mut view, false, |_| panic!("oversized prompt was sent"))
            .unwrap();
        assert!(conversation.submissions.is_empty());

        view.editor
            .replace("a".repeat(MAX_RPC_REQUEST_BYTES - prefix_bytes - 1));
        conversation
            .submit(&mut view, false, |request| {
                assert_eq!(request.len() + 1, MAX_RPC_REQUEST_BYTES);
                Ok(())
            })
            .unwrap();
        assert_eq!(conversation.submissions.len(), 1);
    }

    #[test]
    fn durable_session_id_survives_history_loading_with_the_header_hidden() {
        let session = Uuid::new_v4().to_string();
        let settings_dir = tempfile::tempdir().unwrap();
        let path = settings_dir.path().join("settings.json");
        std::fs::write(&path, r#"{"quietStartup":true}"#).unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.tui_mode = Some(TuiMode::Regular);
        args.settings =
            crate::config::Settings::load_from_paths(settings_dir.path(), false, &path).unwrap();
        assert!(!show_startup_header(&args));

        let mut conversation = Conversation::default();
        let mut view = View::default();
        let state = json!({
            "type":"response","command":"get_state","success":true,
            "data":{"sessionId":session,"sessionName":"Later title"}
        });
        conversation.event(&mut view, &mut args, state.clone());
        assert_eq!(view.session_name.as_deref(), Some("Later title"));
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"response","command":"get_messages","success":true,"data":{"messages":[
                    {"role":"user","content":[{"type":"text","text":"saved"}]}
                ]}
            }),
        );
        conversation.event(&mut view, &mut args, state);
        assert!(matches!(
            &view.lines[..],
            [Entry::Notice(text), Entry::User(_)]
                if text == &format!("Durable session ID {session} · Later title")
        ));

        for (command, name, expected) in [
            ("navigate_entry", json!("Earlier title"), "Earlier title"),
            ("fork_at_entry", Value::Null, session.as_str()),
        ] {
            let mut data = json!({"sessionId":session,"messages":[]});
            if !name.is_null() {
                data["sessionName"] = name;
            }
            conversation.event(
                &mut view,
                &mut args,
                json!({"type":"response","command":command,"success":true,"data":data}),
            );
            assert_eq!(view.session_name.as_deref(), Some(expected));
            assert!(matches!(
                view.lines.first(),
                Some(Entry::Notice(text)) if text.starts_with(&format!("Durable session ID {session}"))
            ));
        }
    }

    #[test]
    fn navigation_restores_an_input_and_its_image_in_an_empty_editor() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation {
            navigation_pending: true,
            ..Default::default()
        };
        let response = json!({
            "type": "response", "command": "navigate_entry", "success": true,
            "data": {"sessionId": "test-session", "sessionName": "Earlier title",
                "messages": [], "editorDraft": {
                "role": "user", "content": [
                    {"type":"text","text":"original draft"},
                    {"type":"image","mimeType":"image/png","data":"aW1hZ2U="}
                ]
            }}
        });
        conversation.event(&mut view, &mut args, response.clone());
        assert!(!conversation.navigation_pending);
        assert_eq!(view.session_name.as_deref(), Some("Earlier title"));
        assert_eq!(view.editor.text, "original draft");
        assert_eq!(view.draft_images[0].data, "aW1hZ2U=");
        view.editor.take();
        view.editor.prepend_draft(
            "existing draft",
            std::slice::from_ref(&(0.."existing draft".len())),
        );
        conversation.withdrawal_ack_pending = true;
        conversation.event(&mut view, &mut args, response);
        assert!(view.editor.has_session_bound_text());
        assert!(conversation.withdrawal_ack_pending);
        assert_eq!(view.editor.text, "existing draft");
        assert_eq!(view.draft_images.len(), 1);
    }

    #[test]
    fn fork_confirmation_waits_for_the_clipboard_draft() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let source = Uuid::new_v4();
        let entry = Uuid::new_v4();
        let child = Uuid::new_v4();
        let mut c = Conversation {
            session_id: Some(source.to_string()),
            tree_action: TreeAction::Fork,
            ..Default::default()
        };
        let mut view = View::default();
        view.editor.paste("unsent text");
        let (clipboard, receiver) = mpsc::channel();
        view.clipboard = Some(receiver);
        c.show_tree(
            &mut view,
            &args,
            &json!({"success":true,"data":{"leafId":entry,"entries":[
                {"id":entry,"type":"message","message":{"role":"user","content":"Fork point"}}
            ]}}),
            None,
        );
        let keys = Keys::default();
        let enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
        assert!(
            c.pick_tree(&mut view, &args, Some(enter), &keys, |_| {
                panic!("fork must wait while the clipboard is still being read")
            })
            .unwrap()
        );
        assert_eq!(c.session_id, Some(source.to_string()));
        assert!(!c.navigation_pending);
        assert!(view.picker.is_some());
        assert!(view.clipboard.is_some());

        let image = pi_rs::ImageContent {
            mime_type: "image/png".into(),
            data: "aW1hZ2U=".into(),
        };
        clipboard
            .send(Ok(crate::clipboard::Content::Image(image.clone())))
            .unwrap();
        assert!(view.poll_clipboard());
        assert_eq!(view.draft_images.as_slice(), std::slice::from_ref(&image));
        assert!(
            c.pick_tree(&mut view, &args, Some(enter), &keys, |request| {
                assert_eq!(request["type"], "fork_at_entry");
                assert_eq!(request["entryId"], json!(entry));
                assert!(request.get("images").is_none());
                assert!(request.get("message").is_none());
                Ok(())
            })
            .unwrap()
        );
        assert!(c.navigation_pending);
        c.event(
            &mut view,
            &mut args,
            json!({"type":"response","command":"fork_at_entry","success":true,
                "data":{"sessionId":child,"messages":[]}}),
        );
        assert_eq!(c.session_id, Some(child.to_string()));
        assert_eq!(view.editor.text, "unsent text");
        assert_eq!(view.draft_images, [image]);
    }

    #[test]
    fn durable_tree_projects_stable_entries_into_the_native_picker() {
        let first = Uuid::from_u128(1);
        let last = Uuid::from_u128(2);
        let response = json!({
            "leafId":last,
            "entries":[
                {"id":first,"parentId":null,"type":"message","message":{
                    "role":"user","content":[{"type":"text","text":"Earlier prompt"}]
                }},
                {"id":last,"parentId":first,"type":"label","targetId":first,"label":"bookmark"}
            ]
        });
        let (picker, tree) = TerminalTree::from_rpc(&response, TreeFilter::LabeledOnly)
            .unwrap()
            .unwrap();
        assert_eq!(tree.leaf, Some(last));
        assert_eq!(tree.row(1).unwrap().id, first);
        assert_eq!(tree.row(1).unwrap().text, "Earlier prompt");
        assert!(matches!(picker.selected(), Some(Selection::Checkout(1))));
    }

    #[test]
    fn durable_tree_offers_to_summarize_the_current_user_leaf() {
        let directory = tempfile::tempdir().unwrap();
        let settings = directory.path().join("settings.json");
        std::fs::write(&settings, r#"{"branchSummary":{"skipPrompt":false}}"#).unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.settings =
            crate::config::Settings::load_from_paths(directory.path(), false, &settings).unwrap();

        let parent = Uuid::from_u128(1);
        let user = Uuid::from_u128(2);
        let snapshot = json!({"success":true,"data":{"leafId":user,"entries":[
            {"id":parent,"parentId":null,"type":"message","message":{
                "role":"assistant","content":[{"type":"text","text":"Earlier reply"}]
            }},
            {"id":user,"parentId":parent,"type":"message","message":{
                "role":"user","content":[{"type":"text","text":"Pending prompt"}]
            }}
        ]}});
        let mut view = View::default();
        let mut conversation = Conversation::default();
        conversation.show_tree(&mut view, &args, &snapshot, None);
        let mut requests = Vec::new();
        let keys = Keys::default();
        let enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
        let down = KeyEvent::new(KeyCode::Down, KeyModifiers::NONE);
        assert!(
            conversation
                .pick_tree(&mut view, &args, Some(enter), &keys, |request| {
                    requests.push(request);
                    Ok(())
                })
                .unwrap()
        );
        assert!(requests.is_empty());
        assert!(matches!(
            view.picker.as_ref().and_then(Picker::selected),
            Some(Selection::CheckoutWithoutSummary(2))
        ));

        for key in [down, enter] {
            assert!(
                conversation
                    .pick_tree(&mut view, &args, Some(key), &keys, |request| {
                        requests.push(request);
                        Ok(())
                    })
                    .unwrap()
            );
        }
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["type"], "navigate_entry");
        assert_eq!(requests[0]["entryId"], json!(user));
        assert_eq!(requests[0]["summarize"], true);
    }

    #[test]
    fn durable_tree_checks_the_current_leaf_when_the_picker_outlives_a_turn() {
        let selected = Uuid::from_u128(1);
        let next = Uuid::from_u128(2);
        let snapshot = json!({"success":true,"data":{"leafId":selected,"entries":[
            {"id":selected,"type":"message","message":{"role":"assistant","content":"Previous leaf"}}
        ]}});
        for leaf in [selected, next] {
            let mut args = Cli::try_parse_from(["pi"]).unwrap();
            let mut view = View::default();
            let mut conversation = Conversation {
                active: true,
                ..Default::default()
            };
            conversation.show_tree(&mut view, &args, &snapshot, None);
            if leaf != selected {
                conversation.event(&mut view, &mut args, json!({"type":"agent_end"}));
            }
            let mut requests = Vec::new();
            let enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
            assert!(
                conversation
                    .pick_tree(&mut view, &args, Some(enter), &Keys::default(), |request| {
                        requests.push(request);
                        Ok(())
                    })
                    .unwrap()
            );
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0]["type"], "get_entries");
            assert_eq!(requests[0]["since"], json!(selected));
            let response = json!({
                "type":"response","command":"get_entries","id":requests[0]["id"],
                "success":true,"data":{"leafId":leaf}
            });
            assert!(
                conversation
                    .confirm_tree_pick(&mut view, &args, &response, |request| {
                        requests.push(request);
                        Ok(())
                    })
                    .unwrap()
            );
            if leaf == selected {
                assert_eq!(requests.len(), 1);
                assert!(view.picker.is_none());
                assert!(!conversation.navigation_pending);
                assert!(view.lines.iter().any(|entry| matches!(
                    entry, Entry::Notice(text) if text == "Already at this point"
                )));
            } else {
                assert_eq!(requests.len(), 1);
                assert!(conversation.tree_before_summary.is_some());
                assert!(matches!(
                    view.picker.as_ref().and_then(Picker::selected),
                    Some(Selection::CheckoutWithoutSummary(1) | Selection::CheckoutWithSummary(1))
                ));
                assert!(!conversation.navigation_pending);
            }
        }
    }

    #[test]
    fn durable_tool_cards_use_the_native_result_renderer_without_duplicates() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation::default();
        let invocation = pi_rs::Invocation {
            operation_id: Uuid::new_v4(),
            call: pi_rs::ToolCall {
                id: "call".into(),
                name: "edit".into(),
                arguments: r#"{"path":"file"}"#.into(),
            },
        };
        let outcome = pi_rs::Outcome::StructuredWithDetails {
            data: json!({"content":[{"type":"text","text":"edited"}], "isError":false}),
            attachments: Vec::new(),
            details: json!({"diff":"- old\n+ new"}),
        };
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"message_end",
                "message":{"role":"assistant","content":[], "durableInvocations":[invocation]}
            }),
        );
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"tool_execution_start","durableInvocation":invocation
            }),
        );
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"tool_execution_update","toolCallId":"call","toolName":"edit",
                "partialResult":{"content":[{"type":"text","text":"working"}]}
            }),
        );
        assert!(
            matches!(&view.lines[..], [Entry::Tool {output, finished: false, ..}] if output == "working")
        );
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"tool_execution_end","durableInvocation":invocation,"durableOutcome":outcome
            }),
        );
        assert!(
            matches!(&view.lines[..], [Entry::Tool {numbered_diff: Some(diff), finished: true, ..}] if diff == "- old\n+ new")
        );
    }

    #[test]
    fn restores_steering_before_follow_up_with_images() {
        let mut view = View::default();
        view.editor.replace("draft".into());
        let image = |data| json!({"type":"image", "mimeType":"image/png", "data":data});
        let draft_image = image("ZHJhZnQ=");
        view.draft_images
            .push(serde_json::from_value(draft_image).unwrap());
        let draft = queue_draft(
            &json!({"inputs":[
                {"inputMode":"followUp", "content":[{"type":"text","text":"follow-up"}, image("Zm9sbG93")]},
                {"inputMode":"steer", "content":[image("aW1hZ2U=")]},
                {"inputMode":"steer", "content":[{"type":"text","text":"steer"}, image("c3RlZXI=")]}
            ]}),
            Vec::new(),
        );
        Conversation::default().restore_withdrawn_draft(&mut view, draft);
        assert_eq!(view.editor.text, "steer\n\nfollow-up\n\ndraft");
        let images: Vec<_> = view
            .draft_images
            .iter()
            .map(|image| image.data.as_str())
            .collect();
        assert_eq!(images, ["aW1hZ2U=", "c3RlZXI=", "Zm9sbG93", "ZHJhZnQ="]);
    }

    #[test]
    fn durable_messages_share_the_native_transcript_and_restore_rejected_input() {
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        let mut view = View::default();
        let mut conversation = Conversation::default();
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"message_start",
                "message":{"role":"user","content":[{"type":"text","text":"first"}]}
            }),
        );
        assert!(matches!(&view.lines[..], [Entry::User(_)]));
        view.editor_width = 80;
        assert!(view.editor_vertical_action("tui.editor.cursorUp"));
        assert_eq!(view.editor.text, "first");
        assert!(view.editor_vertical_action("tui.editor.cursorDown"));
        assert!(view.editor.text.is_empty());

        view.editor.replace("first line\nsecond line".into());
        let last_row_cursor = view.editor.cursor;
        assert!(view.editor_vertical_action("tui.editor.cursorUp"));
        assert!(view.editor.cursor < "first line\n".len());
        assert!(view.editor_vertical_action("tui.editor.cursorDown"));
        assert_eq!(view.editor.cursor, last_row_cursor);
        view.editor.take();
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"message_update",
                "message":{"role":"assistant","content":[{"type":"text","text":"live"}]}
            }),
        );
        assert_eq!(view.streaming, "live");
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"message_end",
                "message":{"role":"assistant","content":[{"type":"text","text":"final"}]}
            }),
        );
        assert!(view.streaming.is_empty());
        assert!(matches!(
            &view.lines[..],
            [Entry::User(_), Entry::Assistant(_)]
        ));
        let id = Uuid::new_v4();
        conversation
            .submissions
            .insert(id, (view.draft_message("rejected"), DraftOrigin::default()));
        view.editor.replace("later".into());
        conversation.event(
            &mut view,
            &mut args,
            json!({
                "type":"response","command":"prompt","id":id,"success":false,"error":"unavailable"
            }),
        );
        assert_eq!(view.editor.take(), "rejected\n\nlater");
        assert!(conversation.submissions.is_empty());
        assert!(matches!(view.lines.last(), Some(Entry::Notice(text)) if text == "unavailable"));
    }
}
