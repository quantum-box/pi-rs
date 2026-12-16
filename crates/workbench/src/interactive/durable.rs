//! The terminal view over the Durable companion's line-delimited RPC.
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    ffi::OsString,
    io::{BufRead, BufReader, Read},
    process::{Child, ChildStdin, Command, Stdio},
    sync::{
        Arc,
        mpsc::{self, Receiver, TryRecvError},
    },
};

use clap::Parser;
use uuid::Uuid;

use super::*;
use crate::ui::dialog::TranscriptLine;
use crate::ui::input::{InputEvent, Reader};
use crate::ui::picker::TreeEntryKind;

mod pending_inputs;
pub(super) use pending_inputs::InputQueue;

// The companion counts the whole UTF-8 RPC line, including its newline.
const MAX_RPC_REQUEST_BYTES: usize = 4 * 1024 * 1024;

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
    compaction_capability: Option<bool>,
    compaction_cancel_waiting: bool,
    compaction_request: Option<Uuid>,
    compaction_operation: Option<Uuid>,
    submissions: BTreeMap<Uuid, pi_rs::QueuedMessage>,
    tree: Option<TerminalTree>,
    tree_request: Option<Uuid>,
    tree_leaf_check: Option<(Uuid, Uuid, u64)>,
    keybindings_warning: Option<String>,
    awaiting_history: bool,
    pending_events: Vec<Value>,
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

    fn set_compaction_status(&self, view: &mut View) {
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
        self.session_id = data["sessionId"].as_str().map(str::to_owned);
        view.session_name = data["sessionName"]
            .as_str()
            .map(pi_rs::sanitize_session_name)
            .filter(|name| !name.is_empty())
            .or_else(|| self.session_id.clone());
    }

    fn event(&mut self, view: &mut View, args: &mut Cli, event: Value) {
        if view.durable_queue.observe(&event) {
            return;
        }
        if self.awaiting_history
            && matches!(
                event["type"].as_str(),
                Some(
                    "message_start"
                        | "message_update"
                        | "message_end"
                        | "tool_execution_start"
                        | "tool_execution_update"
                        | "tool_execution_end"
                        | "durable_compaction_end"
                )
            )
        {
            // Before the initial snapshot, the companion may finish the
            // operation it reopened before get_state can identify it.
            if event["type"] == "durable_compaction_end"
                && self.compaction_operation.is_none()
                && self.compaction_request.is_none()
                && let Some(id) = event["operationId"]
                    .as_str()
                    .and_then(|id| Uuid::parse_str(id).ok())
            {
                self.startup_compaction_ends.insert(id);
            }
            self.pending_events.push(event);
            return;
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
                        view.picker = None;
                        view.clear_streaming_markdown_cache();
                        view.streaming.clear();
                        self.set_session_identity(view, &event["data"]);
                        if let Some(model) = event["data"]["model"]["id"].as_str() {
                            args.model = model.to_owned();
                        }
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
                if event["success"] != true {
                    if event["command"] == "durable_compact_with_retry" {
                        self.compaction_request = None;
                        self.set_compaction_status(view);
                    }
                    if event["command"] == "get_messages" {
                        self.finish_history(view, args, None, None);
                    }
                    if let Some(pending) = pending {
                        restore_draft(view, pending);
                    }
                    view.append(event["error"].as_str().unwrap_or("Durable request failed"));
                    return;
                }
                match event["command"].as_str() {
                    Some("get_state") => {
                        self.active = event["data"]["isStreaming"] == true;
                        self.abort_restores_queue = event["data"]["durableAbortRestore"] == 1;
                        self.compaction_capability =
                            Some(event["data"]["durableCompaction"]["version"] == 1);
                        self.compaction_cancel_waiting = self.compaction_capability == Some(true)
                            && event["data"]["durableCompaction"]["cancelWaiting"] == true;
                        self.compaction_operation =
                            event["data"]["durableCompaction"]["operationId"]
                                .as_str()
                                .and_then(|id| Uuid::parse_str(id).ok());
                        self.set_compaction_status(view);
                        let retry = if self.compaction_operation.is_some() {
                            "durableCompactionRetry"
                        } else {
                            "durableModelRetry"
                        };
                        view.durable_retry_deadline_ms = event["data"][retry]["at"].as_u64();
                        if let Some(model) = event["data"]["model"]["id"].as_str() {
                            args.model = model.to_owned();
                        }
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
                                append_message(view, message);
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
                        if self.compaction_operation.is_none() {
                            view.append("Nothing to compact.");
                        }
                    }
                    Some("durable_cancel_compaction") if event["data"]["cancelled"] == false => {
                        view.append("That compaction is no longer active.");
                    }
                    Some("clear_queue" | "abort") => restore_queue(view, &event["data"]),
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
                        view.durable_retry_deadline_ms = None;
                        self.set_compaction_status(view);
                    }
                    if let Some(error) = event["error"].as_str() {
                        view.append(&format!("Compaction failed: {error}"));
                    } else {
                        match event["status"].as_str() {
                            Some("Applied") => view.append("Compaction completed."),
                            Some("Aborted") => view.append("Compaction cancelled."),
                            Some(status) => view.append(&format!("Compaction ended: {status}")),
                            None => view.append("Compaction ended without a result."),
                        }
                    }
                }
            }
            Some("agent_start") => self.active = true,
            Some("agent_end") => {
                self.active = false;
                self.foreground_children.clear();
                if !self.compaction_busy() {
                    view.durable_retry_deadline_ms = None;
                }
            }
            Some("durable_model_retry") if !self.compaction_busy() => {
                view.durable_retry_deadline_ms = event["window"]["at"].as_u64();
            }
            Some("durable_compaction_retry") => {
                let operation = event["operationId"]
                    .as_str()
                    .and_then(|id| Uuid::parse_str(id).ok());
                if operation.is_some() && operation == self.compaction_operation {
                    view.durable_retry_deadline_ms = event["window"]["at"].as_u64();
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
                append_message(view, &event["message"]);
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
                append_message(view, &event["message"]);
                if let Some(error) = event["message"]["errorMessage"].as_str() {
                    view.append(error);
                }
            }
            _ => {}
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
        for event in std::mem::take(&mut self.pending_events) {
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
        view.editor.take();
        view.history_index = None;
        self.submissions.insert(id, draft);
        self.compaction_request = Some(id);
        self.set_compaction_status(view);
        Ok(true)
    }

    fn interrupt(&self, view: &mut View, mut send: impl FnMut(Value) -> Result<()>) -> Result<()> {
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
        if !self.abort_restores_queue {
            send(json!({"type":"clear_queue","includeContent":true}))?;
            return send(json!({"type":"abort"}));
        }
        send(json!({"type":"abort","restoreQueue":true}))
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
        if self.compaction_busy() && !follow_up {
            view.append("Compaction is in progress. Use follow-up to queue a message.");
            return Ok(());
        }
        let busy = self.busy();
        let id = Uuid::new_v4();
        let images: Vec<_> = view
            .draft_images
            .iter()
            .map(|image| json!({"type":"image", "mimeType":image.mime_type, "data":image.data}))
            .collect();
        let mut request = json!({"type": if self.compaction_busy() { "follow_up" } else { "prompt" }, "id":id, "message":text, "images":images});
        if busy && !self.compaction_busy() {
            request["streamingBehavior"] = json!(if follow_up { "followUp" } else { "steer" });
        }
        let encoded = serde_json::to_vec(&request)?;
        if encoded.len() >= MAX_RPC_REQUEST_BYTES {
            view.append("Durable request exceeds 4 MiB. Shorten the draft or remove an image.");
            return Ok(());
        }
        send(&encoded)?;
        let input = view.draft_message(text);
        view.editor.take();
        view.history_index = None;
        view.draft_images.clear();
        self.submissions.insert(id, input);
        Ok(())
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
            append_message(view, message);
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

fn append_message(view: &mut View, message: &Value) {
    let text = message_text(message);
    match message["role"].as_str() {
        Some("branchSummary") => view.append_entry(Entry::Summary {
            id: view.lines.len() as u64 + 1,
            kind: SummaryKind::Branch,
            text,
            expanded: None,
        }),
        Some("user") => {
            view.remember_prompt(&text);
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

fn restore_queue(view: &mut View, data: &Value) {
    let mut draft = view.draft_message("");
    draft.images.clear();
    let text = if let Some(inputs) = data["inputs"].as_array() {
        let inputs = legacy_queue_order(data, inputs).unwrap_or_else(|| {
            let mut inputs: Vec<_> = inputs.iter().collect();
            inputs.sort_by_key(|input| input["inputMode"] == "followUp");
            inputs
        });
        draft.images = inputs
            .iter()
            .flat_map(|input| message_images(input))
            .collect();
        inputs.into_iter().map(message_text).collect::<Vec<_>>()
    } else {
        [&data["steering"], &data["followUp"]]
            .into_iter()
            .filter_map(Value::as_array)
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    };
    draft.input.content = text
        .into_iter()
        .filter(|text| !text.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    restore_draft(view, draft);
}

fn restore_draft(view: &mut View, mut input: pi_rs::QueuedMessage) {
    if !input.input.content.is_empty() {
        let existing = view.editor.take();
        let content = [input.input.content, existing]
            .into_iter()
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n");
        view.editor.replace(content);
    }
    input.images.append(&mut view.draft_images);
    view.draft_images = input.images;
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

pub(crate) fn run(executable: &Path, options: &[OsString]) -> Result<()> {
    if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
        return Err(Error::Config(
            "the Durable terminal interface requires a terminal".into(),
        ));
    }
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
    let mut conversation = Conversation {
        awaiting_history: true,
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
    let outcome = (|| -> Result<()> {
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
                    if view.editor.jump_key(action, key)
                        || view.editor.action(action)
                        || view.editor_vertical_action(action)
                    {
                        continue;
                    }
                    match action {
                        "app.exit" => return Ok(()),
                        "app.message.copy" => conversation.request_copy(&mut worker, true)?,
                        "app.clear" => {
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
                            worker.send(json!({"type":"clear_queue","includeContent":true}))?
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
                        "tui.input.submit" | "app.message.followUp" => {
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
    outcome.and(finish)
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
        assert_eq!(view.durable_retry_deadline_ms, Some(42));
        resumed.event(&mut view, &mut args, json!({"type":"agent_end"}));
        assert!(resumed.busy());
        assert_eq!(view.durable_retry_deadline_ms, Some(42));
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
        assert_eq!(view.durable_retry_deadline_ms, Some(42));
        resumed.event(&mut view, &mut args, json!({"type":"durable_compaction_retry","operationId":operation,"window":{"from":2,"at":100}}));
        assert_eq!(view.durable_retry_deadline_ms, Some(100));
        resumed.event(
            &mut view,
            &mut args,
            json!({"type":"durable_compaction_retry","operationId":operation,"window":null}),
        );
        assert_eq!(view.durable_retry_deadline_ms, None);
        resumed.event(&mut view, &mut args, json!({"type":"durable_compaction_end","operationId":operation,"status":"Applied","error":null}));
        assert!(!resumed.busy());
        assert_eq!(view.editor.text, "later unsent draft");
        assert_eq!(view.durable_retry_deadline_ms, None);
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
        restore_queue(&mut view, &data);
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
        restore_queue(&mut view, &data);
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
        let mut early = Conversation {
            awaiting_history: true,
            ..Default::default()
        };
        let id = Uuid::new_v4();
        early.event(&mut view, &mut args, json!({"type":"durable_compaction_end","operationId":id,"status":"Applied","error":null}));
        early.event(&mut view, &mut args, json!({"type":"response","command":"get_state","success":true,"data":{"durableCompaction":{"version":1,"operationId":null}}}));
        early.event(&mut view, &mut args, json!({"type":"response","command":"get_messages","success":true,"data":{"messages":[]}}));
        assert!(
            view.lines
                .iter()
                .any(|line| matches!(line, Entry::Notice(text) if text == "Compaction completed."))
        );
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
        assert_eq!(view.durable_retry_deadline_ms, Some(42));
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
        view.durable_retry_deadline_ms = Some(1);
        let border = view.input_border(status, 4, &theme);
        assert_eq!(border.spans[0].text, status);
        assert_eq!(border.spans[1].text, "──");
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
        assert_eq!(view.durable_retry_deadline_ms, Some(3));
        conversation.event(&mut view, &mut args, json!({"type":"agent_end"}));
        assert!(!conversation.busy());
        assert_eq!(view.durable_retry_deadline_ms, None);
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
        assert!(matches!(&view.lines[..], [Entry::Notice(text)] if text.contains("4 MiB")));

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
        view.editor.replace("existing draft".into());
        conversation.event(&mut view, &mut args, response);
        assert_eq!(view.editor.text, "existing draft");
        assert_eq!(view.draft_images.len(), 1);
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
        restore_queue(
            &mut view,
            &json!({"inputs":[
                {"inputMode":"followUp", "content":[{"type":"text","text":"follow-up"}, image("Zm9sbG93")]},
                {"inputMode":"steer", "content":[image("aW1hZ2U=")]},
                {"inputMode":"steer", "content":[{"type":"text","text":"steer"}, image("c3RlZXI=")]}
            ]}),
        );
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
            .insert(id, view.draft_message("rejected"));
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
