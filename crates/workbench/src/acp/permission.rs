//! Pre-tool permission gate for the RPC child that backs an ACP session.
//!
//! Loaded only with the hidden `--acp-permissions` flag. The hook asks through
//! the extension UI channel; the ACP adapter recognizes the title and turns
//! the dialog into `session/request_permission`. With `--remote-approvals`
//! the terminal's worker asks too, in turns that the owner's phone started.
use std::sync::{Arc, Mutex, OnceLock};

use pi_rs::{
    Decision, Extension, ExtensionResult, ExtensionState, ExtensionUi, ToolContext, UiRequest,
    UiResponse,
};
use serde_json::{Value, json};

pub(crate) const DIALOG_TITLE: &str = "pi-rs:acp-permission";

/// Tools that only read local state run without asking.
const READ_ONLY_TOOLS: &[&str] = &["read", "read_text", "grep", "find", "ls"];

/// Keep the dialog below the extension UI request limit.
const MAX_ARGUMENT_BYTES: usize = 256 * 1024;

/// The worker's UI channel. Pre-tool hosts carry no UI, and a worker process
/// serves a single broker.
static UI: OnceLock<Arc<dyn ExtensionUi>> = OnceLock::new();

static GATE: Mutex<Gate> = Mutex::new(Gate::closed());

/// Whether tools ask first. Words from the phone close the gate the moment
/// they arrive. Only a turn typed on the Mac opens it, and only once nothing
/// the phone said can still be waiting to run: a failed run, a restarted
/// worker or an automatic continuation may pick up such input later.
struct Gate {
    always: bool,
    asks: bool,
    /// Something typed on the Mac arrived after the phone's last words.
    local: bool,
    /// What the phone added to a running turn and the journal has not shown.
    steers: Vec<String>,
}

impl Gate {
    const fn closed() -> Self {
        Self {
            always: true,
            asks: true,
            local: false,
            steers: Vec::new(),
        }
    }

    /// `leftovers`: input of an earlier process may be the phone's.
    fn new(always: bool, leftovers: bool) -> Self {
        Self {
            always,
            asks: always || leftovers,
            local: !always,
            steers: Vec::new(),
        }
    }

    fn phone_spoke(&mut self, steer: Option<&str>) {
        self.asks = true;
        self.local = false;
        self.steers.extend(steer.map(str::to_owned));
    }

    fn turn_starts(&mut self, waiting: bool, recorded: impl Fn(&str) -> bool) {
        self.steers.retain(|steer| !recorded(steer));
        if self.local && !waiting && self.steers.is_empty() {
            self.asks = self.always;
        }
        self.local = false;
    }
}

fn gate() -> std::sync::MutexGuard<'static, Gate> {
    GATE.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(crate) fn connect(ui: Arc<dyn ExtensionUi>, always: bool, leftovers: bool) {
    let _ = UI.set(ui);
    *gate() = Gate::new(always, leftovers);
}

/// The phone started a turn, or added `steer` to one.
pub(crate) fn phone_spoke(steer: Option<&str>) {
    gate().phone_spoke(steer);
}

/// A turn typed on the Mac arrived. It has not started yet.
pub(crate) fn typed_locally() {
    gate().local = true;
}

/// The session is open and a turn typed on the Mac starts, or none is left
/// from an earlier process.
pub(crate) fn turn_starts(session: &pi_rs::Session, pending_run: bool) {
    let queued = !session.queued_inputs().is_empty();
    gate().turn_starts(pending_run || queued, |steer| {
        session.records().iter().rev().any(|record| match &record.event {
            pi_rs::Event::InputQueued { input } => input.content == steer,
            pi_rs::Event::InputQueuedWithImages { input } => input.input.content == steer,
            _ => false,
        })
    });
}

pub(crate) struct Permissions;

#[async_trait::async_trait]
impl Extension for Permissions {
    fn id(&self) -> &str {
        "acp-permissions"
    }

    async fn before_tool(
        &self,
        name: &str,
        args: &Value,
        context: &ToolContext,
        _state: Option<&ExtensionState>,
    ) -> ExtensionResult<Decision> {
        if READ_ONLY_TOOLS.contains(&name) || !gate().asks {
            return Ok(Decision::Allow);
        }
        // Without a UI there is no one to ask.
        let Some(ui) = UI.get() else {
            return Ok(Decision::Deny("Tool permission could not be requested.".into()));
        };
        let arguments = if args.to_string().len() > MAX_ARGUMENT_BYTES {
            json!({"truncated": "arguments are too large to display"})
        } else {
            args.clone()
        };
        let request = UiRequest::Confirm {
            title: DIALOG_TITLE.into(),
            message: json!({
                "operationId": context.operation_id,
                "toolName": name,
                "args": arguments,
            })
            .to_string(),
            timeout: None,
        };
        Ok(
            match ui.request(request, context.cancellation.clone()).await? {
                UiResponse::Confirmed(true) => Decision::Allow,
                _ => Decision::Deny("The user did not allow this tool call.".into()),
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn terminal() -> Gate {
        Gate::new(false, false)
    }

    fn local_turn(gate: &mut Gate, waiting: bool, recorded: bool) {
        gate.local = true;
        gate.turn_starts(waiting, |_| recorded);
    }

    #[test]
    fn only_a_clean_local_turn_stops_asking() {
        let mut gate = terminal();
        assert!(!gate.asks);
        gate.phone_spoke(None);
        assert!(gate.asks);
        local_turn(&mut gate, true, true);
        assert!(gate.asks, "input is still queued");
        local_turn(&mut gate, false, true);
        assert!(!gate.asks);
    }

    #[test]
    fn a_steer_that_was_not_recorded_keeps_asking() {
        let mut gate = terminal();
        gate.phone_spoke(Some("x"));
        local_turn(&mut gate, false, false);
        assert!(gate.asks);
        local_turn(&mut gate, false, true);
        assert!(!gate.asks);
    }

    #[test]
    fn the_phone_speaking_before_a_local_turn_starts_wins() {
        let mut gate = terminal();
        gate.local = true;
        gate.phone_spoke(None);
        gate.turn_starts(false, |_| true);
        assert!(gate.asks);
    }

    #[test]
    fn leftovers_of_an_earlier_process_ask() {
        let mut gate = Gate::new(false, true);
        assert!(gate.asks);
        gate.turn_starts(true, |_| true);
        assert!(gate.asks);
        local_turn(&mut gate, false, true);
        assert!(!gate.asks);
        let mut clean = Gate::new(false, true);
        clean.turn_starts(false, |_| true);
        assert!(!clean.asks);
    }

    #[test]
    fn an_acp_session_always_asks() {
        let mut gate = Gate::new(true, false);
        local_turn(&mut gate, false, true);
        assert!(gate.asks);
    }
}
