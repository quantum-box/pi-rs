use futures_util::future::{AbortHandle, Abortable};
use js_sys::{Function, JSON};
use pi_rs_core::{AgentSession, SessionEvent};
use serde_json::{Value, json};
use tokio::sync::broadcast::error::RecvError;
use wasm_bindgen::{JsCast, JsValue, closure::Closure};
use wasm_bindgen_futures::spawn_local;

#[wasm_bindgen::prelude::wasm_bindgen(typescript_custom_section)]
const EVENT_TYPES: &str = r#"
export type BrowserSessionEvent =
    | { type: 'run_started'; runId: string }
    | { type: 'run_ended'; runId: string; succeeded: boolean }
    | { type: 'run_failed'; runId: string; message: string }
    | { type: 'entry_appended'; entry: { id: string; parentId: string | null; timestamp: string | null; event: Record<string, unknown> } }
    | { type: 'text_delta' | 'reasoning_delta'; delta: string }
    | { type: 'tool_call_delta'; call: { index: number; id?: string; name?: string; arguments?: string } }
    | { type: 'lagged'; dropped: number }
    | { type: 'closed' };
"#;

#[wasm_bindgen::prelude::wasm_bindgen]
extern "C" {
    #[wasm_bindgen(typescript_type = "(event: BrowserSessionEvent) => void")]
    pub type BrowserEventListener;
}

pub(crate) fn subscribe(session: &AgentSession, listener: Function) -> Function {
    let mut receiver = session.subscribe();
    let (abort, registration) = AbortHandle::new_pair();
    let running = abort.clone();
    spawn_local(async move {
        let delivery = async move {
            while !running.is_aborted() {
                let event = match receiver.recv().await {
                    Ok(event) => presentation_event(event),
                    Err(RecvError::Lagged(count)) => Some(json!({
                        "type": "lagged", "dropped": count,
                    })),
                    Err(RecvError::Closed) => break,
                };
                if let Some(event) = event
                    && let Ok(event) = JSON::parse(&event.to_string())
                {
                    // A host listener is observational. Its exception must not
                    // affect the run or delivery to another listener.
                    let _ = listener.call1(&JsValue::UNDEFINED, &event);
                }
            }
        };
        let _ = Abortable::new(delivery, registration).await;
    });
    Closure::<dyn FnMut()>::new(move || abort.abort())
        .into_js_value()
        .unchecked_into()
}

fn presentation_event(event: SessionEvent) -> Option<Value> {
    Some(match event {
        SessionEvent::RunStarted { run_id } => json!({"type": "run_started", "runId": run_id}),
        SessionEvent::Record(record) => json!({"type": "entry_appended", "entry": {
            "id": record.id.to_string(),
            "parentId": record.parent.map(|parent| parent.to_string()),
            "timestamp": record.timestamp,
            "event": record.event,
        }}),
        SessionEvent::Text(delta) => json!({"type": "text_delta", "delta": delta}),
        SessionEvent::Reasoning(delta) => json!({"type": "reasoning_delta", "delta": delta}),
        SessionEvent::ToolCallDelta(delta) => json!({"type": "tool_call_delta", "call": delta}),
        SessionEvent::RunEnded { run_id, succeeded } => {
            json!({"type": "run_ended", "runId": run_id, "succeeded": succeeded})
        }
        SessionEvent::RunFailed { run_id, message } => {
            json!({"type": "run_failed", "runId": run_id, "message": message})
        }
        SessionEvent::Closed => json!({"type": "closed"}),
        _ => return None,
    })
}
