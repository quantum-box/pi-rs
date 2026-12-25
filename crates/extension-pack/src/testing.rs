use std::sync::Mutex;

use async_trait::async_trait;
use pi_rs_core::{
    CancellationToken, ExtensionResult, Outcome, ToolContext, ToolHost, ToolSpec, UiRequest,
    UiResponse,
};
use serde_json::Value;

/// A hook host that records dialogs and gives one fixed answer.
pub(crate) struct Host {
    answer: Option<UiResponse>,
    requests: Mutex<Vec<UiRequest>>,
}

impl Host {
    pub(crate) fn headless() -> Self {
        Self {
            answer: None,
            requests: Mutex::default(),
        }
    }

    pub(crate) fn answering(answer: UiResponse) -> Self {
        Self {
            answer: Some(answer),
            requests: Mutex::default(),
        }
    }

    pub(crate) fn requests(&self) -> Vec<UiRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl ToolHost for Host {
    fn tools(&self) -> Vec<ToolSpec> {
        Vec::new()
    }

    async fn call(&self, _: &str, _: Value) -> Outcome {
        Outcome::Skipped("no tools".into())
    }

    fn has_ui(&self) -> bool {
        self.answer.is_some()
    }

    async fn ui(&self, request: UiRequest) -> ExtensionResult<UiResponse> {
        self.requests.lock().unwrap().push(request);
        self.answer.clone().ok_or_else(|| "no UI".into())
    }
}

pub(crate) fn context() -> ToolContext {
    ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: CancellationToken::new(),
    }
}
