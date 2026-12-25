use std::sync::Mutex;

use async_trait::async_trait;
use pi_rs_core::{
    CancellationToken, ExtensionResult, Outcome, ToolContext, ToolHost, ToolSpec, UiRequest,
    UiResponse,
};
use serde_json::Value;

/// A host that records dialogs and answers them in order, repeating the last.
pub(crate) struct Host {
    answers: Mutex<Vec<UiResponse>>,
    requests: Mutex<Vec<UiRequest>>,
}

impl Host {
    pub(crate) fn headless() -> Self {
        Self::script([])
    }

    pub(crate) fn answering(answer: UiResponse) -> Self {
        Self::script([answer])
    }

    pub(crate) fn script(answers: impl IntoIterator<Item = UiResponse>) -> Self {
        Self {
            answers: Mutex::new(answers.into_iter().collect()),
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
        !self.answers.lock().unwrap().is_empty()
    }

    async fn ui(&self, request: UiRequest) -> ExtensionResult<UiResponse> {
        self.requests.lock().unwrap().push(request);
        let mut answers = self.answers.lock().unwrap();
        match answers.len() {
            0 => Err("no UI".into()),
            1 => Ok(answers[0].clone()),
            _ => Ok(answers.remove(0)),
        }
    }
}

pub(crate) fn context() -> ToolContext {
    ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: CancellationToken::new(),
    }
}
