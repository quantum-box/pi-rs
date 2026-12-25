//! Port of Pi's `question.ts`: the model asks one question with options.
use std::sync::Arc;

use async_trait::async_trait;
use pi_rs_core::{Extension, ExtensionState, Outcome, Tool, ToolContext, ToolHost, ToolSpec};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::ask::{Answer, Choice, MAX_OPTIONS, ask};

pub(crate) const NO_UI: &str = "Error: UI not available (running in non-interactive mode)";

pub struct Question;

impl Extension for Question {
    fn id(&self) -> &str {
        "question"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(QuestionTool)]
    }
}

#[derive(Deserialize)]
struct Arguments {
    question: String,
    options: Vec<Choice>,
}

struct QuestionTool;

#[async_trait]
impl Tool for QuestionTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "question".into(),
            description: "Ask the user a question and let them pick from options. \
                          Use when you need user input to proceed."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "question": {"type": "string", "description": "The question to ask the user"},
                    "options": {
                        "type": "array",
                        "description": "Options for the user to choose from",
                        "items": {
                            "type": "object",
                            "properties": {
                                "label": {"type": "string", "description": "Display label for the option"},
                                "description": {"type": "string", "description": "Optional description shown beside the label"}
                            },
                            "required": ["label"]
                        }
                    }
                },
                "required": ["question", "options"]
            }),
        }
    }

    /// The user may take longer than a tool's default deadline.
    fn use_default_timeout(&self) -> bool {
        false
    }

    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        Outcome::Failed(NO_UI.into())
    }

    async fn invoke_with_host(
        &self,
        arguments: Value,
        _: ToolContext,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> Outcome {
        let arguments: Arguments = match serde_json::from_value(arguments) {
            Ok(arguments) => arguments,
            Err(error) => return Outcome::Failed(format!("Error: {error}")),
        };
        if !host.has_ui() {
            return Outcome::Failed(NO_UI.into());
        }
        if arguments.options.is_empty() || arguments.options.len() > MAX_OPTIONS {
            return Outcome::Failed(format!("Error: give 1 to {MAX_OPTIONS} options"));
        }
        match ask(&host, &arguments.question, &arguments.options, true).await {
            Ok(Answer::Selected(index, label)) => {
                Outcome::Succeeded(format!("User selected: {index}. {label}"))
            }
            Ok(Answer::Wrote(text)) => Outcome::Succeeded(format!("User wrote: {text}")),
            Ok(Answer::Cancelled) => Outcome::Succeeded("User cancelled the selection".into()),
            Err(error) => Outcome::Failed(format!("Error: {error}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{Host, context};
    use pi_rs_core::{UiRequest, UiResponse};

    fn arguments() -> Value {
        json!({"question": "Which?", "options": [{"label": "A"}, {"label": "B", "description": "second"}]})
    }

    async fn answer(host: Host) -> (Outcome, Vec<UiRequest>) {
        let host = Arc::new(host);
        let outcome = QuestionTool
            .invoke_with_host(arguments(), context(), None, host.clone())
            .await;
        (outcome, host.requests())
    }

    fn text(value: &str) -> UiResponse {
        UiResponse::Text(value.into())
    }

    #[tokio::test]
    async fn a_chosen_option_is_reported_by_number_and_label() {
        let (outcome, requests) = answer(Host::answering(text("2. B - second"))).await;
        assert!(matches!(outcome, Outcome::Succeeded(out) if out == "User selected: 2. B"));
        assert!(matches!(&requests[..], [UiRequest::Select { options, .. }]
            if options == &["1. A", "2. B - second", "3. Type something."]));
    }

    #[tokio::test]
    async fn a_written_answer_follows_the_last_option() {
        let host = Host::script([text("3. Type something."), text(" neither ")]);
        let (outcome, _) = answer(host).await;
        assert!(matches!(outcome, Outcome::Succeeded(out) if out == "User wrote: neither"));
    }

    #[tokio::test]
    async fn leaving_the_text_input_returns_to_the_options() {
        let host = Host::script([
            text("3. Type something."),
            UiResponse::Cancelled,
            UiResponse::Cancelled,
        ]);
        let (outcome, requests) = answer(host).await;
        assert!(
            matches!(outcome, Outcome::Succeeded(out) if out == "User cancelled the selection")
        );
        assert_eq!(requests.len(), 3);
    }

    #[tokio::test]
    async fn nothing_is_asked_without_a_ui() {
        let (outcome, requests) = answer(Host::headless()).await;
        assert!(matches!(outcome, Outcome::Failed(out) if out == NO_UI));
        assert!(requests.is_empty());
    }
}
