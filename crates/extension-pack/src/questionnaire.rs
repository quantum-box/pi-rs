//! Port of Pi's `questionnaire.ts`: several questions in one tool call. Pi shows
//! them as tabs; here they are asked one after another.
use std::sync::Arc;

use async_trait::async_trait;
use pi_rs_core::{Extension, ExtensionState, Outcome, Tool, ToolContext, ToolHost, ToolSpec};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::ask::{Answer, Choice, MAX_OPTIONS, ask};
use crate::question::NO_UI;

pub struct Questionnaire;

impl Extension for Questionnaire {
    fn id(&self) -> &str {
        "questionnaire"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(QuestionnaireTool)]
    }
}

#[derive(Deserialize)]
struct Arguments {
    questions: Vec<Question>,
}

#[derive(Deserialize)]
struct Question {
    id: String,
    #[serde(default)]
    label: Option<String>,
    prompt: String,
    options: Vec<Choice>,
    #[serde(default, rename = "allowOther")]
    allow_other: Option<bool>,
}

struct QuestionnaireTool;

impl QuestionnaireTool {
    async fn run(questions: Vec<Question>, host: &Arc<dyn ToolHost>) -> Result<String, String> {
        let total = questions.len();
        let mut lines = Vec::with_capacity(total);
        for (index, question) in questions.iter().enumerate() {
            let label = question
                .label
                .clone()
                .filter(|label| !label.is_empty())
                .unwrap_or_else(|| format!("Q{}", index + 1));
            let title = if total == 1 {
                question.prompt.clone()
            } else {
                format!("{label} ({}/{total}): {}", index + 1, question.prompt)
            };
            let answer = ask(
                host,
                &title,
                &question.options,
                question.allow_other != Some(false),
            )
            .await?;
            let name = question
                .label
                .as_deref()
                .filter(|label| !label.is_empty())
                .unwrap_or(&question.id);
            lines.push(match answer {
                Answer::Selected(number, chosen) => {
                    format!("{name}: user selected: {number}. {chosen}")
                }
                Answer::Wrote(text) => format!("{name}: user wrote: {text}"),
                Answer::Cancelled => return Ok("User cancelled the questionnaire".into()),
            });
        }
        Ok(lines.join("\n"))
    }
}

#[async_trait]
impl Tool for QuestionnaireTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "questionnaire".into(),
            description: "Ask the user one or more questions. Use for clarifying requirements, \
                          getting preferences, or confirming decisions."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "questions": {
                        "type": "array",
                        "description": "Questions to ask the user",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": {"type": "string", "description": "Unique identifier for this question"},
                                "label": {"type": "string", "description": "Short contextual label, e.g. 'Scope' (defaults to Q1, Q2)"},
                                "prompt": {"type": "string", "description": "The full question text to display"},
                                "options": {
                                    "type": "array",
                                    "description": "Available options to choose from",
                                    "items": {
                                        "type": "object",
                                        "properties": {
                                            "value": {"type": "string", "description": "The value returned when selected"},
                                            "label": {"type": "string", "description": "Display label for the option"},
                                            "description": {"type": "string", "description": "Optional description shown beside the label"}
                                        },
                                        "required": ["value", "label"]
                                    }
                                },
                                "allowOther": {"type": "boolean", "description": "Allow a written answer (default: true)"}
                            },
                            "required": ["id", "prompt", "options"]
                        }
                    }
                },
                "required": ["questions"]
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
        if arguments.questions.is_empty() {
            return Outcome::Failed("Error: No questions provided".into());
        }
        if arguments.questions.iter().any(|question| {
            question.options.len() > MAX_OPTIONS
                || (question.options.is_empty() && question.allow_other == Some(false))
        }) {
            return Outcome::Failed(format!(
                "Error: give each question 1 to {MAX_OPTIONS} options"
            ));
        }
        match Self::run(arguments.questions, &host).await {
            Ok(answers) => Outcome::Succeeded(answers),
            Err(error) => Outcome::Failed(format!("Error: {error}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{Host, context};
    use pi_rs_core::{UiRequest, UiResponse};

    async fn run(host: Host) -> (Outcome, Vec<UiRequest>) {
        let host = Arc::new(host);
        let arguments = json!({"questions": [
            {"id": "scope", "label": "Scope", "prompt": "How far?", "options": [{"value": "s", "label": "Small"}]},
            {"id": "db", "prompt": "Which store?", "options": [{"value": "p", "label": "Postgres"}], "allowOther": false}
        ]});
        let outcome = QuestionnaireTool
            .invoke_with_host(arguments, context(), None, host.clone())
            .await;
        (outcome, host.requests())
    }

    #[tokio::test]
    async fn answers_are_reported_in_order() {
        let host = Host::script([
            UiResponse::Text("1. Small".into()),
            UiResponse::Text("1. Postgres".into()),
        ]);
        let (outcome, requests) = run(host).await;
        assert!(matches!(outcome, Outcome::Succeeded(out)
            if out == "Scope: user selected: 1. Small\ndb: user selected: 1. Postgres"));
        assert!(
            matches!(&requests[1], UiRequest::Select { title, options, .. }
            if title == "Q2 (2/2): Which store?" && options == &["1. Postgres"])
        );
    }

    #[tokio::test]
    async fn cancelling_one_question_cancels_the_rest() {
        let (outcome, requests) = run(Host::script([UiResponse::Cancelled])).await;
        assert!(
            matches!(outcome, Outcome::Succeeded(out) if out == "User cancelled the questionnaire")
        );
        assert_eq!(requests.len(), 1);
    }
}
