//! One question with numbered options, shared by the question tools.
use std::sync::Arc;

use pi_rs_core::{ExtensionResult, ToolHost, UiRequest, UiResponse};
use serde::Deserialize;

const OTHER: &str = "Type something.";

/// The dialog takes 128 options, and one is kept for a written answer.
pub(crate) const MAX_OPTIONS: usize = 127;

#[derive(Deserialize)]
pub(crate) struct Choice {
    pub(crate) label: String,
    #[serde(default)]
    pub(crate) description: Option<String>,
}

#[derive(Debug, PartialEq)]
pub(crate) enum Answer {
    /// One-based position and label of the chosen option.
    Selected(usize, String),
    Wrote(String),
    Cancelled,
}

/// Tell the person something. A host that cannot show it loses nothing else.
pub(crate) async fn notify(host: &Arc<dyn ToolHost>, message: &str, level: &str) {
    let _ = host
        .ui(UiRequest::Notify {
            message: message.to_owned(),
            level: Some(level.to_owned()),
        })
        .await;
}

/// Show `question` until the user picks, writes, or cancels. Leaving the text
/// input returns to the options, as upstream does.
pub(crate) async fn ask(
    host: &Arc<dyn ToolHost>,
    question: &str,
    choices: &[Choice],
    allow_other: bool,
) -> ExtensionResult<Answer> {
    let mut options: Vec<String> = choices
        .iter()
        .enumerate()
        .map(|(index, choice)| match &choice.description {
            Some(description) => format!("{}. {} - {description}", index + 1, choice.label),
            None => format!("{}. {}", index + 1, choice.label),
        })
        .collect();
    if allow_other {
        options.push(format!("{}. {OTHER}", choices.len() + 1));
    }
    loop {
        let response = host
            .ui(UiRequest::Select {
                title: question.to_owned(),
                options: options.clone(),
                timeout: None,
            })
            .await?;
        let UiResponse::Text(picked) = response else {
            return Ok(Answer::Cancelled);
        };
        let Some(index) = options.iter().position(|option| *option == picked) else {
            return Ok(Answer::Cancelled);
        };
        if let Some(choice) = choices.get(index) {
            return Ok(Answer::Selected(index + 1, choice.label.clone()));
        }
        let written = host
            .ui(UiRequest::Input {
                title: question.to_owned(),
                placeholder: Some("Your answer".into()),
                initial_value: None,
                timeout: None,
            })
            .await?;
        if let UiResponse::Text(text) = written
            && !text.trim().is_empty()
        {
            return Ok(Answer::Wrote(text.trim().to_owned()));
        }
    }
}
