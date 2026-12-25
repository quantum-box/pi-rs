//! The commands that ask a model, against a stand-in for `pi`.
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use pi_rs_core::{Extension, ExtensionResult, Message, UiRequest, UiResponse};

use crate::testing::Host as Dialogs;
use crate::{Handoff, Host, Qna, Summarize};

/// A `pi` that answers with `answered:` and the text it was given, and fails
/// for a model named `broken`.
fn fixture(model: &str) -> (tempfile::TempDir, Host) {
    let root = tempfile::tempdir().unwrap();
    let program = root.path().join("pi");
    std::fs::write(
        &program,
        "#!/bin/sh\ncase \"$*\" in *'--model broken'*) echo no key >&2; exit 1;; esac\n\
         for argument; do case $argument in @*) echo answered:; cat \"${argument#@}\";; esac; done\n",
    )
    .unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
    let host = Host {
        program,
        workspace: root.path().to_owned(),
        provider: "p".into(),
        model: model.into(),
        ..Host::default()
    };
    (root, host)
}

fn conversation() -> Vec<Message> {
    serde_json::from_value(serde_json::json!([
        {"role":"user","content":"pick a database"},
        {"role":"assistant","content":"Which database?","calls":[
            {"id":"1","name":"read","arguments":"{\"path\":\"a\"}"}]},
        {"role":"tool","call_id":"1","content":"secret result"}
    ]))
    .unwrap()
}

async fn command(
    extension: &dyn Extension,
    arguments: &str,
    conversation: &[Message],
    host: &Arc<Dialogs>,
) -> ExtensionResult<()> {
    extension
        .conversation_command(extension.id(), arguments, conversation, None, host.clone())
        .await
        .map(|effects| assert!(effects.actions.is_empty() && effects.state.is_none()))
}

fn notices(host: &Dialogs) -> Vec<String> {
    host.requests()
        .into_iter()
        .filter_map(|request| match request {
            UiRequest::Notify { message, .. } => Some(message),
            _ => None,
        })
        .collect()
}

fn answering(answers: impl IntoIterator<Item = UiResponse>) -> Arc<Dialogs> {
    Arc::new(Dialogs::script(answers))
}

#[tokio::test]
async fn a_summary_is_shown_without_tool_results() {
    let (_root, host) = fixture("m");
    let dialogs = answering([UiResponse::Cancelled]);
    command(&Summarize::new(&host), "", &conversation(), &dialogs)
        .await
        .unwrap();
    let summary = notices(&dialogs).pop().unwrap();
    assert!(summary.contains("User: pick a database"), "{summary}");
    assert!(summary.contains("Tool read was called"), "{summary}");
    assert!(!summary.contains("secret result"), "{summary}");
}

#[tokio::test]
async fn questions_from_the_last_reply_go_to_the_editor() {
    let (_root, host) = fixture("m");
    let dialogs = answering([UiResponse::Cancelled]);
    command(&Qna::new(&host), "", &conversation(), &dialogs)
        .await
        .unwrap();
    assert!(dialogs.requests().iter().any(|request| matches!(
        request,
        UiRequest::SetEditorText { text } if text == "answered:\nWhich database?"
    )));
}

#[tokio::test]
async fn a_handoff_starts_a_session_with_the_edited_prompt() {
    let (_root, host) = fixture("m");
    // The notice, the editor, then the new session.
    let dialogs = answering([
        UiResponse::Cancelled,
        UiResponse::Text("edited".into()),
        UiResponse::Confirmed(true),
    ]);
    command(&Handoff::new(&host), "ship it", &conversation(), &dialogs)
        .await
        .unwrap();
    let requests = dialogs.requests();
    assert!(matches!(
        &requests[1],
        UiRequest::Editor { initial_value: Some(prompt), .. }
            if prompt.contains("ship it") && prompt.contains("pick a database")
    ));
    assert!(matches!(
        requests.last(),
        Some(UiRequest::NewSession { draft }) if draft == "edited"
    ));
}

#[tokio::test]
async fn a_host_without_sessions_keeps_the_prompt_in_the_editor() {
    let (_root, host) = fixture("m");
    let dialogs = answering([
        UiResponse::Cancelled,
        UiResponse::Text("edited".into()),
        UiResponse::Cancelled,
    ]);
    command(&Handoff::new(&host), "ship it", &conversation(), &dialogs)
        .await
        .unwrap();
    assert!(
        dialogs.requests().iter().any(
            |request| matches!(request, UiRequest::SetEditorText { text } if text == "edited")
        )
    );
}

#[tokio::test]
async fn nothing_is_asked_of_the_model_without_something_to_work_on() {
    let (_root, host) = fixture("broken");
    let dialogs = answering([UiResponse::Cancelled]);
    command(&Summarize::new(&host), "", &[], &dialogs)
        .await
        .unwrap();
    command(&Handoff::new(&host), "", &conversation(), &dialogs)
        .await
        .unwrap();
    command(&Qna::new(&host), "", &[], &dialogs).await.unwrap();
    assert_eq!(
        notices(&dialogs),
        [
            "No conversation text found",
            "Usage: /handoff <goal for new thread>",
            "No assistant messages found"
        ]
    );
    let error = command(&Summarize::new(&host), "", &conversation(), &dialogs).await;
    assert!(error.unwrap_err().contains("no key"));
    let headless = Arc::new(Dialogs::headless());
    assert!(
        command(&Qna::new(&host), "", &conversation(), &headless)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_prompt_that_cannot_be_edited_is_still_shown() {
    let (_root, host) = fixture("m");
    let dialogs = answering([UiResponse::Cancelled]);
    command(&Handoff::new(&host), "ship it", &conversation(), &dialogs)
        .await
        .unwrap();
    let last = notices(&dialogs).pop().unwrap();
    assert!(last.starts_with("Cancelled. The prompt was:"), "{last}");
    assert!(last.contains("ship it"), "{last}");
}
