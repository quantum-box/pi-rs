//! Compile and dispatch an application command alongside the SDK commands.
use pi_rs_core::{Model, ModelEvent, ModelRequest, ModelStream};
use std::sync::Arc;

struct Fixture;
#[async_trait::async_trait]
impl Model for Fixture {
    async fn stream(&self, _: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        Ok(Box::pin(futures_util::stream::iter([
            Ok(ModelEvent::Text("answer".into())),
            Ok(ModelEvent::Complete {
                calls: vec![],
                usage: None,
            }),
        ])))
    }
}

#[tauri::command]
fn app_status() -> &'static str {
    "ready"
}

fn request(command: &str, body: serde_json::Value) -> tauri::webview::InvokeRequest {
    tauri::webview::InvokeRequest {
        cmd: command.into(),
        callback: tauri::ipc::CallbackFn(0),
        error: tauri::ipc::CallbackFn(1),
        url: if cfg!(windows) {
            "http://tauri.localhost"
        } else {
            "tauri://localhost"
        }
        .parse()
        .unwrap(),
        body: tauri::ipc::InvokeBody::Json(body),
        headers: Default::default(),
        invoke_key: tauri::test::INVOKE_KEY.into(),
    }
}

#[test]
fn application_and_sdk_commands_share_one_handler() {
    let state = pi_rs_tauri_sdk_fixture::session_state(Arc::new(Fixture), "fixture").unwrap();
    let app = tauri::test::mock_builder()
        .manage(state)
        .invoke_handler(tauri::generate_handler![
            app_status,
            pi_rs_tauri_sdk_fixture::commands::prompt,
            pi_rs_tauri_sdk_fixture::commands::abort,
            pi_rs_tauri_sdk_fixture::commands::close,
        ])
        .build(tauri::test::mock_context(tauri::test::noop_assets()))
        .unwrap();
    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();
    let status =
        tauri::test::get_ipc_response(&webview, request("app_status", serde_json::json!({})))
            .unwrap();
    assert_eq!(status.deserialize::<String>().unwrap(), "ready");
    let answer = tauri::test::get_ipc_response(
        &webview,
        request("prompt", serde_json::json!({"text":"hello"})),
    )
    .unwrap();
    assert_eq!(answer.deserialize::<String>().unwrap(), "answer");
    assert!(
        tauri::test::get_ipc_response(&webview, request("close", serde_json::json!({}))).is_ok()
    );
}

#[test]
fn host_configured_persistent_session_uses_existing_commands() {
    use pi_rs_core::{Message, SessionBuilder};
    use std::sync::Mutex;
    struct CapturingModel(Arc<Mutex<Vec<ModelRequest>>>);
    #[async_trait::async_trait]
    impl Model for CapturingModel {
        async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
            let response = Fixture.stream(request.clone()).await;
            self.0.lock().unwrap().push(request);
            response
        }
    }
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir =
        std::env::temp_dir().join(format!("pi-tauri-fixture-{}-{unique}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("session.jsonl");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let model = Arc::new(CapturingModel(requests.clone()));
    let session = SessionBuilder::new(model.clone(), "fixture")
        .system_prompt("host-approved prompt")
        .open(&path)
        .unwrap();
    let state = pi_rs_tauri_sdk_fixture::session_state_from_session(session);
    let app = tauri::test::mock_builder()
        .manage(state)
        .invoke_handler(tauri::generate_handler![
            pi_rs_tauri_sdk_fixture::commands::prompt,
            pi_rs_tauri_sdk_fixture::commands::abort,
            pi_rs_tauri_sdk_fixture::commands::close,
        ])
        .build(tauri::test::mock_context(tauri::test::noop_assets()))
        .unwrap();
    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();
    let answer = tauri::test::get_ipc_response(
        &webview,
        request("prompt", serde_json::json!({"text":"hello"})),
    )
    .unwrap();
    assert_eq!(answer.deserialize::<String>().unwrap(), "answer");
    assert!(requests.lock().unwrap()[0].messages.iter().any(|message| matches!(message, Message::System { content } if content == "host-approved prompt")));
    assert!(
        tauri::test::get_ipc_response(&webview, request("close", serde_json::json!({}))).is_ok()
    );
    assert!(
        tauri::test::get_ipc_response(&webview, request("close", serde_json::json!({}))).is_ok()
    );
    let reopened = SessionBuilder::new(model, "fixture").open(&path).unwrap();
    let messages = reopened.messages().unwrap();
    assert!(
        messages
            .iter()
            .any(|message| matches!(message, Message::User { content } if content == "hello"))
    );
    assert!(messages.iter().any(
        |message| matches!(message, Message::Assistant { content, .. } if content == "answer")
    ));
    drop(reopened);
    assert!(
        tauri::test::get_ipc_response(
            &webview,
            request("prompt", serde_json::json!({"text":"late"}))
        )
        .is_err()
    );
    drop(webview);
    drop(app);
    std::fs::remove_dir_all(dir).unwrap();
}

mod branch_summary_cancel {
    use super::{Fixture, request};
    use pi_rs_core::{
        AgentSession, BranchSummaryOptions, Error, Event, Message, Model, ModelRequest,
        ModelStream, SessionBuilder, SessionControl, TreeNavigationOptions,
    };
    use serde_json::json;
    use std::{sync::Arc, sync::mpsc, time::Duration};
    use tauri::{Manager, WebviewWindow, ipc::InvokeResponse, test::MockRuntime};
    use tokio::sync::{Mutex, oneshot};

    const TIMEOUT: Duration = Duration::from_secs(5);
    const SUMMARY: &str = "fixture branch summary";
    const LATER_PROMPT: &str = "later ordinary prompt";

    struct GatedModel(mpsc::Sender<(&'static str, oneshot::Sender<()>)>);

    #[async_trait::async_trait]
    impl Model for GatedModel {
        async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
            if let Some(Message::User { content }) = request.messages.last() {
                let gate = if content.ends_with(&format!("\n\n{SUMMARY}")) {
                    Some(SUMMARY)
                } else if content == LATER_PROMPT {
                    Some(LATER_PROMPT)
                } else {
                    None
                };
                if let Some(gate) = gate {
                    let (release, resume) = oneshot::channel();
                    self.0.send((gate, release)).map_err(|_| Error::Cancelled)?;
                    resume.await.map_err(|_| Error::Cancelled)?;
                }
            }
            Fixture.stream(request).await
        }
    }

    #[tauri::command]
    async fn navigate_with_summary(
        session: tauri::State<'_, Mutex<AgentSession>>,
        selected: u64,
    ) -> Result<(), String> {
        session
            .lock()
            .await
            .navigate_tree(
                selected,
                TreeNavigationOptions {
                    summary: Some(BranchSummaryOptions {
                        instructions: Some(SUMMARY),
                        reserve_tokens: 1024,
                    }),
                    replace_instructions: true,
                    ..Default::default()
                },
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    #[tauri::command]
    fn cancel_branch_summary(control: tauri::State<'_, SessionControl>) {
        control.abort_branch_summary();
    }

    #[tauri::command]
    async fn ordinary_prompt(
        session: tauri::State<'_, Mutex<AgentSession>>,
        text: String,
    ) -> Result<String, String> {
        session
            .lock()
            .await
            .prompt(text)
            .await
            .map_err(|error| error.to_string())
    }

    // Use Tauri's invoke dispatcher so in-flight responses can be bounded and
    // a cancellation command can run while another command owns the session.
    fn invoke(
        webview: &WebviewWindow<MockRuntime>,
        command: &str,
        body: serde_json::Value,
    ) -> mpsc::Receiver<InvokeResponse> {
        let (send, receive) = mpsc::channel();
        webview.clone().on_message(
            request(command, body),
            Box::new(move |_, _, response, _, _| {
                let _ = send.send(response);
            }),
        );
        receive
    }

    #[test]
    fn mock_ipc_branch_summary_cancel_leaves_later_prompt_running() {
        let (entered, requests) = mpsc::channel();
        let mut session = SessionBuilder::new(Arc::new(GatedModel(entered)), "fixture")
            .in_memory()
            .unwrap();
        let (selected, prior_head) = tauri::async_runtime::block_on(async {
            session.prompt("first branch turn").await.unwrap();
            let selected = session.journal().unwrap().head();
            session.prompt("abandoned branch turn").await.unwrap();
            (selected, session.journal().unwrap().head())
        });
        assert_ne!(selected, prior_head);
        let prior_messages = session.messages().unwrap();

        let app = tauri::test::mock_builder()
            .manage(session.controls())
            .manage(Mutex::new(session))
            .invoke_handler(tauri::generate_handler![
                navigate_with_summary,
                cancel_branch_summary,
                ordinary_prompt,
            ])
            .build(tauri::test::mock_context(tauri::test::noop_assets()))
            .unwrap();
        let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
            .build()
            .unwrap();

        let navigation = invoke(
            &webview,
            "navigate_with_summary",
            json!({ "selected": selected }),
        );
        let (gate, release_summary) = requests
            .recv_timeout(TIMEOUT)
            .expect("the branch summary never reached the model");
        assert_eq!(gate, SUMMARY);
        let cancelled = invoke(&webview, "cancel_branch_summary", json!({}));
        assert!(matches!(
            cancelled.recv_timeout(TIMEOUT),
            Ok(InvokeResponse::Ok(_))
        ));
        match navigation
            .recv_timeout(TIMEOUT)
            .expect("navigation did not settle")
        {
            InvokeResponse::Err(error) => assert_eq!(error.0, json!(Error::Cancelled.to_string())),
            InvokeResponse::Ok(_) => panic!("branch navigation succeeded after cancellation"),
        }
        assert!(
            release_summary.is_closed(),
            "the stalled summarizer was not dropped"
        );
        {
            let state = app.state::<Mutex<AgentSession>>();
            let session = state
                .try_lock()
                .expect("navigation still holds the session");
            assert_eq!(session.messages().unwrap(), prior_messages);
            let journal = session.journal().unwrap();
            // A cancelled summary can append attempt records to the same branch.
            assert!(
                journal
                    .branch()
                    .iter()
                    .any(|record| record.id == prior_head)
            );
            assert!(!journal.records().iter().any(|record| {
                record.id > prior_head
                    && matches!(
                        record.event,
                        Event::Checkout { .. } | Event::BranchSummary { .. }
                    )
            }));
        }

        let prompt = invoke(&webview, "ordinary_prompt", json!({ "text": LATER_PROMPT }));
        let (gate, release_prompt) = requests
            .recv_timeout(TIMEOUT)
            .expect("the ordinary prompt never reached the model");
        assert_eq!(gate, LATER_PROMPT);
        let late_cancel = invoke(&webview, "cancel_branch_summary", json!({}));
        assert!(matches!(
            late_cancel.recv_timeout(TIMEOUT),
            Ok(InvokeResponse::Ok(_))
        ));
        release_prompt
            .send(())
            .expect("the ordinary prompt was cancelled");
        match prompt
            .recv_timeout(TIMEOUT)
            .expect("ordinary prompt did not settle")
        {
            InvokeResponse::Ok(answer) => {
                assert_eq!(answer.deserialize::<String>().unwrap(), "answer")
            }
            InvokeResponse::Err(error) => panic!("ordinary prompt failed: {:?}", error.0),
        }
    }
}
