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

mod compaction_abort {
    use super::{Fixture, request};
    use pi_rs_core::{
        AgentSession, Error, Event, Message, Model, ModelRequest, ModelStream, SessionBuilder,
        SessionControl,
    };
    use serde_json::{Value, json};
    use std::{sync::Arc, sync::mpsc, time::Duration};
    use tauri::{Manager, WebviewWindow, ipc::InvokeResponseBody, test::MockRuntime};
    use tokio::sync::{Mutex, oneshot};

    const TIMEOUT: Duration = Duration::from_secs(5);
    const SUMMARY_FOCUS: &str = "fixture compaction focus";
    const LATER_PROMPT: &str = "later ordinary prompt";

    struct GatedModel(mpsc::Sender<(&'static str, oneshot::Sender<()>)>);

    #[async_trait::async_trait]
    impl Model for GatedModel {
        async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
            if let Some(Message::User { content }) = request.messages.last() {
                let gate = if content.ends_with(SUMMARY_FOCUS) {
                    Some(SUMMARY_FOCUS)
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
    async fn summarize(session: tauri::State<'_, Mutex<AgentSession>>) -> Result<(), String> {
        session
            .lock()
            .await
            .summarize_with_instructions(1, Some(SUMMARY_FOCUS))
            .await
            .map_err(|error| error.to_string())
    }

    #[tauri::command]
    fn abort_compaction(control: tauri::State<'_, SessionControl>) {
        control.abort_compaction();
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

    // Mock IPC blocks for the response, including dispatch of synchronous commands.
    fn invoke(
        webview: &WebviewWindow<MockRuntime>,
        command: &str,
        body: Value,
    ) -> mpsc::Receiver<Result<InvokeResponseBody, Value>> {
        let (send, receive) = mpsc::channel();
        let webview = webview.clone();
        let request = request(command, body);
        std::thread::spawn(move || {
            let _ = send.send(tauri::test::get_ipc_response(&webview, request));
        });
        receive
    }

    #[test]
    fn mock_ipc_abort_compaction_leaves_later_prompt_running() {
        let (entered, requests) = mpsc::channel();
        let session = SessionBuilder::new(Arc::new(GatedModel(entered)), "fixture")
            .in_memory()
            .unwrap();
        let app = tauri::test::mock_builder()
            .manage(session.controls())
            .manage(Mutex::new(session))
            .invoke_handler(tauri::generate_handler![
                summarize,
                abort_compaction,
                ordinary_prompt,
            ])
            .build(tauri::test::mock_context(tauri::test::noop_assets()))
            .unwrap();
        let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
            .build()
            .unwrap();
        for text in ["older turn", "retained turn"] {
            invoke(&webview, "ordinary_prompt", json!({ "text": text }))
                .recv_timeout(TIMEOUT)
                .expect("seed prompt did not settle")
                .unwrap();
        }
        let state = app.state::<Mutex<AgentSession>>();
        let prior_messages = state.try_lock().unwrap().messages().unwrap();

        let summary = invoke(&webview, "summarize", json!({}));
        let (gate, release_summary) = requests
            .recv_timeout(TIMEOUT)
            .expect("manual summary never reached the model");
        assert_eq!(gate, SUMMARY_FOCUS);
        assert!(
            state.try_lock().is_err(),
            "summary must hold the session mutex"
        );
        invoke(&webview, "abort_compaction", json!({}))
            .recv_timeout(TIMEOUT)
            .expect("abort blocked behind the summary")
            .unwrap();
        assert_eq!(
            summary
                .recv_timeout(TIMEOUT)
                .expect("manual summary did not settle")
                .unwrap_err(),
            json!(Error::Cancelled.to_string())
        );
        drop(release_summary);
        {
            let session = state.try_lock().expect("summary still holds the session");
            assert_eq!(session.messages().unwrap(), prior_messages);
            assert!(
                !session
                    .journal()
                    .unwrap()
                    .records()
                    .iter()
                    .any(|record| { matches!(record.event, Event::Compacted { .. }) })
            );
        }

        let prompt = invoke(&webview, "ordinary_prompt", json!({ "text": LATER_PROMPT }));
        let (gate, release_prompt) = requests
            .recv_timeout(TIMEOUT)
            .expect("ordinary prompt never reached the model");
        assert_eq!(gate, LATER_PROMPT);
        assert!(
            state.try_lock().is_err(),
            "prompt must hold the session mutex"
        );
        invoke(&webview, "abort_compaction", json!({}))
            .recv_timeout(TIMEOUT)
            .expect("late abort blocked behind the prompt")
            .unwrap();
        release_prompt
            .send(())
            .expect("ordinary prompt was cancelled");
        let answer = prompt
            .recv_timeout(TIMEOUT)
            .expect("ordinary prompt did not settle")
            .unwrap();
        assert_eq!(answer.deserialize::<String>().unwrap(), "answer");
    }
}
