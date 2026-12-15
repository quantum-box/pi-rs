//! Compile and dispatch an application command alongside the SDK commands.
use pi_rs_core::{
    AgentSession, InputKind, Model, ModelEvent, ModelRequest, ModelStream, QueueMode,
    SessionBuilder, SessionControl, SessionQueueSnapshot, ThinkingLevelBinding,
    ThinkingLevelCapabilities,
};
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

#[tauri::command]
async fn queue_follow_up(
    control: tauri::State<'_, SessionControl>,
    text: String,
) -> Result<String, String> {
    control
        .follow_up(text)
        .await
        .map(|id| id.to_string())
        .map_err(|error| error.to_string())
}

#[tauri::command]
fn queue_snapshot(
    control: tauri::State<'_, SessionControl>,
) -> Result<SessionQueueSnapshot, String> {
    control.queue_snapshot().map_err(|error| error.to_string())
}

#[tauri::command]
async fn confirm_queue_mode(control: tauri::State<'_, SessionControl>) -> Result<(), String> {
    control
        .set_queue_mode(InputKind::FollowUp, QueueMode::OneAtATime)
        .await
        .map_err(|error| error.to_string())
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

#[tauri::command]
async fn selected_thinking_level(
    session: tauri::State<'_, tokio::sync::Mutex<AgentSession>>,
) -> Result<String, String> {
    session
        .lock()
        .await
        .thinking_level()
        .map_err(|error| error.to_string())
}

#[tauri::command]
async fn thinking_options(
    session: tauri::State<'_, tokio::sync::Mutex<AgentSession>>,
    catalog: tauri::State<'_, pi_rs_core::ModelCatalog>,
) -> Result<Option<pi_rs_core::SessionThinkingOptions>, String> {
    session
        .lock()
        .await
        .thinking_options(&catalog)
        .map_err(|error| error.to_string())
}

#[test]
fn mock_ipc_reads_the_effective_thinking_level() {
    let mut session = SessionBuilder::new(Arc::new(Fixture), "fixture-model")
        .provider("fixture-provider")
        .unwrap()
        .in_memory()
        .unwrap();
    let caps = ThinkingLevelCapabilities {
        provider: "fixture-provider",
        model: "fixture-model",
        levels: &["off", "high"],
    };
    tauri::async_runtime::block_on(session.set_thinking_level(
        caps,
        "max",
        |provider, model, requested| {
            assert_eq!(requested, "max");
            Ok(ThinkingLevelBinding {
                provider: provider.into(),
                model: model.into(),
                level: "high".into(),
                client: Arc::new(Fixture),
            })
        },
    ))
    .unwrap();

    let mut models = pi_rs_core::ModelCatalogBuilder::new();
    models
        .register_with_info(
            caps.provider,
            caps.model,
            Arc::new(Fixture),
            pi_rs_core::CatalogModelInfo {
                reasoning: Some(true),
                ..Default::default()
            },
        )
        .unwrap()
        .set_thinking_levels(
            caps.provider,
            caps.model,
            caps.levels.iter().map(|s| s.to_string()),
        )
        .unwrap();
    let app = tauri::test::mock_builder()
        .manage(models.build())
        .manage(tokio::sync::Mutex::new(session))
        .invoke_handler(tauri::generate_handler![
            selected_thinking_level,
            thinking_options
        ])
        .build(tauri::test::mock_context(tauri::test::noop_assets()))
        .unwrap();
    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();
    let response = tauri::test::get_ipc_response(
        &webview,
        request("selected_thinking_level", serde_json::json!({})),
    )
    .unwrap();
    assert_eq!(response.deserialize::<String>().unwrap(), "high");
    let options =
        tauri::test::get_ipc_response(&webview, request("thinking_options", serde_json::json!({})))
            .unwrap();
    assert_eq!(
        options.deserialize::<serde_json::Value>().unwrap(),
        serde_json::json!({
            "provider": "fixture-provider", "model": "fixture-model",
            "level": "high", "supportsThinking": true,
            "levels": ["off", "high"], "levelsDeclared": true,
        })
    );
}

#[test]
fn mock_ipc_reads_queue_snapshot_while_prompt_holds_session() {
    use std::sync::{Mutex, mpsc};
    use std::time::Duration;

    struct StalledModel(Mutex<Option<mpsc::Sender<()>>>);

    #[async_trait::async_trait]
    impl Model for StalledModel {
        async fn stream(&self, _: ModelRequest) -> pi_rs_core::Result<ModelStream> {
            self.0.lock().unwrap().take().unwrap().send(()).unwrap();
            std::future::pending().await
        }
    }

    let (entered, started) = mpsc::channel();
    let mut session =
        SessionBuilder::new(Arc::new(StalledModel(Mutex::new(Some(entered)))), "fixture")
            .in_memory()
            .unwrap();
    session
        .set_queue_mode(InputKind::FollowUp, QueueMode::OneAtATime)
        .unwrap();
    let app = tauri::test::mock_builder()
        .manage(session.controls())
        .manage(pi_rs_tauri_sdk_fixture::session_state_from_session(session))
        .invoke_handler(tauri::generate_handler![
            queue_follow_up,
            confirm_queue_mode,
            queue_snapshot,
            pi_rs_tauri_sdk_fixture::commands::prompt,
            pi_rs_tauri_sdk_fixture::commands::abort,
            pi_rs_tauri_sdk_fixture::commands::close,
        ])
        .build(tauri::test::mock_context(tauri::test::noop_assets()))
        .unwrap();
    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();
    let timeout = Duration::from_secs(5);
    let prompt_view = webview.clone();
    let (prompt_sender, prompt_result) = mpsc::channel();
    let prompt_thread = std::thread::spawn(move || {
        let response = tauri::test::get_ipc_response(
            &prompt_view,
            request("prompt", serde_json::json!({"text":"stall"})),
        );
        prompt_sender.send(response.is_err()).unwrap();
    });
    started.recv_timeout(timeout).expect("prompt did not start");

    let texts = ["first follow-up", "second follow-up"];
    let queue_view = webview.clone();
    let (snapshot_sender, snapshot_result) = mpsc::channel();
    let queue_thread = std::thread::spawn(move || {
        let ids = texts.map(|text| {
            tauri::test::get_ipc_response(
                &queue_view,
                request("queue_follow_up", serde_json::json!({"text":text})),
            )
            .unwrap()
            .deserialize::<String>()
            .unwrap()
        });
        // The mode acknowledgement confirms that the owner has drained the
        // earlier buffered follow-ups before the committed snapshot is read.
        tauri::test::get_ipc_response(
            &queue_view,
            request("confirm_queue_mode", serde_json::json!({})),
        )
        .unwrap();
        let snapshot = tauri::test::get_ipc_response(
            &queue_view,
            request("queue_snapshot", serde_json::json!({})),
        );
        snapshot_sender.send((ids, snapshot)).unwrap();
    });
    let snapshot = snapshot_result.recv_timeout(timeout);
    tauri::test::get_ipc_response(&webview, request("abort", serde_json::json!({}))).unwrap();
    let prompt_aborted = prompt_result
        .recv_timeout(timeout)
        .expect("prompt did not finish after abort");
    prompt_thread.join().unwrap();
    tauri::test::get_ipc_response(&webview, request("close", serde_json::json!({}))).unwrap();

    let (ids, snapshot) = snapshot.expect("queue IPC did not finish while the model was stalled");
    queue_thread.join().unwrap();
    assert!(prompt_aborted);
    let snapshot = snapshot
        .unwrap()
        .deserialize::<SessionQueueSnapshot>()
        .unwrap();
    assert_eq!(snapshot.steering_mode, QueueMode::All);
    assert_eq!(snapshot.follow_up_mode, QueueMode::OneAtATime);
    assert_eq!(snapshot.inputs.len(), texts.len());
    for ((message, text), id) in snapshot.inputs.iter().zip(texts).zip(ids) {
        assert_eq!(message.input.id.to_string(), id);
        assert_eq!(message.input.kind, InputKind::FollowUp);
        assert_eq!(message.input.content, text);
        assert!(message.images.is_empty());
    }
}

#[test]
fn host_configured_persistent_session_uses_existing_commands() {
    use pi_rs_core::Message;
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
