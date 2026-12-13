//! Compile fixture for Tauri's managed state and command registration.
//! A real application supplies its own model, runtime, and Tauri context.
use std::sync::Arc;

use pi_rs_core::{AgentSession, Model, SessionBuilder, SessionControl};
use tokio::sync::{Mutex, watch};

pub struct AppState {
    session: Arc<Mutex<Option<AgentSession>>>,
    control: SessionControl,
    closing: watch::Sender<bool>,
    close_started: std::sync::atomic::AtomicBool,
    close_result: watch::Sender<Option<Result<(), String>>>,
    #[cfg(test)]
    shutdown_abort: std::sync::Mutex<Option<tokio::task::AbortHandle>>,
    #[cfg(test)]
    admissions: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    startup_gate: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
    #[cfg(test)]
    startup_release: tokio::sync::Notify,
}

struct CloseCompletion {
    sender: watch::Sender<Option<Result<(), String>>>,
    completed: bool,
}

impl CloseCompletion {
    fn complete(mut self, result: Result<(), String>) {
        self.completed = true;
        self.sender.send_replace(Some(result));
    }
}

impl Drop for CloseCompletion {
    fn drop(&mut self) {
        if !self.completed {
            self.sender
                .send_replace(Some(Err("shutdown task did not complete".into())));
        }
    }
}

/// Commands can be composed with application commands in one invoke handler.
pub mod commands {
    use super::*;

    #[tauri::command]
    pub async fn prompt(state: tauri::State<'_, AppState>, text: String) -> Result<String, String> {
        let mut closing = state.closing.subscribe();
        #[cfg(test)]
        state
            .admissions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let closed = || "session is closing".to_owned();
        let mut session = tokio::select! {
            biased;
            _ = closing.wait_for(|closing| *closing) => return Err(closed()),
            session = state.session.lock() => session,
        };
        let session = session.as_mut().ok_or_else(closed)?;
        let started = std::sync::atomic::AtomicBool::new(false);
        let run = async {
            #[cfg(test)]
            {
                let gate = state.startup_gate.lock().unwrap().take();
                if let Some(entered) = gate {
                    entered.send(()).unwrap();
                    state.startup_release.notified().await;
                }
            }
            session.prompt(text).await
        };
        tokio::pin!(run);
        let run = std::future::poll_fn(|cx| {
            started.store(true, std::sync::atomic::Ordering::SeqCst);
            run.as_mut().poll(cx)
        });
        tokio::pin!(run);
        tokio::select! {
            biased;
            _ = async { let _ = closing.wait_for(|closing| *closing).await; } => {
                if !started.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(closed());
                }
                #[cfg(test)]
                state.startup_release.notify_one();
                // Shutdown is inherited by runs registered during startup.
                // Await the prompt so its SDK cleanup still runs.
                let _ = run.await;
                Err(closed())
            }
            result = &mut run => result.map_err(|error| error.to_string()),
        }
    }

    #[tauri::command]
    pub fn abort(state: tauri::State<'_, AppState>) {
        state.control.abort();
    }

    #[tauri::command]
    pub async fn wait_for_idle(state: tauri::State<'_, AppState>) -> Result<(), String> {
        let closed = || pi_rs_core::Error::Config("session is closed".into()).to_string();
        let mut closing = state.closing.subscribe();
        tokio::select! {
            biased;
            _ = closing.wait_for(|closing| *closing) => return Err(closed()),
            result = state.control.wait_for_idle() => result.map_err(|error| error.to_string())?,
        }
        // The shutdown request can settle the run before the watch notification.
        if state
            .close_started
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(closed());
        }
        Ok(())
    }

    #[tauri::command]
    pub async fn close(state: tauri::State<'_, AppState>) -> Result<(), String> {
        let mut result = state.close_result.subscribe();
        if !state
            .close_started
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            state.control.request_shutdown();
            state.closing.send_replace(true);
            let session = state.session.clone();
            let worker_session = session.clone();
            let completion = CloseCompletion {
                sender: state.close_result.clone(),
                completed: false,
            };
            let worker = tauri::async_runtime::spawn(async move {
                let mut owned = worker_session.lock().await.take();
                let outcome = match owned.as_mut() {
                    Some(session) => session.close().await.map_err(|error| error.to_string()),
                    None => Ok(()),
                };
                drop(owned);
                outcome
            });
            #[cfg(test)]
            {
                *state.shutdown_abort.lock().unwrap() = Some(worker.inner().abort_handle());
            }
            tauri::async_runtime::spawn(async move {
                let outcome = match worker.await {
                    Ok(outcome) => outcome,
                    Err(_) => {
                        drop(session.lock().await.take());
                        Err("shutdown task did not complete".to_owned())
                    }
                };
                completion.complete(outcome);
            });
        }
        let completed = result
            .wait_for(|outcome| outcome.is_some())
            .await
            .map_err(|_| "shutdown task ended without a result".to_owned())?;
        completed
            .as_ref()
            .expect("completed shutdown result")
            .clone()
    }
}

/// Create state for a Tauri builder without installing an invoke handler.
pub fn session_state(model: Arc<dyn Model>, model_name: &str) -> pi_rs_core::Result<AppState> {
    let session = SessionBuilder::new(model, model_name).in_memory()?;
    Ok(session_state_from_session(session))
}

/// Wrap a host-constructed session without exposing its configuration to IPC.
/// The host chooses the journal, model, resources and extensions before handing
/// ownership to the fixture's prompt, abort and close commands.
pub fn session_state_from_session(session: AgentSession) -> AppState {
    let control = session.controls();
    let (closing, _) = watch::channel(false);
    let (close_result, _) = watch::channel(None);
    AppState {
        session: Arc::new(Mutex::new(Some(session))),
        control,
        closing,
        close_started: std::sync::atomic::AtomicBool::new(false),
        close_result,
        #[cfg(test)]
        shutdown_abort: std::sync::Mutex::new(None),
        #[cfg(test)]
        admissions: std::sync::atomic::AtomicUsize::new(0),
        #[cfg(test)]
        startup_gate: std::sync::Mutex::new(None),
        #[cfg(test)]
        startup_release: tokio::sync::Notify::new(),
    }
}

/// Install the fixture's state and a handler containing its four commands.
/// This replaces any prior invoke handler; use `session_state` and register all
/// public commands in one handler when composing with application commands.
pub fn configure<R: tauri::Runtime>(
    builder: tauri::Builder<R>,
    model: Arc<dyn Model>,
    model_name: &str,
) -> pi_rs_core::Result<tauri::Builder<R>> {
    Ok(builder
        .manage(session_state(model, model_name)?)
        .invoke_handler(tauri::generate_handler![
            commands::prompt,
            commands::abort,
            commands::wait_for_idle,
            commands::close
        ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_rs_core::{
        Extension, Message, ModelEvent, ModelRequest, ModelStream, Outcome, Registry,
        RegistryUpdate, Tool, ToolContext, ToolSpec,
    };
    use tauri::Manager;

    struct Fixture;
    struct ImmediateModel(std::sync::atomic::AtomicUsize);
    #[async_trait::async_trait]
    impl Model for ImmediateModel {
        async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Fixture.stream(request).await
        }
    }
    struct StalledModel(std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>);
    #[async_trait::async_trait]
    impl Model for StalledModel {
        async fn stream(&self, _: ModelRequest) -> pi_rs_core::Result<ModelStream> {
            self.0.lock().unwrap().take().unwrap().send(()).unwrap();
            std::future::pending().await
        }
    }
    #[async_trait::async_trait]
    impl Model for Fixture {
        async fn stream(&self, _: ModelRequest) -> pi_rs_core::Result<ModelStream> {
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text("fixture answer".into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                }),
            ])))
        }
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

    struct ProgressFixture;

    #[async_trait::async_trait]
    impl Model for ProgressFixture {
        async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
            if matches!(
                request.messages.last(),
                Some(pi_rs_core::Message::Tool { .. })
            ) {
                return Fixture.stream(request).await;
            }
            Ok(Box::pin(futures_util::stream::iter([Ok(
                ModelEvent::Complete {
                    calls: vec![pi_rs_core::ToolCall {
                        id: "preview-call".into(),
                        name: "preview".into(),
                        arguments: "{}".into(),
                    }],
                    usage: None,
                },
            )])))
        }
    }

    impl pi_rs_core::Extension for ProgressFixture {
        fn id(&self) -> &str {
            "progress-fixture"
        }

        fn tools(&self) -> Vec<Arc<dyn pi_rs_core::Tool>> {
            vec![Arc::new(Self)]
        }
    }

    #[async_trait::async_trait]
    impl pi_rs_core::Tool for ProgressFixture {
        fn spec(&self) -> pi_rs_core::ToolSpec {
            pi_rs_core::ToolSpec {
                name: "preview".into(),
                description: "Synthetic tool progress".into(),
                parameters: serde_json::json!({"type":"object"}),
            }
        }

        fn script_output_schema(&self) -> Option<Arc<serde_json::Value>> {
            Some(Arc::new(serde_json::json!({"type":"string"})))
        }

        async fn invoke(
            &self,
            _: serde_json::Value,
            _: pi_rs_core::ToolContext,
        ) -> pi_rs_core::Outcome {
            unreachable!("fixture needs a tool host")
        }

        async fn invoke_with_host(
            &self,
            _: serde_json::Value,
            _: pi_rs_core::ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: Arc<dyn pi_rs_core::ToolHost>,
        ) -> pi_rs_core::Outcome {
            host.report_progress(serde_json::json!({"content":[{"type":"text","text":"preview"}]}))
                .await
                .unwrap();
            pi_rs_core::Outcome::Succeeded("final".into())
        }
    }

    #[tauri::command]
    async fn tool_inventory(
        state: tauri::State<'_, AppState>,
    ) -> Result<serde_json::Value, String> {
        let session = state.session.lock().await;
        let session = session.as_ref().ok_or("session closed")?;
        let schemas = session
            .script_output_schemas()
            .into_iter()
            .map(|(name, schema)| (name, Arc::unwrap_or_clone(schema)))
            .collect::<serde_json::Map<_, _>>();
        Ok(serde_json::json!({
            "active": session.active_tool_names(),
            "callable": session.callable_tool_names(),
            "outputSchemas": schemas,
        }))
    }

    #[test]
    fn mock_ipc_reads_programmatic_tools_without_advertising_them() {
        let mut session = SessionBuilder::new(Arc::new(ProgressFixture), "fixture")
            .extension(Arc::new(ProgressFixture))
            .unwrap()
            .in_memory()
            .unwrap();
        session.set_active_tools([]).unwrap();
        let app = tauri::test::mock_builder()
            .manage(session_state_from_session(session))
            .invoke_handler(tauri::generate_handler![tool_inventory, commands::close])
            .build(tauri::test::mock_context(tauri::test::noop_assets()))
            .unwrap();
        let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
            .build()
            .unwrap();
        let invoke = |command| {
            tauri::test::get_ipc_response(&webview, request(command, serde_json::json!({})))
        };
        assert_eq!(
            invoke("tool_inventory")
                .unwrap()
                .deserialize::<serde_json::Value>()
                .unwrap(),
            serde_json::json!({
                "active": [],
                "callable": ["preview"],
                "outputSchemas": {"preview": {"type":"string"}},
            })
        );
        invoke("close").unwrap();
        assert_eq!(invoke("tool_inventory").unwrap_err(), "session closed");
    }

    #[test]
    fn mock_ipc_prompt_feeds_tool_progress() {
        let session = SessionBuilder::new(Arc::new(ProgressFixture), "fixture")
            .extension(Arc::new(ProgressFixture))
            .unwrap()
            .in_memory()
            .unwrap();
        let mut progress = session.subscribe_tool_progress();
        let app = tauri::test::mock_builder()
            .manage(session_state_from_session(session))
            .invoke_handler(tauri::generate_handler![commands::prompt, commands::close])
            .build(tauri::test::mock_context(tauri::test::noop_assets()))
            .unwrap();
        let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
            .build()
            .unwrap();
        let response = tauri::test::get_ipc_response(
            &webview,
            request("prompt", serde_json::json!({"text":"run preview"})),
        )
        .unwrap();
        assert_eq!(response.deserialize::<String>().unwrap(), "fixture answer");
        let update = progress.try_recv().unwrap();
        assert_eq!(
            serde_json::to_value(update.as_ref()).unwrap(),
            serde_json::json!({
                "operationId":update.operation_id,
                "toolCallId":"preview-call", "toolName":"preview", "args":{},
                "partialResult":{"content":[{"type":"text","text":"preview"}]}
            })
        );
        tauri::test::get_ipc_response(&webview, request("close", serde_json::json!({}))).unwrap();
        assert_eq!(
            progress.try_recv().unwrap_err(),
            tokio::sync::broadcast::error::TryRecvError::Closed
        );
    }

    #[test]
    fn mock_ipc_reuses_managed_session_and_dispatches_commands() {
        let app = configure(tauri::test::mock_builder(), Arc::new(Fixture), "fixture")
            .unwrap()
            .build(tauri::test::mock_context(tauri::test::noop_assets()))
            .unwrap();
        let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
            .build()
            .unwrap();
        for text in ["first", "second"] {
            let response = tauri::test::get_ipc_response(
                &webview,
                request("prompt", serde_json::json!({"text":text})),
            )
            .unwrap();
            assert_eq!(response.deserialize::<String>().unwrap(), "fixture answer");
        }
        assert!(
            tauri::test::get_ipc_response(&webview, request("abort", serde_json::json!({})))
                .is_ok()
        );
        tauri::async_runtime::block_on(async {
            let state = app.state::<AppState>();
            let session = state.session.lock().await;
            assert_eq!(session.as_ref().unwrap().messages().unwrap().len(), 4);
        });
        assert!(
            tauri::test::get_ipc_response(&webview, request("close", serde_json::json!({})))
                .is_ok()
        );
        assert!(
            tauri::test::get_ipc_response(
                &webview,
                request("prompt", serde_json::json!({"text":"after close"}))
            )
            .is_err()
        );
    }

    #[derive(Debug, PartialEq, Eq)]
    struct HostResourceProfile {
        display_name: &'static str,
        resource_names: &'static [&'static str],
    }

    struct HostProfiles {
        current: Arc<HostResourceProfile>,
        prepared: Arc<HostResourceProfile>,
        update: RegistryUpdate,
    }

    #[tauri::command]
    async fn reload_host_profile(
        state: tauri::State<'_, AppState>,
        profiles: tauri::State<'_, Mutex<HostProfiles>>,
    ) -> Result<(), String> {
        // Combined readers and reloads lock the session before the host profile.
        let mut session = state.session.lock().await;
        if *state.closing.borrow() {
            return Err("session is closing".into());
        }
        let session = session
            .as_mut()
            .ok_or_else(|| "session is closed".to_owned())?;
        let mut profiles = profiles.lock().await;
        let HostProfiles {
            current,
            prepared,
            update,
        } = &mut *profiles;
        let mut replacement = prepared.clone();
        session
            .reload_with_host_state(update, current, &mut replacement)
            .await
            .map_err(|error| error.to_string())
    }

    #[test]
    fn mock_ipc_reloads_host_profile_in_the_managed_session() {
        #[derive(Default)]
        struct CapturingModel(std::sync::Mutex<Vec<ModelRequest>>);

        #[async_trait::async_trait]
        impl Model for CapturingModel {
            async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
                self.0.lock().unwrap().push(request.clone());
                Fixture.stream(request).await
            }
        }

        struct ProfileExtension(&'static str);
        impl Extension for ProfileExtension {
            fn id(&self) -> &str {
                "host-profile"
            }

            fn tools(&self) -> Vec<Arc<dyn Tool>> {
                vec![Arc::new(ProfileTool(self.0))]
            }
        }

        struct ProfileTool(&'static str);
        #[async_trait::async_trait]
        impl Tool for ProfileTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: self.0.into(),
                    description: "Host-approved fixture tool".into(),
                    parameters: serde_json::json!({"type":"object"}),
                }
            }

            async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
                Outcome::Succeeded(self.0.into())
            }
        }

        let model = Arc::new(CapturingModel::default());
        let session = SessionBuilder::new(model.clone(), "fixture")
            .extension(Arc::new(ProfileExtension("host_before_tool")))
            .unwrap()
            .system_prompt("host before prompt")
            .in_memory()
            .unwrap();
        let before_profile = Arc::new(HostResourceProfile {
            display_name: "Host before",
            resource_names: &["before-template"],
        });
        let after_profile = Arc::new(HostResourceProfile {
            display_name: "Host after",
            resource_names: &["after-template", "after-theme"],
        });
        let app = tauri::test::mock_builder()
            .manage(session_state_from_session(session))
            .manage(Mutex::new(HostProfiles {
                current: before_profile.clone(),
                prepared: after_profile.clone(),
                update: RegistryUpdate {
                    registry: Registry::compose(
                        vec![Arc::new(ProfileExtension("host_after_tool"))],
                        &Default::default(),
                    )
                    .unwrap(),
                    system_prompt: Some("host after prompt".into()),
                },
            }))
            .invoke_handler(tauri::generate_handler![
                commands::prompt,
                reload_host_profile,
                commands::close
            ])
            .build(tauri::test::mock_context(tauri::test::noop_assets()))
            .unwrap();
        let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
            .build()
            .unwrap();
        let invoke = |command, body| {
            tauri::test::get_ipc_response(&webview, request(command, body)).unwrap()
        };
        let checkpoint = || {
            tauri::async_runtime::block_on(async {
                let state = app.state::<AppState>();
                let session = state.session.lock().await;
                let session = session.as_ref().unwrap();
                let profiles = app.state::<Mutex<HostProfiles>>();
                let profiles = profiles.lock().await;
                let head = session.journal().unwrap().head();
                (
                    (session.session_id().unwrap(), head),
                    (
                        profiles.current.clone(),
                        session.configured_system_prompt().to_owned(),
                    ),
                )
            })
        };

        assert_eq!(
            invoke("prompt", serde_json::json!({"text":"before reload"}))
                .deserialize::<String>()
                .unwrap(),
            "fixture answer"
        );
        let (history, before_reload) = checkpoint();
        assert_eq!(before_reload, (before_profile, "host before prompt".into()));

        let mut fork = tauri::async_runtime::block_on(async {
            let state = app.state::<AppState>();
            let session = state.session.lock().await;
            session.as_ref().unwrap().fork_at(history.1).unwrap()
        });
        let rejection = tauri::test::get_ipc_response(
            &webview,
            request("reload_host_profile", serde_json::json!({})),
        );
        assert!(
            rejection
                .unwrap_err()
                .as_str()
                .unwrap()
                .contains("close sessions sharing these extension connections before reloading")
        );
        let (rejected_history, rejected_profile) = checkpoint();
        assert_eq!(rejected_history, history);
        assert_eq!(rejected_profile, before_reload);
        tauri::async_runtime::block_on(fork.close()).unwrap();
        drop(fork);

        // Extra IPC keys cannot override the profile managed by the native host.
        invoke(
            "reload_host_profile",
            serde_json::json!({
                "extensionPath": "/webview-chosen/extension",
                "systemPrompt": "webview override",
                "displayName": "webview override",
                "resourceNames": ["/webview-chosen/template"],
            }),
        );
        assert_eq!(
            checkpoint(),
            (history, (after_profile, "host after prompt".into()))
        );
        assert_eq!(
            invoke("prompt", serde_json::json!({"text":"after reload"}))
                .deserialize::<String>()
                .unwrap(),
            "fixture answer"
        );
        invoke("close", serde_json::json!({}));

        let requests = model.0.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for (request, prompt, tool) in [
            (&requests[0], "host before prompt", "host_before_tool"),
            (&requests[1], "host after prompt", "host_after_tool"),
        ] {
            assert!(matches!(
                request.messages.first(),
                Some(Message::System { content }) if content == prompt
            ));
            assert_eq!(
                request
                    .tools
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .collect::<Vec<_>>(),
                [tool]
            );
        }
        assert!(requests[1].messages.iter().any(|message| matches!(
            message,
            Message::User { content } if content == "before reload"
        )));
    }

    #[test]
    fn mock_ipc_close_aborts_active_and_queued_prompts() {
        use std::time::Duration;
        let (entered, started) = std::sync::mpsc::channel();
        let app = configure(
            tauri::test::mock_builder(),
            Arc::new(StalledModel(std::sync::Mutex::new(Some(entered)))),
            "fixture",
        )
        .unwrap()
        .build(tauri::test::mock_context(tauri::test::noop_assets()))
        .unwrap();
        let mut events = tauri::async_runtime::block_on(async {
            app.state::<AppState>()
                .session
                .lock()
                .await
                .as_ref()
                .unwrap()
                .subscribe()
        });
        let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
            .build()
            .unwrap();
        let prompt_view = webview.clone();
        let (prompt_sender, prompt_result) = std::sync::mpsc::channel();
        let prompt_thread = std::thread::spawn(move || {
            let response = tauri::test::get_ipc_response(
                &prompt_view,
                request("prompt", serde_json::json!({"text":"stall"})),
            );
            prompt_sender.send(response.is_err()).unwrap();
        });
        started
            .recv_timeout(Duration::from_secs(5))
            .expect("prompt did not start");
        let queued_view = webview.clone();
        let (queued_sender, queued_result) = std::sync::mpsc::channel();
        let queued_thread = std::thread::spawn(move || {
            let response = tauri::test::get_ipc_response(
                &queued_view,
                request("prompt", serde_json::json!({"text":"queued"})),
            );
            queued_sender.send(response.is_err()).unwrap();
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while app
            .state::<AppState>()
            .admissions
            .load(std::sync::atomic::Ordering::SeqCst)
            < 2
        {
            assert!(
                std::time::Instant::now() < deadline,
                "second prompt was not admitted"
            );
            std::thread::yield_now();
        }
        let close_view = webview.clone();
        let (close_sender, close_result) = std::sync::mpsc::channel();
        let close_thread = std::thread::spawn(move || {
            let response =
                tauri::test::get_ipc_response(&close_view, request("close", serde_json::json!({})));
            close_sender.send(response.is_ok()).unwrap();
        });
        assert!(
            close_result
                .recv_timeout(Duration::from_secs(5))
                .expect("close blocked on prompt")
        );
        assert!(
            prompt_result
                .recv_timeout(Duration::from_secs(5))
                .expect("prompt was not aborted")
        );
        assert!(
            queued_result
                .recv_timeout(Duration::from_secs(5))
                .expect("queued prompt was not rejected")
        );
        close_thread.join().unwrap();
        prompt_thread.join().unwrap();
        queued_thread.join().unwrap();
        let mut ended = false;
        while let Ok(event) = events.try_recv() {
            if matches!(event, pi_rs_core::SessionEvent::RunEnded { .. }) {
                ended = true;
            }
        }
        assert!(ended, "cancelled run must emit its end event before close");
        assert!(
            tauri::test::get_ipc_response(
                &webview,
                request("prompt", serde_json::json!({"text":"after close"}))
            )
            .is_err()
        );
    }

    struct IdleWaitGate {
        polled: std::sync::mpsc::Sender<bool>,
        resume: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    #[tauri::command]
    async fn gated_wait_for_idle(
        state: tauri::State<'_, AppState>,
        gate: tauri::State<'_, IdleWaitGate>,
    ) -> Result<(), String> {
        let resume = gate.resume.lock().await.take().unwrap();
        let mut wait = std::pin::pin!(commands::wait_for_idle(state));
        gate.polled
            .send(futures_util::poll!(&mut wait).is_pending())
            .unwrap();
        resume.await.unwrap();
        wait.await
    }

    #[test]
    fn mock_ipc_idle_wait_rejects_close_before_sdk_teardown() {
        use std::{sync::mpsc, time::Duration};
        use tokio::sync::oneshot;

        let timeout = Duration::from_secs(5);
        let (entered, started) = mpsc::channel();
        let (polled, wait_polled) = mpsc::channel();
        let (resume, wait_resume) = oneshot::channel();
        let model = Arc::new(StalledModel(std::sync::Mutex::new(Some(entered))));
        let app = tauri::test::mock_builder()
            .manage(session_state(model, "fixture").unwrap())
            .manage(IdleWaitGate {
                polled,
                resume: Mutex::new(Some(wait_resume)),
            })
            .invoke_handler(tauri::generate_handler![
                commands::prompt,
                commands::close,
                gated_wait_for_idle
            ])
            .build(tauri::test::mock_context(tauri::test::noop_assets()))
            .unwrap();
        let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
            .build()
            .unwrap();
        let invoke = |command, body| {
            let webview = webview.clone();
            let request = request(command, body);
            let (reply, response) = mpsc::channel();
            std::thread::spawn(move || {
                let _ = reply.send(tauri::test::get_ipc_response(&webview, request));
            });
            response
        };

        let prompt = invoke("prompt", serde_json::json!({"text":"stall"}));
        started.recv_timeout(timeout).expect("prompt did not start");
        let idle = invoke("gated_wait_for_idle", serde_json::json!({}));
        assert!(
            wait_polled
                .recv_timeout(timeout)
                .expect("wait was not polled")
        );

        // Queue ahead of the close worker to hold the SDK open after the prompt releases it.
        let state = app.state::<AppState>();
        let mut reserve = std::pin::pin!(state.session.lock());
        tauri::async_runtime::block_on(async {
            assert!(futures_util::poll!(&mut reserve).is_pending());
        });
        let close = invoke("close", serde_json::json!({}));
        assert!(
            prompt
                .recv_timeout(timeout)
                .expect("prompt did not cancel")
                .is_err()
        );
        let guard = tauri::async_runtime::block_on(reserve);
        assert!(state.control.is_idle().unwrap());

        resume.send(()).unwrap();
        let error = idle
            .recv_timeout(timeout)
            .expect("idle wait did not respond before SDK teardown")
            .unwrap_err();
        assert_eq!(
            error,
            serde_json::json!(pi_rs_core::Error::Config("session is closed".into()).to_string())
        );
        drop(guard);
        close
            .recv_timeout(timeout)
            .expect("close did not finish")
            .unwrap();
    }

    #[test]
    fn mock_ipc_close_cancels_prompt_before_run_registration() {
        use std::time::Duration;
        let model = Arc::new(ImmediateModel(std::sync::atomic::AtomicUsize::new(0)));
        let app = configure(tauri::test::mock_builder(), model.clone(), "fixture")
            .unwrap()
            .build(tauri::test::mock_context(tauri::test::noop_assets()))
            .unwrap();
        let (entered, started) = std::sync::mpsc::channel();
        *app.state::<AppState>().startup_gate.lock().unwrap() = Some(entered);
        let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
            .build()
            .unwrap();
        let prompt_view = webview.clone();
        let (sender, result) = std::sync::mpsc::channel();
        let prompt_thread = std::thread::spawn(move || {
            let response = tauri::test::get_ipc_response(
                &prompt_view,
                request("prompt", serde_json::json!({"text":"starting"})),
            );
            sender.send(response.is_err()).unwrap();
        });
        started
            .recv_timeout(Duration::from_secs(5))
            .expect("prompt did not acquire session");
        let close_view = webview.clone();
        let (sender, close_result) = std::sync::mpsc::channel();
        let close_thread = std::thread::spawn(move || {
            let response =
                tauri::test::get_ipc_response(&close_view, request("close", serde_json::json!({})));
            sender.send(response.is_ok()).unwrap();
        });
        assert!(
            close_result
                .recv_timeout(Duration::from_secs(5))
                .expect("close blocked during startup")
        );
        assert!(
            result
                .recv_timeout(Duration::from_secs(5))
                .expect("startup was not cancelled")
        );
        assert_eq!(model.0.load(std::sync::atomic::Ordering::SeqCst), 0);
        prompt_thread.join().unwrap();
        close_thread.join().unwrap();
    }
}

#[cfg(test)]
mod close_cancellation_test {
    use super::*;
    use pi_rs_core::{
        Extension, ExtensionResult, ExtensionState, LifecycleEvent, ModelEvent, ModelRequest,
        ModelStream,
    };
    use tauri::Manager;
    struct Fixture;
    #[async_trait::async_trait]
    impl Model for Fixture {
        async fn stream(&self, _: ModelRequest) -> pi_rs_core::Result<ModelStream> {
            Ok(Box::pin(futures_util::stream::iter([Ok(
                ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                },
            )])))
        }
    }
    struct BlockingShutdown {
        entered: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release: Arc<tokio::sync::Notify>,
        completed: Arc<std::sync::atomic::AtomicBool>,
    }
    #[async_trait::async_trait]
    impl Extension for BlockingShutdown {
        fn id(&self) -> &str {
            "blocking-shutdown"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle(
            &self,
            event: &LifecycleEvent,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<()> {
            if matches!(event, LifecycleEvent::SessionShutdown { .. }) {
                self.entered
                    .lock()
                    .unwrap()
                    .take()
                    .unwrap()
                    .send(())
                    .unwrap();
                self.release.notified().await;
                self.completed
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            Ok(())
        }
    }
    #[test]
    fn cancelling_close_caller_does_not_cancel_shutdown_hook() {
        let (sender, entered) = std::sync::mpsc::channel();
        let release = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let extension = Arc::new(BlockingShutdown {
            entered: std::sync::Mutex::new(Some(sender)),
            release: release.clone(),
            completed: completed.clone(),
        });
        let mut session = SessionBuilder::new(Arc::new(Fixture), "fixture")
            .extension(extension)
            .unwrap()
            .in_memory()
            .unwrap();
        tauri::async_runtime::block_on(session.start()).unwrap();
        let app = tauri::test::mock_builder()
            .manage(session_state_from_session(session))
            .build(tauri::test::mock_context(tauri::test::noop_assets()))
            .unwrap();
        let handle = app.handle().clone();
        let task = tauri::async_runtime::spawn(async move {
            commands::close(handle.state::<AppState>()).await
        });
        entered
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        task.abort();
        assert!(tauri::async_runtime::block_on(task).is_err());
        let result = tauri::async_runtime::block_on(async {
            let mut reentered = Box::pin(commands::close(app.state::<AppState>()));
            assert!(futures_util::poll!(&mut reentered).is_pending());
            assert!(!completed.load(std::sync::atomic::Ordering::SeqCst));
            release.notify_one();
            reentered.await
        });
        assert!(result.is_ok());
        assert!(completed.load(std::sync::atomic::Ordering::SeqCst));
    }
    #[test]
    fn tauri_reenters_pending_sdk_close_after_cancelling_the_waiter() {
        let (sender, entered) = std::sync::mpsc::channel();
        let release = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut session = SessionBuilder::new(Arc::new(Fixture), "fixture")
            .extension(Arc::new(BlockingShutdown {
                entered: std::sync::Mutex::new(Some(sender)),
                release: release.clone(),
                completed: completed.clone(),
            }))
            .unwrap()
            .in_memory()
            .unwrap();
        tauri::async_runtime::block_on(session.start()).unwrap();
        let mut events = session.subscribe();
        let app = tauri::test::mock_builder()
            .manage(session_state_from_session(session))
            .build(tauri::test::mock_context(tauri::test::noop_assets()))
            .unwrap();
        let handle = app.handle().clone();
        let waiter = tauri::async_runtime::spawn(async move {
            let state = handle.state::<AppState>();
            let mut session = state.session.lock().await;
            session.as_mut().unwrap().close().await
        });
        entered
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        waiter.abort();
        assert!(tauri::async_runtime::block_on(waiter).is_err());

        tauri::async_runtime::block_on(async {
            let mut reentered = Box::pin(commands::close(app.state::<AppState>()));
            assert!(futures_util::poll!(&mut reentered).is_pending());
            assert!(!completed.load(std::sync::atomic::Ordering::SeqCst));
            assert!(matches!(
                events.try_recv(),
                Err(tokio::sync::broadcast::error::TryRecvError::Empty)
            ));
            release.notify_one();
            reentered.await.unwrap();
        });
        assert!(completed.load(std::sync::atomic::Ordering::SeqCst));
        assert!(matches!(
            events.try_recv(),
            Ok(pi_rs_core::SessionEvent::Closed)
        ));
    }

    struct PanickingShutdown;
    #[async_trait::async_trait]
    impl Extension for PanickingShutdown {
        fn id(&self) -> &str {
            "panic-shutdown"
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_session_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle(
            &self,
            event: &LifecycleEvent,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<()> {
            assert!(
                !matches!(event, LifecycleEvent::SessionShutdown { .. }),
                "test shutdown panic"
            );
            Ok(())
        }
    }
    #[test]
    fn panicking_shutdown_reports_same_error_to_later_callers() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("pi-tauri-panic-{}-{unique}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("session.jsonl");
        let mut session = SessionBuilder::new(Arc::new(Fixture), "fixture")
            .extension(Arc::new(PanickingShutdown))
            .unwrap()
            .open(&path)
            .unwrap();
        tauri::async_runtime::block_on(session.start()).unwrap();
        let app = tauri::test::mock_builder()
            .manage(session_state_from_session(session))
            .build(tauri::test::mock_context(tauri::test::noop_assets()))
            .unwrap();
        let first = tauri::async_runtime::block_on(commands::close(app.state::<AppState>()));
        let second = tauri::async_runtime::block_on(commands::close(app.state::<AppState>()));
        assert_eq!(
            first,
            Err("session: session shutdown task did not complete".to_owned())
        );
        assert_eq!(second, first);
        let reopened = SessionBuilder::new(Arc::new(Fixture), "fixture")
            .open(&path)
            .unwrap();
        drop(reopened);
        drop(app);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn aborted_shutdown_worker_releases_waiting_session() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("pi-tauri-abort-{}-{unique}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("session.jsonl");
        let session = SessionBuilder::new(Arc::new(Fixture), "fixture")
            .open(&path)
            .unwrap();
        let app = tauri::test::mock_builder()
            .manage(session_state_from_session(session))
            .build(tauri::test::mock_context(tauri::test::noop_assets()))
            .unwrap();
        let state = app.state::<AppState>();
        let guard = tauri::async_runtime::block_on(state.session.lock());
        let handle = app.handle().clone();
        let caller = tauri::async_runtime::spawn(async move {
            commands::close(handle.state::<AppState>()).await
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let abort = loop {
            if let Some(abort) = state.shutdown_abort.lock().unwrap().take() {
                break abort;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "shutdown worker was not started"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        };
        abort.abort();
        drop(guard);
        let result = tauri::async_runtime::block_on(caller).unwrap();
        assert_eq!(result, Err("shutdown task did not complete".to_owned()));
        let reopened = SessionBuilder::new(Arc::new(Fixture), "fixture")
            .open(&path)
            .unwrap();
        drop(reopened);
        drop(app);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
