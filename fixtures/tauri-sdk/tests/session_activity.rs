//! Read SDK session activity over mock IPC while the host owns a running prompt.
use std::{
    future::{Future, poll_fn},
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};

use futures_util::{StreamExt, stream};
use pi_rs_core::{
    Error, Model, ModelEvent, ModelRequest, ModelStream, SessionBuilder, SessionControl,
};
use pi_rs_tauri_sdk_fixture::{AppState, commands, configure, session_state_from_session};
use serde_json::{Value, json};
use tokio::sync::oneshot;

const TIMEOUT: Duration = Duration::from_secs(5);

struct BlockedModel {
    entered: mpsc::Sender<()>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
}

#[async_trait::async_trait]
impl Model for BlockedModel {
    async fn stream(&self, _: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        let entered = self.entered.clone();
        let release = self.release.lock().unwrap().take().unwrap();
        let completion = stream::once(async move {
            entered.send(()).map_err(|_| Error::Cancelled)?;
            release.await.map_err(|_| Error::Cancelled)?;
            Ok(ModelEvent::Complete {
                calls: vec![],
                usage: None,
            })
        });
        Ok(Box::pin(
            stream::iter([Ok(ModelEvent::Text("answer".into()))]).chain(completion),
        ))
    }
}

#[tauri::command]
fn session_activity(control: tauri::State<'_, SessionControl>) -> Result<Value, String> {
    let streaming = control.is_streaming().map_err(|error| error.to_string())?;
    let idle = control.is_idle().map_err(|error| error.to_string())?;
    Ok(json!({"streaming": streaming, "idle": idle}))
}

struct WaitProbe(Mutex<Option<mpsc::Sender<bool>>>);

#[tauri::command]
async fn observe_idle_wait(
    state: tauri::State<'_, AppState>,
    probe: tauri::State<'_, WaitProbe>,
) -> Result<(), String> {
    let mut polled = probe.0.lock().unwrap().take();
    let mut wait = std::pin::pin!(commands::wait_for_idle(state));
    poll_fn(|cx| {
        let result = wait.as_mut().poll(cx);
        if let Some(polled) = polled.take() {
            polled.send(result.is_pending()).unwrap();
        }
        result
    })
    .await
}

fn request(command: &str, body: Value) -> tauri::webview::InvokeRequest {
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
fn default_handler_exposes_idle_wait_during_prompt_and_after_close() {
    use tauri::ipc::InvokeResponse;

    let (entered, blocked) = mpsc::channel();
    let (release, wait_for_release) = oneshot::channel();
    let model = Arc::new(BlockedModel {
        entered,
        release: Mutex::new(Some(wait_for_release)),
    });
    let app = configure(tauri::test::mock_builder(), model, "fixture")
        .unwrap()
        .build(tauri::test::mock_context(tauri::test::noop_assets()))
        .unwrap();
    let window = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();
    let webview: &tauri::Webview<tauri::test::MockRuntime> = window.as_ref();
    let invoke = |command, body| {
        let (sender, receiver) = mpsc::channel();
        webview.clone().on_message(
            request(command, body),
            Box::new(move |_, _, result, _, _| {
                let _ = sender.send(result);
            }),
        );
        receiver
    };

    assert!(matches!(
        invoke("wait_for_idle", json!({}))
            .recv_timeout(TIMEOUT)
            .unwrap(),
        InvokeResponse::Ok(_)
    ));
    let prompt = invoke("prompt", json!({"text":"hello"}));
    blocked.recv_timeout(TIMEOUT).expect("model did not block");
    let waiting = invoke("wait_for_idle", json!({}));
    assert!(matches!(
        waiting.recv_timeout(Duration::from_millis(25)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));

    release.send(()).unwrap();
    assert!(matches!(
        waiting.recv_timeout(TIMEOUT).unwrap(),
        InvokeResponse::Ok(_)
    ));
    assert!(matches!(
        prompt.recv_timeout(TIMEOUT).unwrap(),
        InvokeResponse::Ok(_)
    ));
    assert!(matches!(
        invoke("close", json!({})).recv_timeout(TIMEOUT).unwrap(),
        InvokeResponse::Ok(_)
    ));
    assert!(matches!(
        invoke("wait_for_idle", json!({})).recv_timeout(TIMEOUT).unwrap(),
        InvokeResponse::Err(tauri::ipc::InvokeError(message)) if message == Error::Config("session is closed".into()).to_string()
    ));
}

#[test]
fn a_separate_ipc_can_read_activity_and_wait_while_the_prompt_holds_managed_session() {
    check_activity_during_prompt(false);
}

#[test]
fn pending_idle_ipc_succeeds_after_abort_without_close() {
    check_activity_during_prompt(true);
}

fn check_activity_during_prompt(abort: bool) {
    let (entered, blocked) = mpsc::channel();
    let (release, wait_for_release) = oneshot::channel();
    let model = Arc::new(BlockedModel {
        entered,
        release: Mutex::new(Some(wait_for_release)),
    });
    let session = SessionBuilder::new(model, "fixture").in_memory().unwrap();
    let control = session.controls();
    let (polled, wait_polled) = mpsc::channel();
    let app = tauri::test::mock_builder()
        .manage(session_state_from_session(session))
        .manage(control)
        .manage(WaitProbe(Mutex::new(Some(polled))))
        .invoke_handler(tauri::generate_handler![
            commands::prompt,
            commands::abort,
            commands::close,
            commands::wait_for_idle,
            session_activity,
            observe_idle_wait
        ])
        .build(tauri::test::mock_context(tauri::test::noop_assets()))
        .unwrap();
    let webview = tauri::WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();

    // Invoke separately so a status query blocked behind the prompt fails with a timeout.
    let invoke = |command, body| {
        let webview = webview.clone();
        let request = request(command, body);
        let (reply, response) = mpsc::channel();
        thread::spawn(move || {
            let _ = reply.send(tauri::test::get_ipc_response(&webview, request));
        });
        response
    };
    let activity = || {
        invoke("session_activity", json!({}))
            .recv_timeout(TIMEOUT)
            .expect("session activity query did not finish")
            .unwrap()
            .deserialize::<Value>()
            .unwrap()
    };

    assert_eq!(activity(), json!({"streaming": false, "idle": true}));
    invoke("wait_for_idle", json!({}))
        .recv_timeout(TIMEOUT)
        .expect("idle session did not reply immediately")
        .unwrap();
    let prompt = invoke("prompt", json!({"text": "hello"}));
    blocked.recv_timeout(TIMEOUT).expect("model did not block");
    assert_eq!(activity(), json!({"streaming": true, "idle": false}));
    let idle = invoke("observe_idle_wait", json!({}));
    assert!(
        wait_polled
            .recv_timeout(TIMEOUT)
            .expect("wait command was not polled")
    );
    assert!(matches!(idle.try_recv(), Err(mpsc::TryRecvError::Empty)));

    if abort {
        invoke("abort", json!({}))
            .recv_timeout(TIMEOUT)
            .expect("abort did not reply")
            .unwrap();
    } else {
        release.send(()).unwrap();
    }
    idle.recv_timeout(TIMEOUT)
        .expect("wait command did not reply when the prompt settled")
        .unwrap();
    let answer = prompt.recv_timeout(TIMEOUT).expect("prompt did not finish");
    if abort {
        assert!(answer.is_err());
    } else {
        assert_eq!(answer.unwrap().deserialize::<String>().unwrap(), "answer");
    }
    assert_eq!(activity(), json!({"streaming": false, "idle": true}));
    invoke("close", json!({}))
        .recv_timeout(TIMEOUT)
        .expect("close did not finish")
        .unwrap();
    assert!(
        invoke("wait_for_idle", json!({}))
            .recv_timeout(TIMEOUT)
            .expect("closed session did not reply")
            .is_err()
    );
}
