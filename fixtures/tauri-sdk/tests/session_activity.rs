//! Read SDK session activity over mock IPC while the host owns a running prompt.
use std::{
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};

use futures_util::{StreamExt, stream};
use pi_rs_core::{
    Error, Model, ModelEvent, ModelRequest, ModelStream, SessionBuilder, SessionControl,
};
use pi_rs_tauri_sdk_fixture::{commands, session_state_from_session};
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
fn session_activity_is_readable_while_prompt_holds_managed_session() {
    let (entered, blocked) = mpsc::channel();
    let (release, wait_for_release) = oneshot::channel();
    let model = Arc::new(BlockedModel {
        entered,
        release: Mutex::new(Some(wait_for_release)),
    });
    let session = SessionBuilder::new(model, "fixture").in_memory().unwrap();
    let control = session.controls();
    let app = tauri::test::mock_builder()
        .manage(session_state_from_session(session))
        .manage(control)
        .invoke_handler(tauri::generate_handler![
            commands::prompt,
            commands::close,
            session_activity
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
    let prompt = invoke("prompt", json!({"text": "hello"}));
    blocked.recv_timeout(TIMEOUT).expect("model did not block");
    assert_eq!(activity(), json!({"streaming": true, "idle": false}));

    release.send(()).unwrap();
    let answer = prompt.recv_timeout(TIMEOUT).expect("prompt did not finish");
    assert_eq!(answer.unwrap().deserialize::<String>().unwrap(), "answer");
    assert_eq!(activity(), json!({"streaming": false, "idle": true}));
    invoke("close", json!({}))
        .recv_timeout(TIMEOUT)
        .expect("close did not finish")
        .unwrap();
}
