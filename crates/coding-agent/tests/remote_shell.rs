use futures_util::stream;
use pi_rs::*;
use pi_rs_coding_agent::coding::{
    BashOperations, CodingTools, ReadOperations, RemotePathOptions, ShellConfig, ShellOutputStore,
    ShellSpawnContext, create_bash_tool, create_bash_tool_with_shell_outputs,
    create_read_tool_with_options_and_shell_outputs, create_read_tool_with_shell_outputs,
};
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default)]
struct Remote {
    calls: Mutex<Vec<(String, PathBuf)>>,
}

#[tokio::test]
async fn pre_cancelled_remote_shell_keeps_existing_cancellation_result() {
    let remote = Arc::new(Remote::default());
    let tool = create_bash_tool(
        std::env::temp_dir().as_path(),
        ShellConfig::default(),
        remote.clone(),
    )
    .unwrap();
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let result = tool
        .invoke(
            json!({"command":"test"}),
            ToolContext {
                operation_id: uuid::Uuid::nil(),
                cancellation,
            },
        )
        .await;
    assert!(matches!(result, Outcome::Failed(message) if message == "execution cancelled"));
    assert!(remote.calls.lock().unwrap().is_empty());
}

#[derive(Default)]
struct EnvironmentCapture(
    Mutex<Vec<std::collections::BTreeMap<std::ffi::OsString, std::ffi::OsString>>>,
);

#[async_trait::async_trait]
impl BashOperations for EnvironmentCapture {
    async fn exec(
        &self,
        context: ShellSpawnContext,
        _: Option<Duration>,
        _: CancellationToken,
        _: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) -> Result<Option<i32>> {
        self.0.lock().unwrap().push(context.env);
        Ok(Some(0))
    }
}

struct LocalEnvironmentCapture(Arc<EnvironmentCapture>);

#[async_trait::async_trait]
impl BashOperations for LocalEnvironmentCapture {
    fn is_local(&self) -> bool {
        true
    }

    async fn exec(
        &self,
        context: ShellSpawnContext,
        timeout: Option<Duration>,
        cancellation: CancellationToken,
        output: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) -> Result<Option<i32>> {
        self.0.exec(context, timeout, cancellation, output).await
    }
}

#[tokio::test]
async fn remote_environment_is_opt_in_and_hook_can_supply_variables() {
    let capture = Arc::new(EnvironmentCapture::default());
    let context = || ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: CancellationToken::new(),
    };
    let hook = Arc::new(|mut context: ShellSpawnContext| {
        context
            .env
            .insert("EXPLICIT_REMOTE_VALUE".into(), "allowed".into());
        Ok(context)
    });
    let tool = create_bash_tool(
        std::env::temp_dir().as_path(),
        ShellConfig::default().with_spawn_hook(hook),
        capture.clone(),
    )
    .unwrap();
    tool.invoke(json!({"command":"test"}), context()).await;
    let tool = create_bash_tool(
        std::env::temp_dir().as_path(),
        ShellConfig::default().with_remote_environment(true),
        capture.clone(),
    )
    .unwrap();
    tool.invoke(json!({"command":"test"}), context()).await;
    let tool = create_bash_tool(
        std::env::temp_dir().as_path(),
        ShellConfig::default(),
        Arc::new(LocalEnvironmentCapture(capture.clone())),
    )
    .unwrap();
    tool.invoke(json!({"command":"test"}), context()).await;
    let captured = capture.0.lock().unwrap();
    assert_eq!(captured[0].len(), 1);
    assert_eq!(
        captured[0]
            .get(std::ffi::OsStr::new("EXPLICIT_REMOTE_VALUE"))
            .unwrap(),
        "allowed"
    );
    assert!(
        captured[1] == captured[2],
        "opt-in remote and local environments must match"
    );
    if let Some(host_path) = std::env::var_os("PATH") {
        let path = captured[1]
            .iter()
            .find(|(key, _)| key.to_string_lossy().eq_ignore_ascii_case("PATH"))
            .expect("host PATH must be inherited");
        let inherited: Vec<_> = std::env::split_paths(path.1).collect();
        let original: Vec<_> = std::env::split_paths(&host_path).collect();
        assert!(
            inherited.ends_with(&original),
            "host PATH entries must be preserved"
        );
    }
}

struct DenyRead;
#[async_trait::async_trait]
impl ReadOperations for DenyRead {
    async fn access(&self, _: &Path) -> Result<()> {
        Err(Error::Config("remote access denied".into()))
    }
    async fn read_file(&self, _: &Path) -> Result<Vec<u8>> {
        unreachable!()
    }
}

struct Lines;
#[async_trait::async_trait]
impl BashOperations for Lines {
    async fn exec(
        &self,
        _: ShellSpawnContext,
        _: Option<Duration>,
        _: CancellationToken,
        out: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) -> Result<Option<i32>> {
        out.send("hello\n".repeat(11_000).into_bytes())
            .await
            .unwrap();
        Ok(Some(0))
    }
}

#[tokio::test]
async fn paired_remote_read_can_page_only_its_shell_transcripts() {
    let store = ShellOutputStore::default();
    let bash = create_bash_tool_with_shell_outputs(
        std::env::temp_dir().as_path(),
        ShellConfig::default(),
        Arc::new(Lines),
        store.clone(),
    )
    .unwrap();
    let read = create_read_tool_with_shell_outputs(
        std::env::temp_dir().as_path(),
        Arc::new(DenyRead),
        store.clone(),
    )
    .unwrap();
    let unrelated = create_read_tool_with_shell_outputs(
        std::env::temp_dir().as_path(),
        Arc::new(DenyRead),
        ShellOutputStore::default(),
    )
    .unwrap();
    let context = || ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: CancellationToken::new(),
    };
    let result = bash.invoke(json!({"command":"large"}), context()).await;
    let path = match result {
        Outcome::TextResultWithStructuredContent {
            details: Some(details),
            ..
        } => details["fullOutputPath"].as_str().unwrap().to_owned(),
        other => panic!("unexpected result: {other:?}"),
    };
    let page = read
        .invoke(json!({"path":path, "offset":2, "limit":1}), context())
        .await;
    assert!(matches!(page, Outcome::Succeeded(text) if text.starts_with("hello\n")));
    let transcript = Path::new(&path);
    let combined = create_read_tool_with_options_and_shell_outputs(
        std::env::temp_dir().as_path(),
        Arc::new(DenyRead),
        RemotePathOptions {
            remote_home: Some(transcript.parent().unwrap().to_owned()),
        },
        store,
    )
    .unwrap();
    let home_path = format!("~/{}", transcript.file_name().unwrap().to_string_lossy());
    let page = combined
        .invoke(json!({"path":home_path, "offset":2, "limit":1}), context())
        .await;
    assert!(matches!(page, Outcome::Succeeded(text) if text.starts_with("hello\n")));
    let denied = unrelated.invoke(json!({"path":path}), context()).await;
    assert!(matches!(denied, Outcome::Failed(text) if text.contains("remote access denied")));
    std::fs::remove_file(path).unwrap();
}

#[derive(Default)]
struct TranscriptReadBackend {
    access_error: Option<std::io::ErrorKind>,
    calls: Mutex<Vec<PathBuf>>,
}

#[async_trait::async_trait]
impl ReadOperations for TranscriptReadBackend {
    async fn access(&self, path: &Path) -> Result<()> {
        self.calls.lock().unwrap().push(path.to_owned());
        match self.access_error {
            Some(kind) => Err(std::io::Error::from(kind).into()),
            None => Ok(()),
        }
    }

    async fn read_file(&self, _: &Path) -> Result<Vec<u8>> {
        assert!(self.access_error.is_none());
        Ok(b"backend content".to_vec())
    }
}

fn run_with_shell_temp_dir(test: &str, root_variable: &str, root: &Path, logs: &Path) {
    // Keep the spill directory override isolated from other tests.
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(root_variable, root)
        .env("TMPDIR", logs)
        .env("TMP", logs)
        .env("TEMP", logs)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success() && stdout.contains("1 passed"),
        "{stdout}{}",
        String::from_utf8_lossy(&child.stderr),
    );
}

#[tokio::test]
async fn remote_read_tries_published_transcripts_in_filename_order() {
    use std::io::ErrorKind::{NotFound, PermissionDenied};

    const CHILD_ROOT: &str = "PI_RS_TEST_REMOTE_SHELL_VARIANT_ROOT";
    let Some(root) = std::env::var_os(CHILD_ROOT) else {
        let root = tempfile::tempdir().unwrap();
        let logs = root.path().join("pi logs");
        std::fs::create_dir(&logs).unwrap();
        run_with_shell_temp_dir(
            "remote_read_tries_published_transcripts_in_filename_order",
            CHILD_ROOT,
            root.path(),
            &logs,
        );
        return;
    };
    let root = PathBuf::from(root);
    let store = ShellOutputStore::default();
    let bash = create_bash_tool_with_shell_outputs(
        &root,
        ShellConfig::default(),
        Arc::new(Lines),
        store.clone(),
    )
    .unwrap();
    let context = || ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: CancellationToken::new(),
    };
    let result = bash.invoke(json!({"command":"large"}), context()).await;
    let Outcome::TextResultWithStructuredContent {
        details: Some(details),
        ..
    } = result
    else {
        panic!("unexpected result: {result:?}");
    };
    let published = Path::new(details["fullOutputPath"].as_str().unwrap());
    let logs = root.join("pi logs");
    assert_eq!(
        published.parent().unwrap().canonicalize().unwrap(),
        logs.canonicalize().unwrap()
    );
    let variant_dir = Path::new("pi\u{a0}logs");
    let written = variant_dir.join(published.file_name().unwrap());

    let denied_read =
        create_read_tool_with_shell_outputs(&root, Arc::new(DenyRead), store.clone()).unwrap();
    let page = denied_read
        .invoke(json!({"path":published, "offset":2, "limit":1}), context())
        .await;
    assert!(
        matches!(&page, Outcome::Succeeded(text) if text.starts_with("hello\n")),
        "{page:?}"
    );
    let denied = denied_read
        .invoke(json!({"path":root.join(&written)}), context())
        .await;
    assert!(
        matches!(&denied, Outcome::Failed(text) if text.contains("remote access denied")),
        "{denied:?}"
    );

    let missing = Arc::new(TranscriptReadBackend {
        access_error: Some(NotFound),
        ..Default::default()
    });
    let read = create_read_tool_with_shell_outputs(&root, missing.clone(), store.clone()).unwrap();
    let page = read
        .invoke(json!({"path":written, "offset":2, "limit":1}), context())
        .await;
    assert!(
        matches!(&page, Outcome::Succeeded(text) if text.starts_with("hello\n")),
        "{page:?}"
    );
    assert_eq!(
        std::mem::take(&mut *missing.calls.lock().unwrap()),
        vec![root.join(&written)]
    );

    for access_error in [None, Some(PermissionDenied)] {
        let backend = Arc::new(TranscriptReadBackend {
            access_error,
            ..Default::default()
        });
        let read =
            create_read_tool_with_shell_outputs(&root, backend.clone(), store.clone()).unwrap();
        let outcome = read.invoke(json!({"path":written}), context()).await;
        match access_error {
            None => {
                assert!(matches!(&outcome, Outcome::Succeeded(text) if text == "backend content"));
            }
            Some(kind) => {
                let error = std::io::Error::from(kind).to_string();
                assert!(matches!(&outcome, Outcome::Failed(text) if text == &error));
            }
        }
        assert_eq!(*backend.calls.lock().unwrap(), vec![root.join(&written)]);
    }

    let unpublished = logs.join("unpublished.log");
    std::fs::write(&unpublished, "host-only content").unwrap();
    let written = variant_dir.join("unpublished.log");
    let outcome = read.invoke(json!({"path":written}), context()).await;
    let error = std::io::Error::from(NotFound).to_string();
    assert!(matches!(&outcome, Outcome::Failed(text) if text == &error));
    assert_eq!(
        *missing.calls.lock().unwrap(),
        vec![root.join(written), unpublished]
    );
}

#[cfg(unix)]
#[tokio::test]
async fn remote_read_keeps_symlinked_spill_separate_from_backend_paths() {
    use std::io::ErrorKind::PermissionDenied;

    const CHILD_ROOT: &str = "PI_RS_TEST_REMOTE_SHELL_SYMLINK_ROOT";
    let Some(root) = std::env::var_os(CHILD_ROOT) else {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("work/logs")).unwrap();
        std::fs::create_dir_all(root.join("other/logs")).unwrap();
        std::fs::create_dir(root.join("other/sub")).unwrap();
        std::os::unix::fs::symlink(root.join("other/sub"), root.join("work/link")).unwrap();
        run_with_shell_temp_dir(
            "remote_read_keeps_symlinked_spill_separate_from_backend_paths",
            CHILD_ROOT,
            &root,
            &root.join("work/link/../logs"),
        );
        return;
    };
    let root = PathBuf::from(root);
    let work = root.join("work");
    let store = ShellOutputStore::default();
    let bash = create_bash_tool_with_shell_outputs(
        &work,
        ShellConfig::default(),
        Arc::new(Lines),
        store.clone(),
    )
    .unwrap();
    let context = || ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: CancellationToken::new(),
    };
    let result = bash.invoke(json!({"command":"large"}), context()).await;
    let Outcome::TextResultWithStructuredContent {
        details: Some(details),
        ..
    } = result
    else {
        panic!("unexpected result: {result:?}");
    };
    let published = Path::new(details["fullOutputPath"].as_str().unwrap());
    let filename = published.file_name().unwrap();
    assert_eq!(published, root.join("other/logs").join(filename));

    let collision = work.join("logs").join(filename);
    let alias = root.join("other/sub/../logs").join(filename);
    for access_error in [None, Some(PermissionDenied)] {
        let backend = Arc::new(TranscriptReadBackend {
            access_error,
            ..Default::default()
        });
        let read =
            create_read_tool_with_shell_outputs(&work, backend.clone(), store.clone()).unwrap();
        let page = read
            .invoke(json!({"path":published, "offset":2, "limit":1}), context())
            .await;
        assert!(matches!(&page, Outcome::Succeeded(text) if text.starts_with("hello\n")));
        assert!(backend.calls.lock().unwrap().is_empty());

        for path in [&collision, &alias] {
            let outcome = read.invoke(json!({"path":path}), context()).await;
            match access_error {
                None => {
                    assert!(
                        matches!(&outcome, Outcome::Succeeded(text) if text == "backend content")
                    );
                }
                Some(kind) => {
                    let error = std::io::Error::from(kind).to_string();
                    assert!(matches!(&outcome, Outcome::Failed(text) if text == &error));
                }
            }
        }
        assert_eq!(
            *backend.calls.lock().unwrap(),
            vec![collision.clone(), published.to_owned()]
        );
    }
}

#[tokio::test]
async fn coding_tools_share_transcripts_between_injected_backends() {
    let root = tempfile::tempdir().unwrap();
    let tools = CodingTools::local(root.path())
        .unwrap()
        .with_bash_operations(Arc::new(Lines))
        .unwrap()
        .with_read_operations(Arc::new(DenyRead))
        .unwrap()
        .tools();
    let bash = tools
        .iter()
        .find(|tool| tool.spec().name == "bash")
        .unwrap();
    let read = tools
        .iter()
        .find(|tool| tool.spec().name == "read")
        .unwrap();
    let context = || ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: CancellationToken::new(),
    };
    let result = bash.invoke(json!({"command":"large"}), context()).await;
    let path = match result {
        Outcome::TextResultWithStructuredContent {
            details: Some(details),
            ..
        } => details["fullOutputPath"].as_str().unwrap().to_owned(),
        other => panic!("unexpected result: {other:?}"),
    };
    let page = read
        .invoke(json!({"path":path, "offset":2, "limit":1}), context())
        .await;
    assert!(matches!(page, Outcome::Succeeded(text) if text.starts_with("hello\n")));
    std::fs::remove_file(path).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn post_exit_drain_is_bounded_when_output_receiver_stalls() {
    let root = tempfile::tempdir().unwrap();
    let operations = pi_rs_coding_agent::coding::create_local_bash_operations(None);
    let (output, receiver) = tokio::sync::mpsc::channel::<Vec<u8>>(1);
    let context = ShellSpawnContext {
        command: "printf '%*s' 12000 ''; while [ ! -f release ]; do sleep .01; done".into(),
        cwd: root.path().to_owned(),
        env: std::env::vars_os().collect(),
    };
    let task = tokio::spawn(async move {
        operations
            .exec(context, None, CancellationToken::new(), output)
            .await
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while receiver.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Leave the receiver full long enough for the next send to block.
        tokio::time::sleep(Duration::from_millis(100)).await;
    })
    .await
    .unwrap();
    std::fs::write(root.path().join("release"), "").unwrap();
    let result = tokio::time::timeout(Duration::from_secs(4), task)
        .await
        .expect("stalled receiver prevented observing shell exit")
        .unwrap()
        .unwrap();
    assert_eq!(result, Some(0));
}

#[cfg(unix)]
#[tokio::test]
async fn cancellation_after_shell_exit_kills_descendant_during_pipe_drain() {
    let root = tempfile::tempdir().unwrap();
    let marker = root.path().join("must-not-exist");
    let ready = root.path().join("ready");
    let bash = create_bash_tool(
        root.path(),
        ShellConfig::default(),
        pi_rs_coding_agent::coding::create_local_bash_operations(None),
    )
    .unwrap();
    let token = CancellationToken::new();
    let task_token = token.clone();
    let task = tokio::spawn(async move {
        bash.invoke(
            json!({"command":"echo ready > ready; (sleep 0.8; touch must-not-exist) &"}),
            ToolContext {
                operation_id: uuid::Uuid::new_v4(),
                cancellation: task_token,
            },
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while !ready.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    token.cancel();
    task.await.unwrap();
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert!(!marker.exists(), "cancelled descendant continued running");
}
#[async_trait::async_trait]
impl BashOperations for Remote {
    async fn exec(
        &self,
        context: ShellSpawnContext,
        _: Option<Duration>,
        cancel: CancellationToken,
        output: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) -> Result<Option<i32>> {
        self.calls
            .lock()
            .unwrap()
            .push((context.command.clone(), context.cwd));
        output.send(b"first".to_vec()).await.unwrap();
        if context.command.contains("wait") {
            cancel.cancelled().await;
            return Ok(None);
        }
        if context.command.contains("error") {
            return Err(Error::Config("remote failure".into()));
        }
        if context.command.contains("large") {
            output.send(vec![b'x'; 60_000]).await.unwrap();
        }
        output.send(b"second".to_vec()).await.unwrap();
        Ok(Some(if context.command.contains("fail") {
            7
        } else {
            0
        }))
    }
}
struct Script(Mutex<Vec<ModelRequest>>);
#[async_trait::async_trait]
impl Model for Script {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
        let mut requests = self.0.lock().unwrap();
        requests.push(request);
        let events = if requests.len() == 1 {
            vec![ModelEvent::Complete {
                calls: vec![
                    ToolCall {
                        id: "one".into(),
                        name: "bash".into(),
                        arguments: json!({"command":"run"}).to_string(),
                    },
                    ToolCall {
                        id: "invalid".into(),
                        name: "bash".into(),
                        arguments: json!({"command":"bad", "timeout":0}).to_string(),
                    },
                ],
                usage: None,
            }]
        } else {
            vec![
                ModelEvent::Text("done".into()),
                ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                },
            ]
        };
        Ok(Box::pin(stream::iter(events.into_iter().map(Ok))))
    }
}
#[tokio::test]
async fn model_calls_remote_shell_with_validation_and_prefix() {
    let root = tempfile::tempdir().unwrap();
    let remote = Arc::new(Remote::default());
    let config = ShellConfig::new(None, Some("setup"));
    let extension = CodingTools::local(root.path())
        .unwrap()
        .with_shell_config(config)
        .with_bash_operations(remote.clone())
        .unwrap();
    let mut registry = Registry::default();
    registry.register(Arc::new(extension)).unwrap();
    let model = Script(Mutex::new(Vec::new()));
    let agent = Agent {
        model: &model,
        model_name: "fixture",
        registry: &registry,
        system_prompt: "fixture",
        limits: Limits::default(),
    };
    let mut session = Session::with_store(MemoryStore::default()).unwrap();
    let (_, mut inputs) = tokio::sync::mpsc::channel(1);
    agent
        .run(
            &mut session,
            Some("run".into()),
            &mut inputs,
            &CancellationToken::new(),
            &mut |_: Notification<'_>| {},
        )
        .await
        .unwrap();
    let requests = model.0.lock().unwrap();
    let results: Vec<_> = requests[1]
        .messages
        .iter()
        .filter_map(|m| match m {
            Message::Tool {
                call_id,
                content,
                is_error,
                ..
            } => Some((call_id.as_str(), content.as_str(), *is_error)),
            _ => None,
        })
        .collect();
    assert!(
        results
            .iter()
            .any(|(id, text, error)| *id == "one" && *text == "firstsecond" && !error)
    );
    assert!(
        results
            .iter()
            .any(|(id, _, error)| *id == "invalid" && *error)
    );
    assert_eq!(
        remote.calls.lock().unwrap().as_slice(),
        &[("setup\nrun".into(), root.path().canonicalize().unwrap())]
    );
}
#[tokio::test]
async fn remote_shell_cancellation_timeout_exit_and_truncation() {
    let root = tempfile::tempdir().unwrap();
    let remote = Arc::new(Remote::default());
    assert!(
        CodingTools::new(root.path())
            .unwrap()
            .with_bash_operations(remote.clone())
            .is_err()
    );
    let tool = create_bash_tool(
        std::env::temp_dir().as_path(),
        ShellConfig::default(),
        remote,
    )
    .unwrap();
    let context = || ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: CancellationToken::new(),
    };
    assert!(
        matches!(tool.invoke(json!({"command":"fail"}), context()).await, Outcome::TextResultWithStructuredContent { output, is_error: true, structured_content, .. } if output.contains("firstsecond") && output.contains("code 7") && structured_content["exit_code"] == 7 && structured_content["output"] == "firstsecond")
    );
    assert!(
        matches!(tool.invoke(json!({"command":"large"}), context()).await, Outcome::TextResultWithStructuredContent { details: Some(details), is_error: false, .. } if details["truncation"]["truncated"] == true)
    );
    assert!(
        matches!(tool.invoke(json!({"command":"wait", "timeout":0.01}), context()).await, Outcome::Failed(text) if text.contains("first") && text.contains("timed out"))
    );
    let token = CancellationToken::new();
    let t = token.clone();
    let task = tokio::spawn(async move {
        tool.invoke(
            json!({"command":"wait"}),
            ToolContext {
                operation_id: uuid::Uuid::new_v4(),
                cancellation: t,
            },
        )
        .await
    });
    tokio::task::yield_now().await;
    token.cancel();
    assert!(
        matches!(task.await.unwrap(), Outcome::Failed(text) if text.contains("aborted") || text.contains("cancelled"))
    );
}

#[cfg(unix)]
#[tokio::test]
async fn local_shell_operations_factory_streams_and_applies_exit_status() {
    let root = tempfile::tempdir().unwrap();
    let tool = create_bash_tool(
        root.path(),
        ShellConfig::new(None, Some("export REMOTE_TEST=ok")),
        pi_rs_coding_agent::coding::create_local_bash_operations(None),
    )
    .unwrap();
    let context = ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: CancellationToken::new(),
    };
    let result = tool
        .invoke(
            json!({"command":"printf %s \\\"$REMOTE_TEST\\\"; printf err >&2; exit 4"}),
            context,
        )
        .await;
    assert!(
        matches!(result, Outcome::TextResultWithStructuredContent { output, is_error: true, .. } if output.contains("ok") && output.contains("err") && output.contains("code 4"))
    );
}

#[cfg(unix)]
#[tokio::test]
async fn local_shell_operations_project_signal_as_exit_code() {
    let root = tempfile::tempdir().unwrap();
    let tool = create_bash_tool(
        root.path(),
        ShellConfig::default(),
        pi_rs_coding_agent::coding::create_local_bash_operations(None),
    )
    .unwrap();
    for (signal, code) in [("TERM", 143), ("KILL", 137)] {
        let outcome = tool
            .invoke(
                json!({"command": format!("printf before; kill -{signal} $$")}),
                ToolContext {
                    operation_id: uuid::Uuid::new_v4(),
                    cancellation: CancellationToken::new(),
                },
            )
            .await;
        let Outcome::TextResultWithStructuredContent {
            output,
            structured_content,
            is_error,
            ..
        } = outcome
        else {
            panic!("expected a structured shell result")
        };
        assert_eq!(output, format!("before\n\nCommand exited with code {code}"));
        assert!(is_error);
        assert_eq!(structured_content["output"], "before");
        assert_eq!(structured_content["exit_code"], code);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn local_operations_stop_when_output_channel_is_full() {
    use std::collections::BTreeMap;
    for timed in [false, true] {
        let ops = pi_rs_coding_agent::coding::create_local_bash_operations(None);
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let token = CancellationToken::new();
        let child_token = token.clone();
        let task = tokio::spawn(async move {
            ops.exec(
                ShellSpawnContext {
                    command: "while :; do printf 1234567890; done".into(),
                    cwd: std::env::current_dir().unwrap(),
                    env: std::env::vars_os().collect::<BTreeMap<_, _>>(),
                },
                timed.then_some(Duration::from_millis(200)),
                child_token,
                sender,
            )
            .await
        });
        receiver.recv().await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        if !timed {
            token.cancel();
        }
        let result = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("blocked output must not prevent termination")
            .unwrap();
        assert!(result.is_err());
    }
}

#[cfg(windows)]
#[tokio::test]
async fn bash_injection_does_not_replace_powershell() {
    let root = tempfile::tempdir().unwrap();
    let remote = Arc::new(Remote::default());
    let extension = CodingTools::local(root.path())
        .unwrap()
        .with_bash_operations(remote.clone())
        .unwrap();
    let powershell = extension
        .tools()
        .into_iter()
        .find(|tool| tool.spec().name == "powershell")
        .unwrap();
    let result = powershell
        .invoke(
            json!({"command":"Write-Output 'powershell-only'"}),
            ToolContext {
                operation_id: uuid::Uuid::new_v4(),
                cancellation: CancellationToken::new(),
            },
        )
        .await;
    assert!(
        matches!(result, Outcome::TextResultWithStructuredContent { output, is_error: false, .. } if output.contains("powershell-only"))
    );
    assert!(remote.calls.lock().unwrap().is_empty());
}

struct HugeChunk;

struct NoExitCode;
#[async_trait::async_trait]
impl BashOperations for NoExitCode {
    async fn exec(
        &self,
        _: ShellSpawnContext,
        _: Option<Duration>,
        _: CancellationToken,
        output: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) -> Result<Option<i32>> {
        output
            .send(b"partial".to_vec())
            .await
            .map_err(|_| Error::Cancelled)?;
        Ok(None)
    }
}

#[tokio::test]
async fn injected_shell_missing_exit_code_is_an_error() {
    let tool = create_bash_tool(
        std::env::temp_dir().as_path(),
        ShellConfig::default(),
        Arc::new(NoExitCode),
    )
    .unwrap();
    let outcome = tool
        .invoke(
            json!({"command":"fixture"}),
            ToolContext {
                operation_id: uuid::Uuid::new_v4(),
                cancellation: CancellationToken::new(),
            },
        )
        .await;
    assert!(
        matches!(outcome, Outcome::Failed(text) if text.contains("partial") && text.contains("Command terminated without an exit code"))
    );
}

#[async_trait::async_trait]
impl BashOperations for HugeChunk {
    async fn exec(
        &self,
        _: ShellSpawnContext,
        _: Option<Duration>,
        _: CancellationToken,
        output: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) -> Result<Option<i32>> {
        let mut chunk = vec![b'x'; 8 * 1024 * 1024];
        chunk.extend_from_slice(b"\nremote tail\n");
        output.send(chunk).await.map_err(|_| Error::Cancelled)?;
        Ok(Some(0))
    }
}

#[tokio::test]
async fn injected_shell_large_single_chunk_keeps_display_and_full_transcript() {
    let tool = create_bash_tool(
        std::env::temp_dir().as_path(),
        ShellConfig::default(),
        Arc::new(HugeChunk),
    )
    .unwrap();
    let context = ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: CancellationToken::new(),
    };
    let result = tool.invoke(json!({"command":"fixture"}), context).await;
    let (text, details) = match result {
        Outcome::TextResultWithStructuredContent {
            output,
            details: Some(details),
            ..
        } => (output, details),
        other => panic!("unexpected shell result: {other:?}"),
    };
    assert!(text.starts_with("remote tail\n"));
    assert_eq!(details["truncation"]["truncatedBy"], "bytes");
    let path = PathBuf::from(details["fullOutputPath"].as_str().unwrap());
    let transcript = std::fs::read(&path).unwrap();
    assert_eq!(transcript.len(), 8 * 1024 * 1024 + b"\nremote tail\n".len());
    assert!(
        transcript[..8 * 1024 * 1024]
            .iter()
            .all(|&byte| byte == b'x')
    );
    assert!(transcript.ends_with(b"\nremote tail\n"));
    std::fs::remove_file(path).unwrap();
}
