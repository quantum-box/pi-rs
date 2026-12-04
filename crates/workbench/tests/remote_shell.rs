use futures_util::stream;
use pi_rs::*;
use pi_rs_workbench::coding::{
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
    let operations = pi_rs_workbench::coding::create_local_bash_operations(None);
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
async fn continuous_descendant_output_cannot_starve_post_exit_drain_deadline() {
    use std::time::Instant;

    // Kill the fixture's process group even if a timeout or assertion fails.
    struct FixtureCleanup(PathBuf);
    impl Drop for FixtureCleanup {
        fn drop(&mut self) {
            if let Ok(pid) = std::fs::read_to_string(&self.0)
                && let Ok(pid) = pid.trim().parse::<i32>()
                && pid > 0
            {
                unsafe { libc::kill(-pid, libc::SIGKILL) };
            }
        }
    }

    let root = tempfile::tempdir().unwrap();
    let shell_pid_path = root.path().join("shell-pid");
    let cleanup = FixtureCleanup(shell_pid_path.clone());
    let operations = pi_rs_workbench::coding::create_local_bash_operations(None);
    let (output, mut receiver) = tokio::sync::mpsc::channel::<Vec<u8>>(64);
    let (ready_sender, ready_receiver) = tokio::sync::oneshot::channel();
    let reader = tokio::spawn(async move {
        let mut ready_sender = Some(ready_sender);
        let mut seen = [false; 3];
        let mut unexpected = false;
        let mut last_output = None;
        while let Some(chunk) = receiver.recv().await {
            for byte in chunk {
                match byte {
                    b'x' => seen[0] = true,
                    b'y' => seen[1] = true,
                    b'z' => seen[2] = true,
                    b'\n' => {}
                    _ => unexpected = true,
                }
            }
            last_output = Some(Instant::now());
            if seen.iter().all(|seen| *seen)
                && let Some(sender) = ready_sender.take()
            {
                let _ = sender.send(());
            }
            // Keep the channel bounded while letting deadline checks run.
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        (last_output, unexpected)
    });
    let cancellation = CancellationToken::new();
    let context = ShellSpawnContext {
        // Start the writers before the shell exits, and keep the shell alive
        // until the reader has observed actual output from every writer.
        command: r#"
            echo "$$" > shell-pid
            yes x & echo "$!" > writer-x
            yes y & echo "$!" > writer-y
            yes z & echo "$!" > writer-z
            while [ ! -f release ]; do sleep .01; done
        "#
        .into(),
        cwd: root.path().to_owned(),
        env: std::env::vars_os().collect(),
    };
    let task_cancellation = cancellation.clone();
    let task = tokio::spawn(async move {
        operations
            .exec(context, None, task_cancellation, output)
            .await
    });

    tokio::time::timeout(Duration::from_secs(5), ready_receiver)
        .await
        .expect("writers did not produce initial output")
        .expect("output closed before all writers started");
    let shell_pid: i32 = std::fs::read_to_string(&shell_pid_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    std::fs::write(root.path().join("release"), "").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while unsafe { libc::kill(shell_pid, 0) } == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("fixture shell did not exit");
    let shell_exited = Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(3), task).await;
    if result.is_err() {
        cancellation.cancel();
    }
    let (last_output, unexpected) = tokio::time::timeout(Duration::from_secs(3), reader)
        .await
        .expect("output reader did not finish")
        .unwrap();
    // The writers must still have been active well beyond the idle timeout.
    // The outer timeout distinguishes the two-second maximum from no maximum.
    drop(cleanup);
    assert_eq!(
        result
            .expect("continuous output starved the drain deadline")
            .unwrap()
            .unwrap(),
        Some(0)
    );
    assert!(!unexpected, "writer emitted unexpected output");
    assert!(
        last_output
            .is_some_and(|last| last.duration_since(shell_exited) >= Duration::from_millis(1500)),
        "writer output did not continue after shell exit"
    );

    for name in ["x", "y", "z"] {
        let pid: i32 = std::fs::read_to_string(root.path().join(format!("writer-{name}")))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while unsafe { libc::kill(pid, 0) } == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("writer {name} ({pid}) was not cleaned up"));
    }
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
        pi_rs_workbench::coding::create_local_bash_operations(None),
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
        pi_rs_workbench::coding::create_local_bash_operations(None),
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
        pi_rs_workbench::coding::create_local_bash_operations(None),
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
        let ops = pi_rs_workbench::coding::create_local_bash_operations(None);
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
