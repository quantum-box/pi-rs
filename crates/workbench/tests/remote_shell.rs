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

// The helper generates timestamped frames and writes them to fd 3 so
// libtest's own output cannot enter the fixture protocol.
#[cfg(unix)]
#[test]
fn continuous_drain_writer_fixture() {
    use std::io::Write;
    use std::os::fd::FromRawFd;

    let Ok(name) = std::env::var("PI_RS_DRAIN_WRITER") else {
        return;
    };
    // SAFETY: the fixture shell duplicates its output pipe to fd 3.
    let mut output = unsafe { std::fs::File::from_raw_fd(3) };
    let (sender, receiver) = std::sync::mpsc::sync_channel::<String>(1);
    std::thread::spawn(move || {
        while let Ok(frame) = receiver.recv() {
            if output.write_all(frame.as_bytes()).is_err() {
                break;
            }
        }
    });
    let mut source = std::fs::File::create(format!("source-{name}")).unwrap();
    loop {
        let mut time = std::mem::MaybeUninit::<libc::timespec>::uninit();
        assert_eq!(
            unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, time.as_mut_ptr()) },
            0
        );
        let time = unsafe { time.assume_init() };
        let frame = format!("{name} {} {} {}\n", time.tv_sec, time.tv_nsec, unsafe {
            libc::getppid()
        });
        source.write_all(frame.as_bytes()).unwrap();
        match sender.try_send(frame) {
            Ok(()) | Err(std::sync::mpsc::TrySendError::Full(_)) => {}
            // Continue recording briefly after the backend closes its pipe.
            // This reveals a real scheduling gap that crossed completion.
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {}
        }
        // Keep delayed receiver checks within the pipe's capacity while
        // still writing frequently enough to keep the idle timer alive.
        std::thread::sleep(Duration::from_millis(15));
    }
}

#[cfg(unix)]
fn writer_output_interrupted(times: &[u64], release: u64, finished: u64) -> bool {
    const IDLE_PERIOD_NS: u64 = 100_000_000;
    times.windows(2).any(|pair| {
        let gap_start = pair[0].max(release);
        let gap_end = pair[1].min(finished);
        gap_end.saturating_sub(gap_start) >= IDLE_PERIOD_NS
    })
}

#[cfg(unix)]
#[test]
fn writer_gap_counts_only_time_between_release_and_completion() {
    let ms = 1_000_000;
    assert!(!writer_output_interrupted(&[0, 101 * ms], 0, 3 * ms));
    assert!(!writer_output_interrupted(
        &[0, 200 * ms],
        150 * ms,
        200 * ms
    ));
    assert!(!writer_output_interrupted(&[0, 99 * ms], 0, 200 * ms));
    assert!(writer_output_interrupted(&[0, 100 * ms], 0, 100 * ms));
    assert!(writer_output_interrupted(
        &[0, 250 * ms],
        100 * ms,
        200 * ms
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn continuous_descendant_output_cannot_starve_post_exit_drain_deadline() {
    use std::time::{Duration, Instant};

    // Run each attempt in its own process. On Linux this also isolates the
    // subreaper from other tests in the same binary.
    if std::env::var_os("PI_RS_DRAIN_SUBREAPER").is_none() {
        for attempt in 1..=3 {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "continuous_descendant_output_cannot_starve_post_exit_drain_deadline",
                    "--nocapture",
                ])
                .env("PI_RS_DRAIN_SUBREAPER", "1")
                .output()
                .unwrap();
            if output.status.success() {
                return;
            }
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            if attempt == 3 || !stderr.contains("fixture writers had an output gap") {
                panic!("{stdout}\n{stderr}");
            }
            eprintln!("retrying after observed writer output gap (attempt {attempt})");
        }
        unreachable!();
    }
    #[cfg(target_os = "linux")]
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0,
        "failed to enable the fixture subreaper"
    );

    struct FixtureCleanup(PathBuf);
    impl FixtureCleanup {
        fn clean(&self) -> std::io::Result<()> {
            let group = std::fs::read_to_string(self.0.join("shell-pid"))
                .ok()
                .and_then(|pid| pid.trim().parse::<i32>().ok())
                .filter(|pid| *pid > 0);
            if let Some(group) = group {
                unsafe { libc::kill(-group, libc::SIGKILL) };
            }
            #[cfg(target_os = "linux")]
            for name in ["x", "y", "z"] {
                let Ok(pid) = std::fs::read_to_string(self.0.join(format!("writer-{name}"))) else {
                    continue;
                };
                let pid: i32 = pid.trim().parse().map_err(std::io::Error::other)?;
                let deadline = Instant::now() + Duration::from_secs(3);
                loop {
                    let mut status = 0;
                    let waited = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
                    if waited == pid {
                        break;
                    }
                    if waited < 0 {
                        let error = std::io::Error::last_os_error();
                        if error.raw_os_error() != Some(libc::ECHILD) {
                            return Err(error);
                        }
                        if unsafe { libc::kill(pid, 0) } != 0 {
                            break;
                        }
                    }
                    if Instant::now() >= deadline {
                        return Err(std::io::Error::other(format!(
                            "writer {name} ({pid}) was not reaped"
                        )));
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            // The shell may have a short-lived sleep child when it is killed.
            // Reap any such descendants adopted by the Linux subreaper too.
            #[cfg(target_os = "linux")]
            if let Some(group) = group {
                let deadline = Instant::now() + Duration::from_secs(3);
                loop {
                    let mut status = 0;
                    let waited = unsafe { libc::waitpid(-group, &mut status, libc::WNOHANG) };
                    if waited < 0 {
                        let error = std::io::Error::last_os_error();
                        if error.raw_os_error() == Some(libc::ECHILD) {
                            break;
                        }
                        return Err(error);
                    }
                    if waited == 0 {
                        if Instant::now() >= deadline {
                            return Err(std::io::Error::other("fixture children were not reaped"));
                        }
                        std::thread::sleep(Duration::from_millis(10));
                    }
                }
            }
            Ok(())
        }
    }
    impl Drop for FixtureCleanup {
        fn drop(&mut self) {
            let _ = self.clean();
        }
    }

    let root = tempfile::tempdir().unwrap();
    let cleanup = FixtureCleanup(root.path().to_owned());
    let operations = pi_rs_workbench::coding::create_local_bash_operations(None);
    let (output, mut receiver) = tokio::sync::mpsc::channel::<Vec<u8>>(64);
    let (ready_sender, ready_receiver) = tokio::sync::oneshot::channel();
    let reader_delay = std::env::var("PI_RS_DRAIN_READER_DELAY_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    let reader = tokio::spawn(async move {
        let mut ready_sender = Some(ready_sender);
        let mut seen = [false; 3];
        let mut unexpected = false;
        let mut pending = Vec::new();
        let mut received = Vec::new();
        while let Some(chunk) = receiver.recv().await {
            pending.extend_from_slice(&chunk);
            while let Some(end) = pending.iter().position(|byte| *byte == b'\n') {
                let line: Vec<_> = pending.drain(..=end).collect();
                let Ok(line) = std::str::from_utf8(&line) else {
                    unexpected = true;
                    continue;
                };
                let mut fields = line.split_whitespace();
                let name = fields.next();
                let seconds = fields.next().and_then(|value| value.parse::<u64>().ok());
                let nanos = fields.next().and_then(|value| value.parse::<u64>().ok());
                let parent = fields.next().and_then(|value| value.parse::<i32>().ok());
                let index = match name {
                    Some("x") => Some(0),
                    Some("y") => Some(1),
                    Some("z") => Some(2),
                    _ => None,
                };
                match (index, seconds, nanos, parent, fields.next()) {
                    (Some(index), Some(seconds), Some(nanos), Some(parent), None)
                        if nanos < 1_000_000_000 =>
                    {
                        seen[index] = true;
                        received.push((seconds * 1_000_000_000 + nanos, parent));
                    }
                    _ => unexpected = true,
                }
            }
            if seen.iter().all(|seen| *seen)
                && let Some(sender) = ready_sender.take()
            {
                let _ = sender.send(());
                tokio::time::sleep(Duration::from_millis(reader_delay)).await;
            }
        }
        (received, unexpected || !pending.is_empty())
    });
    let cancellation = CancellationToken::new();
    let context = ShellSpawnContext {
        // The helper records source time and its parent PID for every chunk.
        // Start all helpers before allowing this shell to exit.
        command: format!(
            r#"
            echo "$$" > shell-pid
            writer={}
            for name in x y z; do
                PI_RS_DRAIN_WRITER="$name" "$writer" --exact continuous_drain_writer_fixture --nocapture 3>&1 1>/dev/null &
                echo "$!" > "writer-$name"
            done
            while [ ! -f release ]; do sleep .01; done
        "#,
            shell_words::quote(std::env::current_exe().unwrap().to_str().unwrap())
        ),
        cwd: root.path().to_owned(),
        env: std::env::vars_os().collect(),
    };
    let task_cancellation = cancellation.clone();
    let task = tokio::spawn(async move {
        let result = operations
            .exec(context, None, task_cancellation, output)
            .await;
        let mut time = std::mem::MaybeUninit::<libc::timespec>::uninit();
        assert_eq!(
            unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, time.as_mut_ptr()) },
            0
        );
        let time = unsafe { time.assume_init() };
        (
            Instant::now(),
            time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64,
            result,
        )
    });

    tokio::time::timeout(Duration::from_secs(5), ready_receiver)
        .await
        .expect("writers did not produce initial output")
        .expect("output closed before all writers started");
    let shell_pid: i32 = std::fs::read_to_string(root.path().join("shell-pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    // This causal boundary precedes shell exit, so it provides a strict upper
    // bound without estimating exit time from a later poll or buffered output.
    let mut release_time = std::mem::MaybeUninit::<libc::timespec>::uninit();
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, release_time.as_mut_ptr()) },
        0
    );
    let release_time = unsafe { release_time.assume_init() };
    let release_source_time =
        release_time.tv_sec as u64 * 1_000_000_000 + release_time.tv_nsec as u64;
    let released = Instant::now();
    std::fs::write(root.path().join("release"), "").unwrap();
    let observer_delay = std::env::var("PI_RS_DRAIN_OBSERVER_DELAY_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    tokio::time::sleep(Duration::from_millis(observer_delay)).await;
    let result = tokio::time::timeout(Duration::from_secs(4), task).await;
    if result.is_err() {
        cancellation.cancel();
    }
    let (received, unexpected) = tokio::time::timeout(Duration::from_secs(4), reader)
        .await
        .expect("output reader did not finish")
        .unwrap();
    let (finished, finished_source_time, status) = result
        .expect("continuous output starved the drain deadline")
        .unwrap();
    // Allow descheduled writers to resume and record the end of a gap that
    // straddled backend completion. These later records are never counted as
    // output drained by the backend.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let cleanup_result = cleanup.clean();
    drop(cleanup);

    cleanup_result.expect("fixture writers were not reaped");
    assert_eq!(status.unwrap(), Some(0));
    assert!(!unexpected, "writer emitted unexpected output");
    let duration = finished.duration_since(released);
    assert!(
        duration < Duration::from_millis(2600),
        "drain exceeded its two-second maximum: {duration:?}"
    );
    // The source-side records remain valid even if the receiver was stalled
    // and subsequently delivered old, buffered output.
    let mut after_exit = Vec::new();
    let mut all_source_times = Vec::new();
    for name in ["x", "y", "z"] {
        let source = std::fs::read_to_string(root.path().join(format!("source-{name}"))).unwrap();
        for line in source.lines() {
            let mut fields = line.split_whitespace();
            assert_eq!(fields.next(), Some(name));
            let seconds: u64 = fields.next().unwrap().parse().unwrap();
            let nanos: u64 = fields.next().unwrap().parse().unwrap();
            let parent: i32 = fields.next().unwrap().parse().unwrap();
            assert!(fields.next().is_none() && nanos < 1_000_000_000);
            let timestamp = seconds * 1_000_000_000 + nanos;
            all_source_times.push(timestamp);
            if parent != shell_pid && timestamp <= finished_source_time {
                after_exit.push(timestamp);
            }
        }
    }
    fn sustained(times: &mut [u64]) -> bool {
        times.sort_unstable();
        times
            .first()
            .zip(times.last())
            .is_some_and(|(&first, &last)| {
                last - first >= 1_500_000_000
                    && times.len() >= 30
                    && times
                        .windows(2)
                        .all(|pair| pair[1] - pair[0] <= 250_000_000)
            })
    }

    if !sustained(&mut after_exit) {
        all_source_times.sort_unstable();
        // Only the portion before backend completion can explain an idle drain.
        let interrupted =
            writer_output_interrupted(&all_source_times, release_source_time, finished_source_time);
        if interrupted {
            panic!("fixture writers had an output gap while output was draining");
        }
        let span_ms = after_exit
            .first()
            .zip(after_exit.last())
            .map_or(0, |(first, last)| (last - first) / 1_000_000);
        let max_gap_ms = after_exit
            .windows(2)
            .map(|pair| (pair[1] - pair[0]) / 1_000_000)
            .max()
            .unwrap_or(0);
        panic!(
            "writer source: output did not continue after shell exit (samples: {}, span: {span_ms}ms, largest gap: {max_gap_ms}ms)",
            after_exit.len()
        );
    }
    // A deliberately stalled receiver exercises the short-deadline control.
    // With the normal active receiver, require sustained frames delivered by
    // the backend, using their source timestamps rather than receive times.
    if reader_delay == 0 {
        let mut received_after_exit: Vec<_> = received
            .into_iter()
            .filter_map(|(time, parent)| (parent != shell_pid).then_some(time))
            .collect();
        assert!(
            sustained(&mut received_after_exit),
            "backend output: output did not continue after shell exit"
        );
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
