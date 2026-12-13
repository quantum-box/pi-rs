use super::*;
use pi_rs::CancellationToken;
use std::os::unix::process::ExitStatusExt;
use std::process::ExitStatus;

struct ExitedShell;

impl DrainProcess for ExitedShell {
    async fn wait(&mut self) -> std::io::Result<ExitStatus> {
        Ok(ExitStatus::from_raw(7 << 8))
    }

    fn terminate(&mut self) {
        panic!("the drain cap should return the recorded exit status");
    }
}

#[tokio::test(start_paused = true)]
async fn continuous_descendant_output_cannot_starve_post_exit_drain_deadline() {
    assert_eq!(SHELL_POST_EXIT_MAX, Duration::from_secs(2));
    assert_maximum_drain((tokio::io::repeat(b'o'), tokio::io::empty()), b'o').await;
    assert_maximum_drain((tokio::io::empty(), tokio::io::repeat(b'e')), b'e').await;
}

async fn assert_maximum_drain(
    readers: (
        impl tokio::io::AsyncRead + Unpin,
        impl tokio::io::AsyncRead + Unpin,
    ),
    byte: u8,
) {
    let mut process = ExitedShell;
    let observation = DrainObserver::default();
    let operations = LocalBashOperations {
        shell: ShellConfig::default(),
        drain_observation: Some(observation.clone()),
    };
    let (output, mut receiver) = tokio::sync::mpsc::channel(1);
    let started = tokio::time::Instant::now();
    let cancellation = CancellationToken::new();
    let mut drain = std::pin::pin!(operations.drain_output(
        readers,
        &mut process,
        std::future::pending(),
        started,
        &cancellation,
        &output,
    ));

    // A bounded channel makes each manual poll return after accepting a frame.
    // Consume that frame every 50 ms, well within the idle period. The reader
    // supplies more data on every poll and never closes the pipe.
    for _ in 0..40 {
        assert!(
            futures_util::poll!(&mut drain).is_pending(),
            "drain ended before two seconds"
        );
        let chunk = receiver.try_recv().expect("ready output was not forwarded");
        assert_eq!(chunk, vec![byte; 8192]);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Give the timer driver a tick at the cap before polling again. Both the
    // reader and channel can make progress, but the deadline must take priority.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let status = tokio::time::timeout(Duration::from_millis(10), drain)
        .await
        .expect("continuous output starved the drain deadline")
        .unwrap();
    assert_eq!(exit_code(status), 7);
    assert_eq!(*observation.lock().unwrap(), Some(DrainReason::Maximum));
    assert!(
        receiver.is_empty(),
        "output was forwarded past the maximum deadline"
    );
}

#[tokio::test(start_paused = true)]
async fn post_exit_maximum_precedes_ready_reads_with_an_active_receiver() {
    let mut process = ExitedShell;
    let observation = DrainObserver::default();
    let operations = LocalBashOperations {
        shell: ShellConfig::default(),
        drain_observation: Some(observation.clone()),
    };
    let (mut writer, mut reader) = tokio::io::duplex(128);
    let (output, mut receiver) = tokio::sync::mpsc::channel(8);
    let cancellation = CancellationToken::new();
    let status = {
        let mut drain = std::pin::pin!(operations.drain_output(
            (&mut reader, tokio::io::empty()),
            &mut process,
            std::future::pending(),
            tokio::time::Instant::now(),
            &cancellation,
            &output,
        ));
        // Each step has data ready to read and room to forward it. The pipe
        // waits for the next frame with the drain back in its read select.
        for sequence in 0..40u8 {
            writer.write_all(&[sequence]).await.unwrap();
            assert!(futures_util::poll!(&mut drain).is_pending());
            assert_eq!(receiver.try_recv().unwrap(), [sequence]);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        writer.write_all(b"late").await.unwrap();
        tokio::time::timeout(Duration::from_millis(10), drain)
            .await
            .expect("ready pipe prevented the maximum deadline")
            .unwrap()
    };
    assert_eq!(exit_code(status), 7);
    assert_eq!(*observation.lock().unwrap(), Some(DrainReason::Maximum));
    assert!(
        receiver.is_empty(),
        "the drain forwarded output past its maximum"
    );
    writer.shutdown().await.unwrap();
    let mut unread = [0; 4];
    reader.read_exact(&mut unread).await.unwrap();
    assert_eq!(&unread, b"late", "the drain read past its maximum");
}

#[tokio::test(start_paused = true)]
async fn recheck_cached_exit_and_terminate_before_closing_pipes_on_timeout() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    struct CachedExit {
        cached: bool,
        terminated: Arc<AtomicBool>,
    }
    impl DrainProcess for CachedExit {
        async fn wait(&mut self) -> std::io::Result<ExitStatus> {
            // A Windows job wrapper can cache the shell status, then wait
            // for a notification while another process still owns the pipes.
            if !std::mem::replace(&mut self.cached, true) {
                std::future::pending::<()>().await;
            }
            Ok(ExitStatus::from_raw(7 << 8))
        }
        fn terminate(&mut self) {
            self.terminated.store(true, Ordering::SeqCst);
        }
    }

    struct OpenPipe(Arc<AtomicBool>);
    impl tokio::io::AsyncRead for OpenPipe {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            _: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Pending
        }
    }
    impl Drop for OpenPipe {
        fn drop(&mut self) {
            assert!(
                self.0.load(Ordering::SeqCst),
                "pipe closed before termination"
            );
        }
    }

    let terminated = Arc::new(AtomicBool::new(false));
    let mut process = CachedExit {
        cached: false,
        terminated: terminated.clone(),
    };
    let operations = LocalBashOperations {
        shell: ShellConfig::default(),
        drain_observation: None,
    };
    let (output, _receiver) = tokio::sync::mpsc::channel(1);
    let limit = Duration::from_millis(50);
    let error = operations
        .drain_output(
            (tokio::io::repeat(b'x'), OpenPipe(terminated)),
            &mut process,
            async {
                tokio::time::sleep(limit).await;
                limit
            },
            tokio::time::Instant::now(),
            &CancellationToken::new(),
            &output,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Config(message) if message.contains("The shell exited with code 7")),
        "{error}"
    );
}

#[cfg(target_os = "linux")]
fn in_fixture_subreaper(test: &str) -> bool {
    // Keep adoption of orphaned children local to this one test.
    if std::env::var_os("PI_RS_DRAIN_SUBREAPER").is_none() {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(format!("coding::continuous_drain_tests::{test}"))
            .arg("--nocapture")
            .env("PI_RS_DRAIN_SUBREAPER", "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&result.stdout);
        assert!(
            result.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&result.stderr)
        );
        return false;
    }
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0,
        "failed to enable the fixture subreaper"
    );
    true
}

// Mirror output before passing it to the real tool. The normal host progress
// stream is coalesced on a 100 ms timer, as long as the idle deadline itself.
struct ObservedBash(tokio::sync::mpsc::Sender<Vec<u8>>);

#[async_trait::async_trait]
impl BashOperations for ObservedBash {
    fn is_local(&self) -> bool {
        true
    }

    fn owns_timeout(&self) -> bool {
        true
    }

    async fn exec(
        &self,
        context: ShellSpawnContext,
        timeout: Option<Duration>,
        cancellation: CancellationToken,
        output: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) -> Result<Option<i32>> {
        let operations = create_local_bash_operations(None);
        let (sender, mut receiver) = tokio::sync::mpsc::channel::<Vec<u8>>(16);
        let observe = async {
            while let Some(chunk) = receiver.recv().await {
                self.0.send(chunk.clone()).await.unwrap();
                output.send(chunk).await.unwrap();
            }
        };
        let (result, ()) = tokio::join!(
            operations.exec(context, timeout, cancellation, sender),
            observe
        );
        result
    }
}

#[tokio::test(start_paused = true)]
async fn shell_keeps_draining_active_descendants_after_exit() {
    #[cfg(target_os = "linux")]
    if !in_fixture_subreaper("shell_keeps_draining_active_descendants_after_exit") {
        return;
    }

    for backend in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().to_owned();
        let mut cleanup = FixtureCleanup::new(cwd.join("shell-pid"));
        let cancellation = CancellationToken::new();
        let _cancel_on_failure = cancellation.clone().drop_guard();
        let (progress, mut receiver) = tokio::sync::mpsc::channel(16);
        let task = tokio::spawn(async move {
            let args = json!({"command": r#"
printf '%s\n' "$$" > shell-pid
(
    for n in 0 1 2 3 4 5 6 7 8 9 10 11; do
        while [ ! -f "emit-$n" ]; do sleep .01; done
        printf 'out%s\n' "$n"
        printf 'err%s\n' "$n" >&2
    done
) &
exit 0
"#});
            if backend {
                let tool = create_bash_tool(
                    &cwd,
                    ShellConfig::default(),
                    Arc::new(ObservedBash(progress)),
                )
                .unwrap();
                let result = tool
                    .invoke(
                        args,
                        ToolContext {
                            operation_id: uuid::Uuid::new_v4(),
                            cancellation,
                        },
                    )
                    .await;
                assert!(!result.is_error(), "{}", result.tool_content());
                result.tool_content()
            } else {
                let local = CodingTool {
                    root: cwd,
                    unrestricted: true,
                    shell: ShellConfig::default(),
                    kind: Kind::Bash,
                };
                let mut record = |chunk: &str| {
                    progress.try_send(chunk.as_bytes().to_vec()).unwrap();
                };
                let result = local
                    .shell_stream(&args, &cancellation, &mut record, false, None)
                    .await
                    .unwrap();
                assert!(result.status.success());
                assert_eq!(result.drain_reason, "pipes closed");
                result.output.script
            }
        });
        let pid =
            wait_for_fixture("shell PID", || fixture_pid(&root.path().join("shell-pid"))).await;
        wait_for_fixture("the shell to be reaped", || {
            process_is_gone(pid).then_some(())
        })
        .await;

        // Cross three idle windows, allowing time to advance only when the
        // preceding stdout and stderr have both reached the respective reader.
        for n in 0..12 {
            tokio::time::sleep(Duration::from_millis(25)).await;
            std::fs::write(root.path().join(format!("emit-{n}")), "").unwrap();
            receive_lines(&mut receiver, [&format!("out{n}"), &format!("err{n}")]).await;
        }
        wait_for_fixture("the tool to observe EOF", || {
            task.is_finished().then_some(())
        })
        .await;
        let output = task.await.unwrap();
        for n in 0..12 {
            assert!(
                output.contains(&format!("out{n}\n")),
                "missing stdout: {output:?}"
            );
            assert!(
                output.contains(&format!("err{n}\n")),
                "missing stderr: {output:?}"
            );
        }
        wait_for_fixture("writer to exit", || {
            reap_fixture_process(-pid).then_some(())
        })
        .await;
        cleanup.shell_pid_path = None;
    }
}

#[tokio::test(start_paused = true)]
async fn real_descendant_output_survives_shell_exit_and_timeout_reaps_group() {
    #[cfg(target_os = "linux")]
    if !in_fixture_subreaper("real_descendant_output_survives_shell_exit_and_timeout_reaps_group") {
        return;
    }

    let root = tempfile::tempdir().unwrap();
    let mut cleanup = FixtureCleanup::new(root.path().join("shell-pid"));
    let operations = create_local_bash_operations(None);
    let (output, mut receiver) = tokio::sync::mpsc::channel(8);
    let cancellation = CancellationToken::new();
    let _cancel_on_failure = cancellation.clone().drop_guard();
    let context = ShellSpawnContext {
        command: r#"
printf '%s\n' "$$" > shell-pid
printf 'before\n'
(
    while [ ! -f emit-first ]; do sleep .01; done
    printf 'stdout-one\n'
    printf 'stderr-one\n' >&2
    while [ ! -f emit-second ]; do sleep .01; done
    printf 'stdout-two\n'
    printf 'stderr-two\n' >&2
    exec sleep 300
) &
printf '%s\n' "$!" > writer-pid
exit 7
"#
        .into(),
        cwd: root.path().to_owned(),
        env: std::env::vars_os().collect(),
    };
    let task = tokio::spawn(async move {
        operations
            .exec(
                context,
                Some(Duration::from_millis(150)),
                cancellation,
                output,
            )
            .await
    });

    let shell_pid =
        wait_for_fixture("shell PID", || fixture_pid(&root.path().join("shell-pid"))).await;
    let writer_pid = wait_for_fixture("writer PID", || {
        fixture_pid(&root.path().join("writer-pid"))
    })
    .await;
    wait_for_fixture("the backend to reap the shell", || {
        process_is_gone(shell_pid).then_some(())
    })
    .await;
    assert!(
        !process_is_gone(writer_pid),
        "descendant exited before writing"
    );

    std::fs::write(root.path().join("emit-first"), "").unwrap();
    receive_lines(&mut receiver, ["before", "stderr-one", "stdout-one"]).await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    std::fs::write(root.path().join("emit-second"), "").unwrap();
    receive_lines(&mut receiver, ["stderr-two", "stdout-two"]).await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        !task.is_finished(),
        "post-exit reads did not reset the idle deadline"
    );

    let error = tokio::time::timeout(Duration::from_millis(80), task)
        .await
        .expect("command timeout did not end the inherited-pipe drain")
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(&error, Error::Config(message) if message.starts_with(
            "Command timed out after 0.15 seconds. The shell exited with code 7"
        )),
        "{error}"
    );
    assert_eq!(
        receiver.recv().await,
        None,
        "backend left its output channel open"
    );

    wait_for_fixture("descendant process group to be killed and reaped", || {
        reap_fixture_process(-shell_pid).then_some(())
    })
    .await;
    assert!(
        process_is_gone(writer_pid),
        "descendant survived the timeout"
    );
    cleanup.shell_pid_path = None;
}

#[tokio::test(start_paused = true)]
async fn cancelled_or_timed_out_shell_bounds_active_descendant_drain() {
    if !std::process::Command::new("python3")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
    {
        return;
    }
    #[cfg(target_os = "linux")]
    if !in_fixture_subreaper("cancelled_or_timed_out_shell_bounds_active_descendant_drain") {
        return;
    }

    for timed_out in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().to_owned();
        let mut cleanup = FixtureCleanup::new(cwd.join("shell-pid"));
        let cancellation = CancellationToken::new();
        let _cancel_on_failure = cancellation.clone().drop_guard();
        let (progress, mut receiver) = tokio::sync::mpsc::channel(16);
        let interval = Duration::from_millis(25);
        let stop_step = if timed_out { 28 } else { 10 };
        let stop_after = interval * stop_step;
        let mut args = json!({"command": r#"
printf '%s\n' "$$" > shell-pid
python3 -c '
import os, time

deadline = time.monotonic() + 60

def wait_for(path):
    while not os.path.exists(path):
        if time.monotonic() >= deadline:
            os._exit(1)
        time.sleep(.01)

wait_for("detach")
os.setsid()
open("detached", "w").close()
wait_for("emit-0")
os.write(1, b"0\n")
sequence = 1
while True:
    wait_for(f"emit-{sequence}")
    os.write(1, f"out{sequence}\n".encode())
    os.write(2, f"err{sequence}\n".encode())
    sequence += 1
' &
printf '%s\n' "$!" > writer-pid
while [ ! -f detached ]; do sleep .01; done
exit 7
"#});
        if timed_out {
            args["timeout"] = json!(stop_after.as_secs_f64());
        }
        let started = tokio::time::Instant::now();
        let stop_at = started + stop_after;
        let task_cancel = cancellation.clone();
        let mut task = tokio::spawn(async move {
            let tool = CodingTool {
                root: cwd,
                unrestricted: true,
                shell: ShellConfig::default(),
                kind: Kind::Bash,
            };
            let mut record = |chunk: &str| {
                progress.try_send(chunk.as_bytes().to_vec()).unwrap();
            };
            tool.shell_stream(&args, &task_cancel, &mut record, false, None)
                .await
        });

        let shell_pid =
            wait_for_fixture("shell PID", || fixture_pid(&root.path().join("shell-pid"))).await;
        let writer_pid = wait_for_fixture("writer PID", || {
            fixture_pid(&root.path().join("writer-pid"))
        })
        .await;
        // Record the precise PID before allowing the writer to leave the
        // shell's process group, so unwinding can always reach the writer.
        cleanup.detached_writer = Some(writer_pid);
        std::fs::write(root.path().join("detach"), "").unwrap();
        wait_for_fixture("the shell to be reaped", || {
            process_is_gone(shell_pid).then_some(())
        })
        .await;
        assert_ne!(writer_pid, shell_pid);
        assert_eq!(unsafe { libc::getpgid(writer_pid) }, writer_pid);

        std::fs::write(root.path().join("emit-0"), "").unwrap();
        receive_lines(&mut receiver, ["0"]).await;
        assert_eq!(tokio::time::Instant::now(), started);
        let emit = |sequence| {
            std::fs::write(root.path().join(format!("emit-{sequence}")), "").unwrap();
        };
        for sequence in 1..stop_step {
            tokio::time::sleep_until(started + interval * sequence).await;
            emit(sequence);
            receive_lines(
                &mut receiver,
                [&format!("out{sequence}"), &format!("err{sequence}")],
            )
            .await;
        }
        tokio::time::sleep_until(stop_at).await;
        assert!(
            !task.is_finished(),
            "shell stopped before cancellation or timeout"
        );
        if !timed_out {
            cancellation.cancel();
        }

        // Continue receiving output after the stop request. At the expected
        // cutoff the last write is less than one idle period old; a drain
        // that resets its timer on these reads cannot finish by this bound.
        for sequence in stop_step..stop_step + 3 {
            tokio::time::sleep_until(stop_at + interval * (sequence - stop_step + 1)).await;
            emit(sequence);
            receive_lines(
                &mut receiver,
                [&format!("out{sequence}"), &format!("err{sequence}")],
            )
            .await;
        }
        let result = tokio::time::timeout_at(stop_at + Duration::from_millis(125), &mut task)
            .await
            .expect("active descendant output prolonged the stopped shell's drain")
            .unwrap()
            .unwrap();
        assert!(
            result.cancelled && result.timed_out == timed_out,
            "timed_out={timed_out}, reason={}, elapsed={}, output={:?}",
            result.drain_reason,
            result.elapsed,
            result.output.script
        );
        assert_eq!(exit_code(result.status), 7);
        assert_eq!(result.drain_reason, "idle deadline");
        assert!(
            result.output.script.starts_with("0\n"),
            "{:?}",
            result.output.script
        );
        if timed_out {
            let (status, elapsed) = result
                .exit_before_timeout
                .expect("shell exited before timeout");
            assert_eq!(exit_code(status), 7);
            assert!(elapsed < stop_after);
        }
        assert_eq!(
            receiver.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
        );
        assert_eq!(unsafe { libc::getpgid(writer_pid) }, writer_pid);
        cleanup.shell_pid_path = None;
        drop(cleanup);
        wait_for_fixture("detached writer to be reaped", || {
            reap_fixture_process(writer_pid).then_some(())
        })
        .await;
    }
}

async fn receive_lines<const N: usize>(
    receiver: &mut tokio::sync::mpsc::Receiver<Vec<u8>>,
    mut expected: [&str; N],
) {
    let bytes = expected.iter().map(|line| line.len() + 1).sum::<usize>();
    let mut output = Vec::new();
    wait_for_fixture("post-exit pipe output", || {
        while output.len() < bytes {
            match receiver.try_recv() {
                Ok(chunk) => output.extend(chunk),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => return None,
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                    panic!("backend closed its output before the expected frames");
                }
            }
        }
        Some(())
    })
    .await;
    let mut lines: Vec<_> = std::str::from_utf8(&output).unwrap().lines().collect();
    lines.sort_unstable();
    expected.sort_unstable();
    assert_eq!(lines, expected);
}

// External processes use real time. Keep the runtime runnable during the
// readiness handshake so Tokio's clock advances only in the timed checks.
async fn wait_for_fixture<T>(description: &str, mut ready: impl FnMut() -> Option<T>) -> T {
    let watchdog = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(value) = ready() {
            return value;
        }
        assert!(
            std::time::Instant::now() < watchdog,
            "waiting for {description}"
        );
        tokio::task::yield_now().await;
    }
}

fn fixture_pid(path: &Path) -> Option<i32> {
    std::fs::read_to_string(path)
        .ok()?
        .strip_suffix('\n')?
        .parse::<i32>()
        .ok()
        .filter(|pid| *pid > 1)
}

fn process_is_gone(pid: i32) -> bool {
    let found = unsafe { libc::kill(pid, 0) };
    found != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

// A negative target selects a process group in both waitpid and kill.
fn reap_fixture_process(target: i32) -> bool {
    #[cfg(target_os = "linux")]
    loop {
        let waited = unsafe { libc::waitpid(target, std::ptr::null_mut(), libc::WNOHANG) };
        if waited > 0 {
            continue;
        }
        if waited == 0 {
            return false;
        }
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        if error.raw_os_error() != Some(libc::ECHILD) {
            return false;
        }
        break;
    }
    process_is_gone(target)
}

struct FixtureCleanup {
    shell_pid_path: Option<PathBuf>,
    detached_writer: Option<i32>,
}

impl FixtureCleanup {
    fn new(shell_pid_path: PathBuf) -> Self {
        Self {
            shell_pid_path: Some(shell_pid_path),
            detached_writer: None,
        }
    }
}

impl Drop for FixtureCleanup {
    fn drop(&mut self) {
        let shell_group = self
            .shell_pid_path
            .as_deref()
            .and_then(fixture_pid)
            .map(|pid| -pid);
        let targets = [self.detached_writer, shell_group];
        for target in targets.into_iter().flatten() {
            unsafe { libc::kill(target, libc::SIGKILL) };
        }
        // On Linux the isolated subreaper adopts orphaned writers. On
        // other Unix hosts, wait for the system reaper to remove them.
        let limit = std::time::Instant::now() + Duration::from_secs(3);
        while targets
            .into_iter()
            .flatten()
            .any(|target| !reap_fixture_process(target))
            && std::time::Instant::now() < limit
        {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}
