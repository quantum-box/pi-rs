use super::*;
use pi_rs::CancellationToken;
use std::path::PathBuf;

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
    // Keep diagnostics out of the timed output loop. A slow filesystem
    // write here would make the fixture itself stop producing pipe data.
    let mut source = Vec::new();
    let stop = std::path::Path::new("stop");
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
        source.extend_from_slice(frame.as_bytes());
        if stop.is_file() {
            let pending = format!("source-{name}.pending");
            std::fs::write(&pending, &source).unwrap();
            std::fs::rename(pending, format!("source-{name}")).unwrap();
            return;
        }
        // Keep recording after the backend closes the pipe so a scheduling
        // gap across completion is visible in the source-side diagnostics.
        let _ = sender.try_send(frame);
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
fn writer_stall_explains_idle(
    event: DrainObservation,
    finished: std::time::Instant,
    release_source_time: u64,
    finished_source_time: u64,
    all_source_times: &[u64],
    source_by_writer: &[Vec<u64>; 3],
) -> bool {
    if event.reason != DrainReason::Idle
        || event.finished.duration_since(event.last_activity) < Duration::from_millis(100)
    {
        return false;
    }

    let before_completion = finished.saturating_duration_since(event.last_activity);
    let last_activity = finished_source_time
        .saturating_sub(u64::try_from(before_completion.as_nanos()).unwrap_or(u64::MAX));
    // Each writer may have generated one frame that never reached the
    // backend. More than one shows continued production during the idle
    // interval, so a backend failure must not be retried.
    let writers_stopped = source_by_writer.iter().all(|times| {
        times
            .iter()
            .filter(|&&time| time > last_activity && time <= finished_source_time)
            .count()
            <= 1
    });
    writers_stopped
        || writer_output_interrupted(all_source_times, release_source_time, finished_source_time)
}

#[cfg(unix)]
#[test]
fn idle_retry_requires_an_observed_idle_and_a_writer_stall() {
    let ms = 1_000_000;
    let start = std::time::Instant::now();
    let finished = start + Duration::from_millis(200);
    let idle = DrainObservation {
        reason: DrainReason::Idle,
        maximum_interval: Duration::from_secs(2),
        last_activity: start + Duration::from_millis(100),
        finished,
    };
    let pending = [vec![110 * ms], vec![112 * ms], vec![115 * ms]];
    assert!(writer_stall_explains_idle(
        idle,
        finished,
        0,
        200 * ms,
        &[95 * ms, 110 * ms, 300 * ms],
        &pending
    ));

    let maximum = DrainObservation {
        reason: DrainReason::Maximum,
        ..idle
    };
    assert!(!writer_stall_explains_idle(
        maximum,
        finished,
        0,
        200 * ms,
        &[95 * ms, 110 * ms, 300 * ms],
        &pending
    ));

    let premature = DrainObservation {
        last_activity: start + Duration::from_millis(101),
        ..idle
    };
    assert!(!writer_stall_explains_idle(
        premature,
        finished,
        0,
        200 * ms,
        &[95 * ms, 110 * ms, 300 * ms],
        &pending
    ));

    let active = [vec![110 * ms, 125 * ms], vec![112 * ms], vec![115 * ms]];
    assert!(!writer_stall_explains_idle(
        idle,
        finished,
        0,
        200 * ms,
        &[95 * ms, 110 * ms, 125 * ms, 200 * ms],
        &active
    ));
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
                    "coding::continuous_drain_tests::continuous_descendant_output_cannot_starve_post_exit_drain_deadline",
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
    let observation = std::sync::Arc::new(std::sync::Mutex::new(None));
    let operations = LocalBashOperations {
        shell: ShellConfig::new(None, None),
        drain_observation: Some(observation.clone()),
    };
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
                PI_RS_DRAIN_WRITER="$name" "$writer" --exact coding::continuous_drain_tests::continuous_drain_writer_fixture --nocapture 3>&1 1>/dev/null &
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
    std::fs::write(root.path().join("stop"), "").unwrap();
    let sources = ["x", "y", "z"].map(|name| root.path().join(format!("source-{name}")));
    tokio::time::timeout(Duration::from_secs(3), async {
        while sources.iter().any(|path| !path.is_file()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("fixture writers did not finish recording output");
    let cleanup_result = cleanup.clean();
    drop(cleanup);

    cleanup_result.expect("fixture writers were not reaped");
    assert_eq!(status.unwrap(), Some(0));
    assert!(!unexpected, "writer emitted unexpected output");
    let observed = observation
        .lock()
        .unwrap()
        .expect("drain reason was not observed");
    assert_eq!(
        observed.maximum_interval,
        Duration::from_secs(2),
        "incorrect post-exit maximum deadline"
    );
    let duration = finished.duration_since(released);
    assert!(
        duration < Duration::from_millis(2600),
        "drain exceeded its two-second maximum: {duration:?}"
    );
    // The source-side records remain valid even if the receiver was stalled
    // and subsequently delivered old, buffered output.
    let mut after_exit = Vec::new();
    let mut all_source_times = Vec::new();
    let mut source_by_writer = [Vec::new(), Vec::new(), Vec::new()];
    for (writer_index, (name, path)) in ["x", "y", "z"].into_iter().zip(sources).enumerate() {
        let source = std::fs::read_to_string(path).unwrap();
        for line in source.lines() {
            let mut fields = line.split_whitespace();
            assert_eq!(fields.next(), Some(name));
            let seconds: u64 = fields.next().unwrap().parse().unwrap();
            let nanos: u64 = fields.next().unwrap().parse().unwrap();
            let parent: i32 = fields.next().unwrap().parse().unwrap();
            assert!(fields.next().is_none() && nanos < 1_000_000_000);
            let timestamp = seconds * 1_000_000_000 + nanos;
            all_source_times.push(timestamp);
            source_by_writer[writer_index].push(timestamp);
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
        let interrupted = writer_stall_explains_idle(
            observed,
            finished,
            release_source_time,
            finished_source_time,
            &all_source_times,
            &source_by_writer,
        );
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
