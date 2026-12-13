#![cfg(unix)]

use std::io;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

#[cfg(target_os = "linux")]
fn enter_fixture(test: &str) -> bool {
    const SUBREAPER: &str = "PI_RS_EDIT_PREVIEW_TEST_SUBREAPER";
    // Subreaping is process-wide. Run only this test in the subprocess.
    if std::env::var_os(SUBREAPER).is_none() {
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(SUBREAPER, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        return false;
    }
    let result = unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) };
    assert_eq!(
        result,
        0,
        "enable subreaper: {}",
        io::Error::last_os_error()
    );
    true
}

#[cfg(target_os = "linux")]
fn waitpid_nohang(pid: libc::pid_t) -> io::Result<libc::pid_t> {
    loop {
        let result = unsafe { libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG) };
        if result >= 0 {
            return Ok(result);
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

struct WorkerFixture {
    worker: Child,
    group: Option<libc::pid_t>,
}

impl WorkerFixture {
    fn start(script: &str, root: &Path) -> Self {
        let worker = Command::new("python3")
            .args(["-c", script])
            .arg(root)
            .arg(env!("CARGO_BIN_EXE_pi"))
            .process_group(0)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        Self {
            group: Some(worker.id() as libc::pid_t),
            worker,
        }
    }

    fn kill_worker(&mut self) {
        self.worker.kill().unwrap();
        assert_eq!(self.worker.wait().unwrap().signal(), Some(libc::SIGKILL));
    }

    // Called after the worker has been reaped, so Linux has adopted its child.
    fn child_exited(&mut self, pid: libc::pid_t) -> io::Result<bool> {
        #[cfg(target_os = "linux")]
        let exited = waitpid_nohang(pid)? == pid;
        #[cfg(not(target_os = "linux"))]
        let exited = if unsafe { libc::kill(pid, 0) } == 0 {
            false
        } else {
            let error = io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::ESRCH) {
                return Err(error);
            }
            true
        };
        if exited {
            self.group = None;
        }
        Ok(exited)
    }

    fn wait_for_child_exit(&mut self, pid: libc::pid_t) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !self.child_exited(pid).unwrap() {
            assert!(
                Instant::now() < deadline,
                "fixture child {pid} did not exit"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn kill_group(&self) {
        if let Some(group) = self.group {
            unsafe { libc::kill(-group, libc::SIGKILL) };
        }
    }
}

impl Drop for WorkerFixture {
    fn drop(&mut self) {
        // Also covers a failure before the worker publishes the child's PID.
        self.kill_group();
        let _ = self.worker.wait();
        #[cfg(target_os = "linux")]
        if let Some(group) = self.group {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                match waitpid_nohang(-group) {
                    Ok(0) if Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Ok(pid) if pid > 0 => {}
                    _ => break,
                }
            }
        }
    }
}

fn read_child_pid(root: &Path) -> libc::pid_t {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(value) = std::fs::read_to_string(root.join("pid"))
            && let Ok(pid) = value.parse::<libc::pid_t>()
            && pid > 0
        {
            return pid;
        }
        assert!(
            Instant::now() < deadline,
            "worker did not publish child PID"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn preview_child_exits_when_its_worker_is_killed() {
    #[cfg(target_os = "linux")]
    if !enter_fixture("preview_child_exits_when_its_worker_is_killed") {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let original = (0..70_000)
        .map(|i| format!("a{i:06}\n"))
        .collect::<String>();
    let changed = (0..70_000)
        .map(|i| format!("b{i:06}\n"))
        .collect::<String>();
    std::fs::write(root.join("data.txt"), &original).unwrap();
    let request = serde_json::json!([root, {
        "path": "data.txt",
        "edits": [{"oldText": original, "newText": changed}]
    }]);
    std::fs::write(
        root.join("request.json"),
        serde_json::to_vec(&request).unwrap(),
    )
    .unwrap();
    let script = r#"
import pathlib, subprocess, sys, time
root = pathlib.Path(sys.argv[1])
child = subprocess.Popen([sys.argv[2], '--internal-edit-preview'],
                         stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL)
child.stdin.write((root / 'request.json').read_bytes() + b'\n')
child.stdin.flush()
if child.poll() is not None:
    raise RuntimeError("preview exited before worker kill")
(root / 'pid.tmp').write_text(str(child.pid))
(root / 'pid.tmp').rename(root / 'pid')
time.sleep(60)
"#;
    let mut fixture = WorkerFixture::start(script, root);
    let pid = read_child_pid(root);
    fixture.kill_worker();
    fixture.wait_for_child_exit(pid);
}

#[test]
fn ordinary_child_is_not_killed_by_worker_exit() {
    #[cfg(target_os = "linux")]
    if !enter_fixture("ordinary_child_is_not_killed_by_worker_exit") {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let script = r#"
import pathlib, subprocess, sys, time
root = pathlib.Path(sys.argv[1])
child = subprocess.Popen(['sleep', '60'])
(root / 'pid.tmp').write_text(str(child.pid))
(root / 'pid.tmp').rename(root / 'pid')
time.sleep(60)
"#;
    let mut fixture = WorkerFixture::start(script, directory.path());
    let pid = read_child_pid(directory.path());
    fixture.kill_worker();
    assert!(
        !fixture.child_exited(pid).unwrap(),
        "control child unexpectedly exited with its parent"
    );
    fixture.kill_group();
    fixture.wait_for_child_exit(pid);
}

#[cfg(target_os = "linux")]
#[test]
fn preview_fixture_reaps_an_exited_orphan() {
    if !enter_fixture("preview_fixture_reaps_an_exited_orphan") {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let script = r#"
import os, pathlib, subprocess, sys, time
root = pathlib.Path(sys.argv[1])
child = subprocess.Popen([sys.executable, '-c', 'pass'])
# Publish the PID only after the child exits, leaving its wait status unconsumed.
os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT)
(root / 'pid.tmp').write_text(str(child.pid))
(root / 'pid.tmp').rename(root / 'pid')
time.sleep(60)
"#;
    let mut fixture = WorkerFixture::start(script, directory.path());
    let pid = read_child_pid(directory.path());
    fixture.kill_worker();
    // kill(pid, 0) still succeeds for the adopted zombie, the old false failure.
    assert_eq!(unsafe { libc::kill(pid, 0) }, 0);
    assert!(fixture.child_exited(pid).unwrap());
    assert_eq!(
        waitpid_nohang(pid).unwrap_err().raw_os_error(),
        Some(libc::ECHILD)
    );
}
