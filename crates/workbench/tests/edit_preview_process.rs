#![cfg(unix)]

use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[test]
fn preview_child_exits_when_its_worker_is_killed() {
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
root = pathlib.Path(sys.argv[2])
child = subprocess.Popen([sys.argv[1], '--internal-edit-preview'],
                         stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL)
child.stdin.write((root / 'request.json').read_bytes() + b'\n')
child.stdin.flush()
(root / 'pid').write_text(str(child.pid))
time.sleep(60)
"#;
    let mut worker = Command::new("python3")
        .args(["-c", script, env!("CARGO_BIN_EXE_pi")])
        .arg(root)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let pid: i32 = loop {
        if let Ok(value) = std::fs::read_to_string(root.join("pid"))
            && let Ok(pid) = value.parse()
        {
            break pid;
        }
        assert!(Instant::now() < deadline, "preview worker did not start");
        std::thread::sleep(Duration::from_millis(10));
    };
    struct Cleanup(i32);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            unsafe {
                libc::kill(self.0, libc::SIGKILL);
            }
        }
    }
    let _cleanup = Cleanup(pid);
    assert_eq!(
        unsafe { libc::kill(pid, 0) },
        0,
        "preview exited before worker kill"
    );
    worker.kill().unwrap();
    assert_eq!(worker.wait().unwrap().signal(), Some(libc::SIGKILL));
    let deadline = Instant::now() + Duration::from_secs(5);
    while unsafe { libc::kill(pid, 0) } == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_ne!(
        unsafe { libc::kill(pid, 0) },
        0,
        "preview survived worker SIGKILL"
    );
}

#[test]
fn ordinary_child_is_not_killed_by_worker_exit() {
    let directory = tempfile::tempdir().unwrap();
    let script = r#"
import pathlib, subprocess, sys, time
child = subprocess.Popen(['sleep', '60'])
pathlib.Path(sys.argv[1]).write_text(str(child.pid))
time.sleep(60)
"#;
    let mut worker = Command::new("python3")
        .args(["-c", script])
        .arg(directory.path().join("pid"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let pid: i32 = loop {
        if let Ok(value) = std::fs::read_to_string(directory.path().join("pid"))
            && let Ok(pid) = value.parse()
        {
            break pid;
        }
        assert!(Instant::now() < deadline, "control child did not start");
        std::thread::sleep(Duration::from_millis(10));
    };
    worker.kill().unwrap();
    worker.wait().unwrap();
    let alive = unsafe { libc::kill(pid, 0) } == 0;
    unsafe {
        libc::kill(pid, libc::SIGKILL);
    }
    assert!(alive, "control child unexpectedly exited with its parent");
}
