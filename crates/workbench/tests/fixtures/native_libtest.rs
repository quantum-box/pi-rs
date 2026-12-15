#![allow(dead_code)]

use std::path::PathBuf;
use std::time::{Duration, Instant};

pub(crate) const FIXTURE_DIR: &str = "PI_RS_LIBTEST_FIXTURE_DIR";

fn directory() -> PathBuf {
    std::env::var_os(FIXTURE_DIR)
        .expect("libtest fixture directory")
        .into()
}

pub(crate) fn fail_after_worker_starts() {
    let ready = directory().join("started");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !ready.exists() {
        assert!(Instant::now() < deadline, "worker did not start");
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("intentional fail-fast failure");
}

pub(crate) fn record_completion() {
    let directory = directory();
    std::fs::write(directory.join("worker_pid"), std::process::id().to_string()).unwrap();
    std::fs::write(directory.join("started"), b"").unwrap();
    if std::env::var_os("PI_RS_TEST_DEFER_COMPLETION").is_some() {
        let deadline = Instant::now() + Duration::from_secs(15);
        while !directory.join("allow_completion").exists() {
            assert!(Instant::now() < deadline, "worker was not canceled");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    std::fs::write(directory.join("completed"), b"").unwrap();
}

#[test]
fn fail_fast_failure() {
    fail_after_worker_starts();
}

#[test]
fn fail_fast_worker() {
    record_completion();
}

fn wait_for_order_release(case: &str) -> bool {
    let separate_release = std::env::var_os("PI_RS_TEST_ORDER_POLL_PAUSE").is_some();
    let release = directory().join(if separate_release { case } else { "release" });
    let deadline = Instant::now() + Duration::from_secs(20);
    while !release.exists() {
        assert!(
            !separate_release || Instant::now() < deadline,
            "release file {release:?} was not written"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
    separate_release
}

pub(crate) fn ordered_success() {
    std::fs::write(
        directory().join("success_started"),
        std::process::id().to_string(),
    )
    .unwrap();
    let separate_release = wait_for_order_release("release_success");
    if !separate_release && std::env::var_os("PI_RS_FAILURE_FIRST").is_some() {
        while !directory().join("failure_complete").exists() {
            std::thread::sleep(Duration::from_millis(2));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    std::fs::write(directory().join("success_complete"), b"").unwrap();
    if std::env::var_os("PI_RS_EXIT_SUCCESS").is_some() {
        std::process::exit(0);
    }
}
pub(crate) fn ordered_failure() {
    std::fs::write(
        directory().join("failure_started"),
        std::process::id().to_string(),
    )
    .unwrap();
    let separate_release = wait_for_order_release("release_failure");
    if std::env::var_os("PI_RS_ORDER_FAIL").is_some() {
        if std::env::var_os("PI_RS_FAILURE_FIRST").is_some() {
            std::fs::write(directory().join("failure_complete"), b"").unwrap();
        } else if !separate_release {
            while !directory().join("success_complete").exists() {
                std::thread::sleep(Duration::from_millis(2));
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!("ordering failure");
    }
}
pub(crate) fn queued_case() {
    std::fs::write(directory().join("queued"), b"").unwrap();
}
#[cfg(unix)]
pub(crate) fn signal_worker() {
    use std::os::unix::process::CommandExt;
    unsafe extern "C" {
        fn setsid() -> i32;
    }
    let path = directory();
    let mut child = std::process::Command::new("/bin/sh");
    child
        .args([
            "-c",
            r#"i=0
               while [ ! -e "$2" ]; do
                   [ "$i" -lt 750 ] || exit 1
                   i=$((i+1))
                   sleep 0.02
               done
               printf done > "$1""#,
            "fixture",
        ])
        .arg(path.join(format!("grandchild_marker-{}", std::process::id())))
        .arg(path.join("allow_descendants_to_finish"));
    unsafe {
        child.pre_exec(|| {
            if setsid() < 0 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    let mut child = child.spawn().unwrap();
    if let Some(limit) = std::env::var_os("PI_RS_TEST_CLOSE_FDS")
        .and_then(|value| value.into_string().ok())
        .and_then(|value| value.parse::<i32>().ok())
    {
        unsafe extern "C" {
            fn close(fd: i32) -> i32;
        }
        for fd in 3..=limit {
            unsafe {
                close(fd);
            }
        }
        if limit >= 256 {
            use std::os::fd::AsRawFd;
            unsafe extern "C" {
                fn dup2(old: i32, new: i32) -> i32;
            }
            let replacement = std::fs::OpenOptions::new()
                .write(true)
                .open("/dev/null")
                .unwrap();
            assert_eq!(unsafe { dup2(replacement.as_raw_fd(), 256) }, 256);
        }
    }
    std::fs::write(
        path.join(format!("started-{}", std::process::id())),
        child.id().to_string(),
    )
    .unwrap();
    let _ = child.wait();
}

#[test]
fn a_success() {
    ordered_success();
}

#[test]
fn b_failure() {
    ordered_failure();
}

#[test]
fn c_queued() {
    queued_case();
}

pub(crate) fn foreground_read() {
    use std::io::Write;
    println!("pty-ready");
    std::io::stdout().flush().unwrap();
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    assert_eq!(line.trim(), "terminal input");
    println!("pty-read-ok");
}

#[test]
fn foreground_reader() {
    foreground_read();
}

#[test]
fn a_failure() {
    ordered_failure();
}

#[test]
fn b_success() {
    ordered_success();
}

pub(crate) fn registration_failure() {
    std::fs::write(
        directory().join("registration_failure"),
        std::process::id().to_string(),
    )
    .unwrap();
    panic!("registration failure");
}

#[cfg(unix)]
pub(crate) fn registration_success() {
    std::fs::write(
        directory().join("registration_success"),
        std::process::id().to_string(),
    )
    .unwrap();
    std::process::exit(0);
}
