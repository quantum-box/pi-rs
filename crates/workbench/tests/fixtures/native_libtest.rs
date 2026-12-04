use std::path::PathBuf;
use std::time::{Duration, Instant};

pub(crate) const FIXTURE_DIR: &str = "PI_RS_LIBTEST_FIXTURE_DIR";
pub(crate) const WORK_TIME: Duration = Duration::from_millis(800);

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
    std::fs::write(directory.join("started"), b"").unwrap();
    std::thread::sleep(WORK_TIME);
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
