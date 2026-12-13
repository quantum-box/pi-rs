use serde_json::Value;
use std::{
    io::{BufRead, BufReader, Write},
    process::{Child, ChildStdin, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

pub(super) struct Rpc {
    child: Child,
    input: Option<ChildStdin>,
    pub(super) frames: mpsc::Receiver<Value>,
}
impl Rpc {
    pub(super) fn start(db: &std::path::Path, endpoint: &str, args: &[&str]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
            .env("OPENAI_API_KEY", "fixture-key")
            .args([
                "--db",
                db.to_str().unwrap(),
                "--endpoint",
                endpoint,
                "--rpc",
            ])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, frames) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let value = serde_json::from_str(&line.unwrap()).expect("invalid RPC frame");
                if tx.send(value).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            input: Some(input),
            frames,
        }
    }
    pub(super) fn send(&mut self, value: Value) {
        writeln!(self.input.as_mut().unwrap(), "{value}").unwrap();
    }
    pub(super) fn until(&self, predicate: impl Fn(&Value) -> bool) -> Value {
        loop {
            let frame = self
                .frames
                .recv_timeout(Duration::from_secs(20))
                .expect("RPC frame timed out");
            if predicate(&frame) {
                return frame;
            }
        }
    }
    pub(super) fn stop(&mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
    pub(super) fn finish_after_eof(&mut self) {
        drop(self.input.take());
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "companion failed after EOF: {status}");
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "companion stayed alive after cancelled wait"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}
impl Drop for Rpc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
