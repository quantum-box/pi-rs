//! One extension process that lives as long as the terminal session it is
//! beside. Newline-delimited JSON: events on stdin, `SessionAction`s on stdout.
use std::io::{BufRead, BufReader, Read, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use pi_rs_core::{Error, Extension, Result, SessionAction, SessionServiceHost};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(crate) const PROTOCOL: &str = "--pi-rs-extension-session-v1";
const MAX_LINE: u64 = 4 * 1024 * 1024;
/// How many events may wait for a service that does not read.
const MAX_WAITING: usize = 4096;
const FAREWELL: Duration = Duration::from_millis(500);

/// An executable that the worker loaded and that asked to run beside sessions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionServiceCommand {
    pub extension: String,
    pub path: PathBuf,
    #[serde(default)]
    pub flags: Option<String>,
}

impl SessionServiceCommand {
    pub fn start(&self) -> Result<SessionService> {
        let mut command = Command::new(&self.path);
        match &self.flags {
            Some(flags) => command.env(crate::process::FLAGS_ENV, flags),
            None => command.env_remove(crate::process::FLAGS_ENV),
        };
        command
            .arg(PROTOCOL)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        let mut child = command.spawn()?;
        let mut input = child.stdin.take().expect("piped stdin");
        let output = child.stdout.take().expect("piped stdout");
        let (events, waiting) = mpsc::sync_channel::<Value>(MAX_WAITING);
        std::thread::spawn(move || {
            for event in waiting {
                if input.write_all(format!("{event}\n").as_bytes()).is_err() {
                    break;
                }
            }
        });
        let (said, actions) = mpsc::channel();
        std::thread::spawn(move || {
            let mut output = BufReader::new(output);
            while let Some(line) = read_line(&mut output) {
                // An action from a newer extension is skipped, not guessed at.
                if let Ok(action) = serde_json::from_str(&line)
                    && said.send(action).is_err()
                {
                    break;
                }
            }
        });
        Ok(SessionService {
            events: Some(events),
            actions,
            child,
        })
    }
}

fn read_line(from: &mut impl BufRead) -> Option<String> {
    let mut line = String::new();
    let read = from.take(MAX_LINE).read_line(&mut line).ok()?;
    (read > 0 && line.ends_with('\n')).then_some(line)
}

pub struct SessionService {
    events: Option<mpsc::SyncSender<Value>>,
    actions: mpsc::Receiver<SessionAction>,
    child: Child,
}

impl SessionService {
    /// Whether the service still listens. One that fell too far behind has a
    /// gap in what it saw, so it counts as gone.
    pub fn send(&mut self, event: Value) -> bool {
        let sent = self
            .events
            .as_ref()
            .is_some_and(|events| events.try_send(event).is_ok());
        if !sent {
            self.events = None;
        }
        sent
    }

    pub fn actions(&self) -> impl Iterator<Item = SessionAction> + '_ {
        self.actions.try_iter()
    }
}

impl Drop for SessionService {
    fn drop(&mut self) {
        // The end of its input tells the service to finish by itself.
        self.events = None;
        let end = Instant::now() + FAREWELL;
        while Instant::now() < end {
            if matches!(self.child.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        #[cfg(unix)]
        // SAFETY: the unreaped child leads this process group.
        unsafe {
            libc::kill(-(self.child.id() as i32), libc::SIGKILL);
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The extension's side of the protocol.
pub(crate) fn serve(extension: Arc<dyn Extension>) -> Result<()> {
    let (heard, events) = tokio::sync::mpsc::unbounded_channel();
    let (actions, mut said) = tokio::sync::mpsc::unbounded_channel::<SessionAction>();
    std::thread::spawn(move || {
        let mut input = BufReader::new(std::io::stdin());
        while let Some(line) = read_line(&mut input) {
            if let Ok(event) = serde_json::from_str(&line)
                && heard.send(event).is_err()
            {
                break;
            }
        }
    });
    let writer = std::thread::spawn(move || {
        while let Some(action) = said.blocking_recv() {
            let Ok(line) = serde_json::to_string(&action) else {
                continue;
            };
            let mut output = std::io::stdout().lock();
            if writeln!(output, "{line}")
                .and_then(|()| output.flush())
                .is_err()
            {
                break;
            }
        }
    });
    let result = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(extension.session_service(SessionServiceHost { events, actions }));
    let _ = writer.join();
    result.map_err(Error::Config)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use serde_json::json;
    use std::os::unix::fs::PermissionsExt;

    fn start(script: &str) -> (tempfile::TempDir, SessionService) {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("extension");
        std::fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        let command = SessionServiceCommand {
            extension: "test".into(),
            path,
            flags: None,
        };
        let service = command.start().unwrap();
        (root, service)
    }

    fn wait<T>(mut ready: impl FnMut() -> Option<T>) -> T {
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(value) = ready() {
                return value;
            }
            assert!(Instant::now() < end, "timed out");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn events_go_in_and_known_actions_come_out() {
        let (_root, mut service) = start(
            r#"[ "$1" = --pi-rs-extension-session-v1 ] || exit 1
read event
echo '{"type":"from_the_future"}'
echo 'not json'
printf '{"type":"send_user_message","id":1,"content":%s}\n' "$event"
cat >/dev/null"#,
        );
        assert!(service.send(json!("hello")));
        let action = wait(|| service.actions().next());
        assert_eq!(
            action,
            SessionAction::SendUserMessage {
                id: json!(1),
                content: "hello".into()
            }
        );
    }

    #[test]
    fn a_service_that_ended_is_noticed_and_one_that_hangs_is_killed() {
        let (_root, mut ended) = start("exit 0");
        wait(|| (!ended.send(json!({}))).then_some(()));
        let (_root, hangs) = start("trap '' TERM; while :; do sleep 1; done");
        let started = Instant::now();
        drop(hangs);
        assert!(started.elapsed() < Duration::from_secs(10));
    }
}
