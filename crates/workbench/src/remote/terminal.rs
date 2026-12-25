//! The interactive terminal's side of remote: it reports what its worker does
//! and carries out what the phone asks, so one process advances the session.
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use pi_rs::{Error, Result};
use serde_json::{Value, json};

use super::store;

/// What the hub asks of the terminal.
pub(crate) enum Asked {
    Prompt { id: Value, text: String },
    Abort,
    Answer { dialog: Value, allowed: bool },
    Models { id: Value },
    Model { id: Value, provider: String, model: String },
}

enum Line {
    Connected,
    Lost,
    Said(Value),
}

pub(crate) struct Terminal {
    say: mpsc::Sender<Value>,
    lines: mpsc::Receiver<Line>,
    connected: bool,
    opened: Option<PathBuf>,
    model: Option<(String, String)>,
    checked: Option<Instant>,
    phones: u64,
}

pub(crate) struct Current<'a> {
    pub session: &'a Path,
    pub provider: &'a str,
    pub model: &'a str,
    pub running: bool,
}

/// Whether a paired phone exists. Without one, remote does nothing.
pub(crate) fn paired() -> bool {
    store::load(&store::directory())
        .ok()
        .flatten()
        .is_some_and(|host| !host.clients.is_empty())
}

/// Whether a phone was ever paired, so that unfinished input may be its.
pub(crate) fn registered() -> bool {
    !matches!(store::load(&store::directory()), Ok(None))
}

fn connect(directory: &Path) -> Option<UnixStream> {
    UnixStream::connect(super::hub::socket(directory)).ok()
}

fn release(version: &str) -> Vec<u64> {
    version
        .split(['.', '-', '+'])
        .map_while(|part| part.parse().ok())
        .collect()
}

/// Start the background process unless it runs, and connect to it. An idle
/// one from an older release makes way.
pub(super) fn reach(directory: &Path) -> Result<UnixStream> {
    let older = super::exchange(&json!({"type":"status"}))
        .ok()
        .flatten()
        .is_some_and(|answer| {
            release(answer["version"].as_str().unwrap_or_default())
                < release(env!("CARGO_PKG_VERSION"))
        });
    let replaced = older
        && super::exchange(&json!({"type":"replace"}))
            .ok()
            .flatten()
            .is_some_and(|answer| answer["ok"] == true);
    if !replaced && let Some(stream) = connect(directory) {
        return Ok(stream);
    }
    store::prepare(directory)?;
    use std::os::unix::process::CommandExt;
    let mut command = std::process::Command::new(std::env::current_exe()?);
    command
        .args(["remote", "serve"])
        .current_dir(directory)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        // It outlives this terminal and its Ctrl-C.
        .process_group(0);
    let mut child = command.spawn()?;
    std::thread::spawn(move || {
        let _ = child.wait();
    });
    for _ in 0..50 {
        std::thread::sleep(Duration::from_millis(100));
        if let Some(stream) = connect(directory) {
            return Ok(stream);
        }
    }
    Err(Error::Config("the remote background process did not start".into()))
}

pub(super) fn say(stream: &mut UnixStream, value: &Value) -> Result<()> {
    stream.write_all(format!("{value}\n").as_bytes())?;
    Ok(())
}

/// Wait until the background process has let go of this session file. Does
/// nothing when it is not running.
pub(crate) fn claim(session: &Path) -> Result<()> {
    let Some(mut stream) = connect(&store::directory()) else {
        return Ok(());
    };
    stream.set_read_timeout(Some(Duration::from_secs(20)))?;
    say(&mut stream, &json!({"type":"claim","path":session}))?;
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line)?;
    match serde_json::from_str::<Value>(&line) {
        Ok(value) if value["ok"] == false => Err(Error::Config(
            "this session is running for your phone; wait for it or stop it there".into(),
        )),
        _ => Ok(()),
    }
}

impl Terminal {
    pub fn start() -> Self {
        let (say, said) = mpsc::channel::<Value>();
        let (heard, lines) = mpsc::channel();
        std::thread::spawn(move || {
            let directory = store::directory();
            loop {
                if paired()
                    && let Ok(stream) = reach(&directory)
                    && let Ok(read) = stream.try_clone()
                {
                    // Nothing said before a connection belongs to it.
                    while said.try_recv().is_ok() {}
                    if heard.send(Line::Connected).is_err() {
                        return;
                    }
                    let incoming = heard.clone();
                    let reader = std::thread::spawn(move || {
                        for line in BufReader::new(read).lines() {
                            let Ok(line) = line else { break };
                            if let Ok(value) = serde_json::from_str(&line)
                                && incoming.send(Line::Said(value)).is_err()
                            {
                                break;
                            }
                        }
                    });
                    let mut stream = stream;
                    loop {
                        match said.recv_timeout(Duration::from_millis(500)) {
                            Ok(value) => {
                                if self::say(&mut stream, &value).is_err() {
                                    break;
                                }
                            }
                            Err(mpsc::RecvTimeoutError::Timeout) if reader.is_finished() => break,
                            Err(mpsc::RecvTimeoutError::Timeout) => {}
                            // The terminal closed.
                            Err(mpsc::RecvTimeoutError::Disconnected) => return,
                        }
                    }
                }
                if heard.send(Line::Lost).is_err() {
                    return;
                }
                std::thread::sleep(Duration::from_secs(5));
            }
        });
        Self {
            say,
            lines,
            connected: false,
            opened: None,
            model: None,
            checked: None,
            phones: 0,
        }
    }

    /// How many phones are connected now.
    pub fn phones(&self) -> u64 {
        self.phones
    }

    fn send(&self, value: Value) {
        if self.connected {
            let _ = self.say.send(value);
        }
    }

    /// Follow the terminal's current session and collect requests.
    pub fn poll(&mut self, current: &Current<'_>) -> Vec<Asked> {
        let mut asked = Vec::new();
        while let Ok(line) = self.lines.try_recv() {
            match line {
                Line::Connected => {
                    self.connected = true;
                    self.opened = None;
                }
                Line::Lost => {
                    self.connected = false;
                    self.phones = 0;
                }
                Line::Said(value) if value["type"] == "phones" => {
                    self.phones = value["count"].as_u64().unwrap_or(0);
                }
                // Something else still holds the session. Offer it again soon.
                Line::Said(value) if value["type"] == "unavailable" => {
                    self.opened = None;
                    self.checked = Some(Instant::now() + Duration::from_secs(3));
                }
                Line::Said(value) => asked.extend(read(&value)),
            }
        }
        if self.connected && self.opened.as_deref() != Some(current.session) {
            // A new session has no file until its first message.
            let due = self
                .checked
                .is_none_or(|checked| checked.elapsed() > Duration::from_millis(300));
            if due {
                self.checked = Some(Instant::now());
                if self.opened.take().is_some() {
                    self.send(json!({"type":"leave"}));
                }
                if current.session.is_file() {
                    self.send(json!({
                        "type":"open","path":current.session,"running":current.running,"provider":current.provider,"model":current.model
                    }));
                    self.opened = Some(current.session.into());
                    self.model = Some((current.provider.into(), current.model.into()));
                }
            }
        }
        let model = (current.provider.to_owned(), current.model.to_owned());
        if self.opened.is_some() && self.model.as_ref() != Some(&model) {
            self.send(json!({"type":"model","provider":model.0,"id":model.1}));
            self.model = Some(model);
        }
        asked
    }

    /// Report a worker event the phone can show.
    pub fn observe(&self, value: &Value) {
        let shown = match value["type"].as_str() {
            Some(
                "record" | "text_delta" | "text_item_delta" | "agent_started" | "agent_settled"
                | "error" | "extension_ui_cancelled",
            ) => true,
            Some("extension_ui_request") => is_permission(value),
            _ => false,
        };
        if shown && self.opened.is_some() {
            self.send(json!({"type":"event","value":value}));
        }
    }

    /// The person at the Mac answered first.
    pub fn answered(&self, dialog: &Value, allowed: bool) {
        self.send(json!({"type":"answered","dialog":dialog,"allowed":allowed}));
    }

    pub fn reply(&self, id: &Value, result: std::result::Result<Value, String>) {
        self.send(match result {
            Ok(result) => json!({"type":"reply","id":id,"result":result}),
            Err(error) => json!({"type":"reply","id":id,"error":error}),
        });
    }

    /// For answers that a thread prepares.
    pub fn replies(&self) -> mpsc::Sender<Value> {
        self.say.clone()
    }
}

fn read(value: &Value) -> Option<Asked> {
    let text = |key: &str| value[key].as_str().map(str::to_owned);
    let id = value["id"].clone();
    match value["type"].as_str()? {
        "prompt" => Some(Asked::Prompt { id, text: text("text")? }),
        "abort" => Some(Asked::Abort),
        "answer" => Some(Asked::Answer {
            dialog: value["dialog"].clone(),
            allowed: value["allowed"] == true,
        }),
        "models" => Some(Asked::Models { id }),
        "model" => Some(Asked::Model {
            id,
            provider: text("provider")?,
            model: text("model")?,
        }),
        _ => None,
    }
}

pub(crate) fn is_permission(value: &Value) -> bool {
    value["method"] == "confirm" && value["title"] == crate::acp::permission::DIALOG_TITLE
}

/// The same dialog in words, for the person at the Mac.
pub(crate) fn readable(value: &Value) -> Value {
    let request = value["message"]
        .as_str()
        .and_then(|message| serde_json::from_str::<Value>(message).ok())
        .unwrap_or_default();
    let tool = request["toolName"].as_str().unwrap_or("tool");
    let call = super::transcript::describe(tool, &request["args"], |_| None);
    let mut shown = value.clone();
    shown["unprompted"] = json!(true);
    shown["title"] = json!(format!("Your phone asks to run {tool}"));
    shown["message"] = json!(match call.diff {
        Some(diff) => format!("{}\n\n{diff}", call.detail),
        None => call.detail,
    });
    shown
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_permission_dialog_reads_as_words() {
        let value = json!({
            "type":"extension_ui_request","id":"1","method":"confirm",
            "title":crate::acp::permission::DIALOG_TITLE,
            "message":json!({"toolName":"bash","args":{"command":"make test"}}).to_string()
        });
        assert!(is_permission(&value));
        let shown = readable(&value);
        assert_eq!(shown["title"], "Your phone asks to run bash");
        assert_eq!(shown["message"], "make test");
        assert!(!is_permission(&shown));
    }

    #[test]
    fn only_a_newer_release_replaces_the_background_process() {
        assert!(release("0.9.10") < release("0.10.0"));
        assert!(release("1.2.3") >= release("1.2.3"));
        assert!(release("1.2.3-dev") >= release("1.2.3"));
    }

    #[test]
    fn unknown_requests_are_ignored() {
        for value in [json!({}), json!({"type":"rm"}), json!({"type":"prompt"}), json!({"type":"model","provider":"a"})] {
            assert!(read(&value).is_none());
        }
    }
}
