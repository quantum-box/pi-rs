//! Beside an open terminal session: report what its worker does to the hub and
//! carry out what the phone asks, so one process advances the session.
use std::io::Write;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

use pi_rs_core::{Error, Result, SessionAction, SessionServiceHost, UiResponse};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc::UnboundedSender;
use tokio::time::Instant;

use crate::hooks::NO;
use crate::store;

/// Whether a paired phone exists. Without one, remote does nothing.
pub(crate) fn paired() -> bool {
    store::load(&store::directory())
        .ok()
        .flatten()
        .is_some_and(|host| !host.clients.is_empty())
}

fn connect(directory: &Path) -> Option<UnixStream> {
    UnixStream::connect(crate::hub::socket(directory)).ok()
}

fn release(version: &str) -> Vec<u64> {
    version
        .split(['.', '-', '+'])
        .map_while(|part| part.parse().ok())
        .collect()
}

/// Start the background process unless it runs, and connect to it. An idle
/// one from an older release makes way.
pub(crate) fn reach(directory: &Path) -> Result<UnixStream> {
    let older = crate::cli::exchange(&json!({"type":"status"}))
        .ok()
        .flatten()
        .is_some_and(|answer| {
            release(answer["version"].as_str().unwrap_or_default())
                < release(env!("CARGO_PKG_VERSION"))
        });
    let replaced = older
        && crate::cli::exchange(&json!({"type":"replace"}))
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
        .arg("serve")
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
    Err(Error::Config(
        "the remote background process did not start".into(),
    ))
}

pub(crate) fn say(stream: &mut UnixStream, value: &Value) -> Result<()> {
    stream.write_all(format!("{value}\n").as_bytes())?;
    Ok(())
}

/// How long before the hub is looked for, or offered the session, again.
const AGAIN: Duration = Duration::from_secs(3);

struct Hub {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write: OwnedWriteHalf,
}

/// The terminal's session, kept current also while there is no hub.
#[derive(Default)]
struct Beside {
    path: Option<PathBuf>,
    pi: Value,
    provider: Value,
    model: Value,
    running: bool,
    /// The hub was given the session.
    offered: bool,
    /// How each open question of this extension says yes.
    dialogs: std::collections::HashMap<String, String>,
}

pub(crate) async fn run(host: SessionServiceHost) {
    let SessionServiceHost {
        mut events,
        actions,
    } = host;
    let mut beside = Beside::default();
    let mut hub: Option<Hub> = None;
    let mut next = Instant::now();
    loop {
        let quiet = !beside.offered;
        tokio::select! {
            // What the terminal said before the hub reads the session file is
            // in that file already.
            biased;
            event = events.recv() => {
                let Some(event) = event else { return };
                if let Some(value) = beside.heard(&event)
                    && let Some(open) = &mut hub
                    && !open.say(&value).await
                {
                    hub = None;
                }
            }
            line = Hub::next(&mut hub), if hub.is_some() => match line {
                Some(value) if value["type"] == "unavailable" => {
                    // Something else still holds the session.
                    beside.offered = false;
                    next = Instant::now() + AGAIN;
                }
                Some(value) => beside.asked(&value, &actions),
                None => hub = None,
            },
            () = tokio::time::sleep_until(next), if quiet || hub.is_none() => {
                next = Instant::now() + Duration::from_millis(300);
                if hub.is_none() {
                    hub = Hub::reach().await;
                    if hub.is_none() {
                        next = Instant::now() + AGAIN;
                    }
                } else if let (Some(offer), Some(open)) = (beside.offer(), &mut hub) {
                    beside.offered = open.say(&offer).await;
                    if !beside.offered {
                        hub = None;
                    }
                }
            }
        }
        if hub.is_none() && beside.offered {
            beside.offered = false;
            let _ = actions.send(SessionAction::SetStatus { text: None });
        }
    }
}

impl Hub {
    async fn reach() -> Option<Self> {
        let stream = tokio::task::spawn_blocking(|| {
            paired().then(|| reach(&store::directory()).ok()).flatten()
        })
        .await
        .ok()??;
        stream.set_nonblocking(true).ok()?;
        let (read, write) = tokio::net::UnixStream::from_std(stream).ok()?.into_split();
        Some(Self {
            lines: BufReader::new(read).lines(),
            write,
        })
    }

    async fn say(&mut self, value: &Value) -> bool {
        self.write
            .write_all(format!("{value}\n").as_bytes())
            .await
            .is_ok()
    }

    async fn next(hub: &mut Option<Self>) -> Option<Value> {
        let line = hub.as_mut()?.lines.next_line().await.ok()??;
        Some(serde_json::from_str(&line).unwrap_or_default())
    }
}

impl Beside {
    /// A new session has no file until its first message.
    fn offer(&self) -> Option<Value> {
        let path = self.path.as_ref().filter(|path| path.is_file())?;
        Some(json!({
            "type":"open","path":path,"running":self.running,"pi":self.pi,
            "provider":self.provider,"model":self.model
        }))
    }

    /// What the hub should hear of a terminal's event.
    fn heard(&mut self, event: &Value) -> Option<Value> {
        let kind = event["type"].as_str()?;
        let said = match kind {
            "session_opened" => {
                self.path = event["path"].as_str().map(PathBuf::from);
                self.pi = event["executable"].clone();
                self.provider = event["provider"].clone();
                self.model = event["model"].clone();
                self.running = event["running"] == true;
                return None;
            }
            "model_changed" => {
                self.provider = event["provider"].clone();
                self.model = event["model"].clone();
                json!({"type":"model","provider":self.provider,"id":self.model})
            }
            "action_result" => json!({
                "type":"reply","id":event["id"],"result":event["result"],"error":event["error"]
            }),
            "dialog_answered" => {
                let yes = self.dialogs.remove(event["id"].as_str()?)?;
                json!({"type":"answered","dialog":event["id"],"allowed":event["value"] == yes.as_str()})
            }
            "extension_ui_request" => {
                // The hub knows which titles its hooks announced.
                let options = event["options"].as_array()?;
                if event["method"] != "select" || options.first()? != NO {
                    return None;
                }
                self.dialogs.insert(
                    event["id"].as_str()?.into(),
                    options.get(1)?.as_str()?.into(),
                );
                json!({"type":"event","value":event})
            }
            "agent_started"
            | "agent_settled"
            | "extension_ui_cancelled"
            | "record"
            | "text_delta"
            | "text_item_delta"
            | "error" => {
                match kind {
                    "agent_started" => self.running = true,
                    "agent_settled" => {
                        self.running = false;
                        self.dialogs.clear();
                    }
                    _ => {}
                }
                json!({"type":"event","value":event})
            }
            _ => return None,
        };
        self.offered.then_some(said)
    }

    /// Carry out what the hub asks. Unknown requests are ignored.
    fn asked(&mut self, value: &Value, actions: &UnboundedSender<SessionAction>) {
        let text = |key: &str| value[key].as_str().map(str::to_owned);
        let id = value["id"].clone();
        let action = match value["type"].as_str() {
            Some("prompt") => {
                text("text").map(|content| SessionAction::SendUserMessage { id, content })
            }
            Some("abort") => Some(SessionAction::Abort),
            Some("answer") => value["dialog"]
                .as_str()
                .and_then(|dialog| self.dialogs.remove(dialog))
                .map(|yes| SessionAction::AnswerDialog {
                    dialog: value["dialog"].clone(),
                    value: UiResponse::Text(if value["allowed"] == true {
                        yes
                    } else {
                        NO.into()
                    }),
                }),
            Some("models") => Some(SessionAction::ListModels { id }),
            Some("model") => text("provider")
                .zip(text("model"))
                .map(|(provider, model)| SessionAction::SetModel {
                    id,
                    provider,
                    model,
                }),
            Some("phones") => Some(SessionAction::SetStatus {
                text: (value["count"].as_u64() > Some(0)).then(|| "phone connected".into()),
            }),
            _ => None,
        };
        if let Some(action) = action {
            let _ = actions.send(action);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asked(beside: &mut Beside, value: Value) -> Option<SessionAction> {
        let (sender, mut actions) = tokio::sync::mpsc::unbounded_channel();
        beside.asked(&value, &sender);
        actions.try_recv().ok()
    }

    #[test]
    fn only_a_newer_release_replaces_the_background_process() {
        assert!(release("0.9.10") < release("0.10.0"));
        assert!(release("1.2.3") >= release("1.2.3"));
        assert!(release("1.2.3-dev") >= release("1.2.3"));
    }

    #[test]
    fn unknown_requests_are_ignored() {
        for value in [
            json!({}),
            json!({"type":"rm"}),
            json!({"type":"prompt"}),
            json!({"type":"model","provider":"a"}),
            json!({"type":"answer","dialog":"never asked","allowed":true}),
        ] {
            assert_eq!(asked(&mut Beside::default(), value), None);
        }
    }

    #[test]
    fn the_phone_answers_a_question_once_and_only_its_own_kind() {
        let mut beside = Beside {
            offered: true,
            ..Beside::default()
        };
        let foreign = json!({"type":"extension_ui_request","id":"x","method":"select",
            "title":"Deploy?","options":["Yes","No"]});
        assert_eq!(beside.heard(&foreign), None);
        let own = json!({"type":"extension_ui_request","id":"d","method":"select",
            "title":"t","options":["No","Yes"]});
        assert!(beside.heard(&own).is_some());
        let yes = json!({"type":"answer","dialog":"d","allowed":true});
        assert_eq!(
            asked(&mut beside, yes.clone()),
            Some(SessionAction::AnswerDialog {
                dialog: json!("d"),
                value: UiResponse::Text("Yes".into())
            })
        );
        assert_eq!(asked(&mut beside, yes), None);
    }

    #[test]
    fn nothing_is_reported_before_the_hub_has_the_session() {
        let mut beside = Beside::default();
        assert_eq!(beside.heard(&json!({"type":"agent_started"})), None);
        assert!(beside.running && beside.offer().is_none());
        beside.offered = true;
        assert!(beside.heard(&json!({"type":"agent_settled"})).is_some());
        assert!(!beside.running);
    }
}
