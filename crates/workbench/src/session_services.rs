//! Extensions that run beside the open terminal session. The terminal shows
//! them what its worker reports and carries out what they ask.
use std::path::{Path, PathBuf};
use std::sync::mpsc;

use pi_rs::SessionAction;
use pi_rs_extensions::{SessionService, SessionServiceCommand};
use serde_json::{Value, json};

pub(crate) struct Current<'a> {
    pub session: &'a Path,
    pub provider: &'a str,
    pub model: &'a str,
    pub running: bool,
}

struct Running {
    extension: String,
    service: SessionService,
    alive: bool,
}

/// Answers prepared away from the terminal's loop: extension, event.
pub(crate) type Replies = mpsc::Sender<(String, Value)>;

pub(crate) struct SessionServices {
    commands: Vec<SessionServiceCommand>,
    running: Vec<Running>,
    session: Option<PathBuf>,
    model: (String, String),
    replies: Replies,
    replied: mpsc::Receiver<(String, Value)>,
    warnings: Vec<String>,
}

impl SessionServices {
    pub fn new() -> Self {
        let (replies, replied) = mpsc::channel();
        Self {
            commands: Vec::new(),
            running: Vec::new(),
            session: None,
            model: Default::default(),
            replies,
            replied,
            warnings: Vec::new(),
        }
    }

    /// Show a worker's event to every service.
    pub fn observe(&mut self, value: &Value) {
        if value["type"] == "backend_ready"
            && let Ok(commands) =
                serde_json::from_value::<Vec<SessionServiceCommand>>(value["session_services"].clone())
            && commands != self.commands
        {
            self.stop();
            self.commands = commands;
        }
        self.send_all(value);
    }

    fn send_all(&mut self, value: &Value) {
        for running in &mut self.running {
            if running.alive && !running.service.send(value.clone()) {
                running.alive = false;
                self.warnings
                    .push(format!("extension {} stopped running beside this session", running.extension));
            }
        }
    }

    fn stop(&mut self) {
        self.session = None;
        let running = std::mem::take(&mut self.running);
        if !running.is_empty() {
            // Ending one can take a moment that the screen must not wait for.
            std::thread::spawn(move || drop(running));
        }
    }

    /// Follow the terminal's current session and collect requests.
    pub fn poll(&mut self, current: &Current<'_>) -> Vec<(String, SessionAction)> {
        let model = (current.provider.to_owned(), current.model.to_owned());
        if self.session.as_deref() != Some(current.session) && !self.commands.is_empty() {
            self.stop();
            self.session = Some(current.session.into());
            for command in &self.commands {
                match command.start() {
                    Ok(service) => self.running.push(Running {
                        extension: command.extension.clone(),
                        service,
                        alive: true,
                    }),
                    Err(error) => self
                        .warnings
                        .push(format!("extension {} did not start: {error}", command.extension)),
                }
            }
            self.model = model;
            self.send_all(&json!({
                "type":"session_opened","path":current.session,"running":current.running,
                "executable":std::env::current_exe().ok(),
                "provider":current.provider,"model":current.model
            }));
        } else if self.model != model {
            self.send_all(&json!({"type":"model_changed","provider":model.0,"model":model.1}));
            self.model = model;
        }
        while let Ok((extension, value)) = self.replied.try_recv() {
            self.reply_to(&extension, value);
        }
        self.running
            .iter()
            .flat_map(|running| {
                running
                    .service
                    .actions()
                    .map(|action| (running.extension.clone(), action))
            })
            .collect()
    }

    fn reply_to(&mut self, extension: &str, value: Value) {
        for running in &mut self.running {
            if running.extension == extension && running.alive {
                running.alive = running.service.send(value.clone());
            }
        }
    }

    pub fn reply(&mut self, extension: &str, id: &Value, result: Result<Value, String>) {
        self.reply_to(extension, action_result(id, result));
    }

    pub fn replies(&self) -> Replies {
        self.replies.clone()
    }

    pub fn take_warnings(&mut self) -> Vec<String> {
        std::mem::take(&mut self.warnings)
    }
}

pub(crate) fn action_result(id: &Value, result: Result<Value, String>) -> Value {
    match result {
        Ok(result) => json!({"type":"action_result","id":id,"result":result}),
        Err(error) => json!({"type":"action_result","id":id,"error":error}),
    }
}
