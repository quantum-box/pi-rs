//! Remote needs Unix sockets; elsewhere it stays off.
use pi_rs::{Error, Result};

#[derive(clap::Subcommand, Clone, Debug)]
pub(crate) enum RemoteCommand {
    /// Not available on this system.
    Status,
}

pub(crate) fn enabled(_: &super::Cli) -> bool {
    false
}

pub(crate) async fn run(_: RemoteCommand) -> Result<()> {
    Err(Error::Config("remote is not available on this system yet".into()))
}

pub(crate) mod terminal {
    use std::path::Path;
    use std::sync::mpsc;

    use pi_rs::Result;
    use serde_json::Value;

    #[allow(dead_code)]
    pub(crate) enum Asked {
        Prompt { id: Value, text: String },
        Abort,
        Answer { dialog: Value, allowed: bool },
        Models { id: Value },
        Model { id: Value, provider: String, model: String },
    }

    #[allow(dead_code)]
    pub(crate) struct Current<'a> {
        pub session: &'a Path,
        pub provider: &'a str,
        pub model: &'a str,
        pub running: bool,
    }

    pub(crate) struct Terminal;

    impl Terminal {
        pub fn start() -> Self {
            Self
        }
        pub fn poll(&mut self, _: &Current<'_>) -> Vec<Asked> {
            Vec::new()
        }
        pub fn phones(&self) -> u64 {
            0
        }
        pub fn observe(&self, _: &Value) {}
        pub fn answered(&self, _: &Value, _: bool) {}
        pub fn reply(&self, _: &Value, _: std::result::Result<Value, String>) {}
        pub fn replies(&self) -> mpsc::Sender<Value> {
            mpsc::channel().0
        }
    }

    pub(crate) fn registered() -> bool {
        false
    }
    pub(crate) fn claim(_: &Path) -> Result<()> {
        Ok(())
    }
    pub(crate) fn is_permission(_: &Value) -> bool {
        false
    }
    pub(crate) fn readable(value: &Value) -> Value {
        value.clone()
    }
}
