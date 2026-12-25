//! One answer from the session's model, for the commands that need it. A child
//! `pi` with no tools reads the material, so nothing enters this session.
use std::sync::Mutex;

use pi_rs_core::{CancellationToken, ExtensionResult, LifecycleEvent, Message};
use pi_rs_extensions::{ExecOptions, exec_command};

use crate::Host;

/// The most recent part of a long conversation is the part that matters.
const MATERIAL_CAP: usize = 400_000;

pub(crate) struct Model {
    host: Host,
    route: Mutex<(String, String)>,
}

impl Model {
    pub(crate) fn new(host: &Host) -> Self {
        Self {
            route: Mutex::new((host.provider.clone(), host.model.clone())),
            host: host.clone(),
        }
    }

    /// Ask the model the session is switched to.
    pub(crate) fn follow(&self, event: &LifecycleEvent) {
        if let LifecycleEvent::ModelSelect { model, .. } = event
            && let (Some(provider), Some(id)) = (model["provider"].as_str(), model["id"].as_str())
        {
            *self.route.lock().expect("model route") = (provider.into(), id.into());
        }
    }

    fn arguments(&self, instructions: &str, material: &str) -> Vec<String> {
        let (provider, model) = self.route.lock().expect("model route").clone();
        let mut arguments: Vec<String> = [
            "--print",
            "--no-session",
            "--no-trust",
            "--no-tools",
            "--no-extensions",
            "--no-mcp",
            "--no-context-files",
            "--no-skills",
            "--no-prompt-templates",
        ]
        .map(str::to_owned)
        .to_vec();
        arguments.extend(["--provider".into(), provider.clone()]);
        arguments.extend(["--model".into(), model]);
        if provider == self.host.provider
            && let Some(endpoint) = &self.host.endpoint
        {
            arguments.extend(["--endpoint".into(), endpoint.clone()]);
        }
        arguments.extend(["--append-system-prompt".into(), instructions.into()]);
        arguments.push(format!("@{material}"));
        arguments.push("Follow your instructions for the attached text.".into());
        arguments
    }

    /// Dropping the returned future interrupts the child.
    pub(crate) async fn answer(
        &self,
        instructions: &str,
        material: &str,
    ) -> ExtensionResult<String> {
        let file = |text: &str| {
            tempfile::Builder::new()
                .prefix("pi-extension-")
                .suffix(".md")
                .tempfile()
                .and_then(|file| std::fs::write(file.path(), text).map(|()| file))
                .map_err(|error| format!("could not write the model input: {error}"))
        };
        let instructions = file(instructions)?;
        let material = file(tail(material, MATERIAL_CAP))?;
        let arguments = self.arguments(
            &instructions.path().to_string_lossy(),
            &material.path().to_string_lossy(),
        );
        let program = self.host.program.to_string_lossy().into_owned();
        let workspace = self.host.workspace.clone();
        let stop = CancellationToken::new();
        let _stop_on_drop = stop.clone().drop_guard();
        let run = tokio::spawn(async move {
            let _files = (instructions, material);
            let options = ExecOptions {
                cancellation: Some(stop),
                max_buffer: Some(1024 * 1024),
                interrupt: true,
                ..Default::default()
            };
            exec_command(&program, &arguments, &workspace, &options).await
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())?;
        if run.code != 0 {
            let detail = tail(run.stderr.trim(), 2000);
            return Err(format!(
                "the model request failed (exit code {}): {detail}",
                run.code
            ));
        }
        match run.stdout.trim() {
            "" => Err("the model returned no text".into()),
            answer => Ok(answer.to_owned()),
        }
    }
}

fn tail(text: &str, limit: usize) -> &str {
    let mut start = text.len().saturating_sub(limit);
    while !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
}

/// What was said and which tools were called, without their results.
pub(crate) fn transcript(conversation: &[Message]) -> String {
    let mut sections = Vec::new();
    for message in conversation {
        match message {
            Message::User { content } | Message::UserWithImages { content, .. } => {
                if !content.trim().is_empty() {
                    sections.push(format!("User: {}", content.trim()));
                }
            }
            Message::Assistant { content, calls, .. } => {
                let mut lines = Vec::new();
                if !content.trim().is_empty() {
                    lines.push(format!("Assistant: {}", content.trim()));
                }
                lines.extend(calls.iter().map(|call| {
                    format!("Tool {} was called with args {}", call.name, call.arguments)
                }));
                if !lines.is_empty() {
                    sections.push(lines.join("\n"));
                }
            }
            Message::System { .. } | Message::Tool { .. } => {}
        }
    }
    sections.join("\n\n")
}
