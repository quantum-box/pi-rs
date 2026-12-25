//! `pi`'s models and resources over stdio, one process per request.
//!
//! A companion such as `pi-rs-durable` runs `pi --internal-model-bridge` so it
//! can use every provider, credential, setting, skill and prompt template of
//! `pi` without linking the CLI. The companion writes one request line, reads
//! reply lines until `complete`, `info`, `prepared` or `error`, and kills the
//! process to cancel.
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use pi_rs::{
    Error, Model, ModelEvent, ModelMetadata, ModelRequest, ModelStream, Result, ToolCall,
    ToolCallDelta, ToolSpec, Usage,
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdout, Command};
use uuid::Uuid;

/// The flag that turns `pi` into the serving side.
pub const FLAG: &str = "--internal-model-bridge";
const STDERR_LIMIT: u64 = 8 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase")]
pub enum Request {
    Info,
    /// The system prompt `pi` would send with these tools.
    Prompt {
        tools: Vec<ToolSpec>,
    },
    /// The message `pi` would send for this command line: `@file` parts are
    /// read, and skill and prompt template commands are expanded.
    Input {
        parts: Vec<String>,
    },
    /// The configured MCP servers, as a JSON object of name to configuration.
    McpServers,
    Stream {
        /// Request and session identities, which some providers use for caching.
        #[serde(default)]
        identity: Option<(Uuid, Uuid)>,
        request: Box<ModelRequest>,
    },
}

/// What `pi` resolved from its flags, settings and credentials.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Info {
    pub provider: String,
    pub model: String,
    pub context_window: Option<u32>,
    pub max_output_tokens: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum Reply {
    Info(Info),
    Prepared {
        text: String,
    },
    Text {
        text: String,
    },
    Reasoning {
        text: String,
    },
    ToolCallDelta {
        delta: ToolCallDelta,
    },
    Metadata {
        metadata: Box<ModelMetadata>,
    },
    Complete {
        calls: Vec<ToolCall>,
        usage: Option<Usage>,
    },
    Error {
        retryable: bool,
        message: String,
    },
}

impl Reply {
    fn failure(error: &Error) -> Self {
        let (retryable, message) = match error {
            Error::RetryableModel(message) => (true, message.clone()),
            Error::Model(message) => (false, message.clone()),
            other => (false, other.to_string()),
        };
        Self::Error { retryable, message }
    }
}

async fn send(output: &mut (impl AsyncWrite + Unpin), reply: &Reply) -> Result<()> {
    let mut line = serde_json::to_vec(reply)?;
    line.push(b'\n');
    output.write_all(&line).await?;
    output.flush().await?;
    Ok(())
}

/// Answer a `prompt`, `input` or `mcpServers` request.
pub async fn answer(text: Result<String>, output: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
    let reply = match text {
        Ok(text) => Reply::Prepared { text },
        Err(error) => Reply::failure(&error),
    };
    send(output, &reply).await
}

/// Answer an `info` or `stream` request with `model`, which `info` describes.
pub async fn serve(
    model: &dyn Model,
    mut info: Info,
    request: Request,
    output: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    use futures_util::StreamExt;
    let request = match request {
        Request::Info => {
            info.context_window = model
                .context_window(&info.model)
                .await
                .or(info.context_window);
            return send(output, &Reply::Info(info)).await;
        }
        Request::Stream { identity, request } => {
            let mut request = *request;
            request.model = info.model;
            (identity, request)
        }
        Request::Prompt { .. } | Request::Input { .. } | Request::McpServers => {
            return Err(Error::Config("request needs no model".into()));
        }
    };
    let (identity, request) = request;
    let stream = match identity {
        Some((id, session)) => model.stream_in_session(id, session, request).await,
        None => model.stream(request).await,
    };
    let mut events = match stream {
        Ok(events) => events,
        Err(error) => return send(output, &Reply::failure(&error)).await,
    };
    while let Some(event) = events.next().await {
        let reply = match event {
            Ok(ModelEvent::Text(text)) => Reply::Text { text },
            Ok(ModelEvent::Reasoning(text)) => Reply::Reasoning { text },
            Ok(ModelEvent::ToolCallDelta(delta)) => Reply::ToolCallDelta { delta },
            Ok(ModelEvent::Metadata(metadata)) => Reply::Metadata {
                metadata: Box::new(metadata),
            },
            Ok(ModelEvent::Complete { calls, usage }) => Reply::Complete { calls, usage },
            Err(error) => return send(output, &Reply::failure(&error)).await,
        };
        send(output, &reply).await?;
    }
    Ok(())
}

/// The companion's side: a [`Model`] that asks `program` for every request.
pub struct BridgeModel {
    program: PathBuf,
    arguments: Vec<OsString>,
    context_window: Option<u32>,
}

/// A running serving process. Dropping it kills the process, which is how a
/// request is cancelled.
struct Server {
    child: Child,
    lines: tokio::io::Lines<BufReader<ChildStdout>>,
    stderr: Option<tokio::task::JoinHandle<String>>,
}

impl Server {
    /// The next reply, ignoring any other output.
    async fn next(&mut self) -> Result<Option<Reply>> {
        while let Some(line) = self.lines.next_line().await? {
            if let Ok(reply) = serde_json::from_str(&line) {
                return Ok(Some(reply));
            }
        }
        Ok(None)
    }

    /// Let an answered process exit by itself, so it can finish saving
    /// refreshed credentials.
    async fn finish(&mut self) {
        let _ = tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await;
    }

    /// What the process printed before it closed stdout without an answer.
    async fn diagnostic(&mut self) -> String {
        let text = match self.stderr.take() {
            Some(stderr) => stderr.await.unwrap_or_default(),
            None => String::new(),
        };
        let text = text.trim();
        let text = text.strip_prefix("Error: ").unwrap_or(text);
        match text.strip_prefix("configuration: ").unwrap_or(text) {
            "" => "the model process exited without an answer".into(),
            text => text.to_owned(),
        }
    }
}

impl BridgeModel {
    /// `arguments` select the model, for example `--provider` and `--model`.
    pub fn new(program: PathBuf, arguments: Vec<OsString>) -> Self {
        Self {
            program,
            arguments,
            context_window: None,
        }
    }

    async fn start(&self, request: &Request, extra: &[OsString]) -> Result<Server> {
        // Only the system prompt reads AGENTS.md and CLAUDE.md.
        let context = matches!(request, Request::Prompt { .. });
        let mut child = Command::new(&self.program)
            .args(&self.arguments)
            .args(extra)
            .args([FLAG, "--no-session", "--no-tools"])
            .args((!context).then_some("--no-context-files"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| {
                Error::Config(format!(
                    "could not start {}: {error}",
                    self.program.display()
                ))
            })?;
        let mut stderr = child.stderr.take().expect("piped stderr");
        let stderr = tokio::spawn(async move {
            let mut captured = Vec::new();
            let _ = (&mut stderr)
                .take(STDERR_LIMIT)
                .read_to_end(&mut captured)
                .await;
            let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
            String::from_utf8_lossy(&captured).into_owned()
        });
        let mut line = serde_json::to_vec(request)?;
        line.push(b'\n');
        let mut stdin = child.stdin.take().expect("piped stdin");
        // A process that fails at startup closes the pipe; its stderr says why.
        let _ = stdin.write_all(&line).await;
        drop(stdin);
        let lines = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
        Ok(Server {
            child,
            lines,
            stderr: Some(stderr),
        })
    }

    /// The context window [`Self::info`] reported for these arguments.
    pub fn with_context_window(mut self, window: Option<u32>) -> Self {
        self.context_window = window;
        self
    }

    /// Ask for a `prompt`, `input` or `mcpServers` answer. `extra` holds more `pi` flags
    /// for this request.
    pub async fn prepare(&self, request: &Request, extra: &[OsString]) -> Result<String> {
        let mut server = self.start(request, extra).await?;
        match server.next().await? {
            Some(Reply::Prepared { text }) => {
                server.finish().await;
                Ok(text)
            }
            Some(Reply::Error { message, .. }) => Err(Error::Config(message)),
            _ => Err(Error::Config(server.diagnostic().await)),
        }
    }

    /// Ask what the arguments resolve to.
    pub async fn info(&self) -> Result<Info> {
        let mut server = self.start(&Request::Info, &[]).await?;
        match server.next().await? {
            Some(Reply::Info(info)) => {
                server.finish().await;
                Ok(info)
            }
            Some(Reply::Error { message, .. }) => Err(Error::Config(message)),
            _ => Err(Error::Config(server.diagnostic().await)),
        }
    }
}

#[async_trait::async_trait]
impl Model for BridgeModel {
    async fn context_window(&self, _model: &str) -> Option<u32> {
        self.context_window
    }

    async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
        self.events(None, request).await
    }

    async fn stream_in_session(
        &self,
        request_id: Uuid,
        session_id: Uuid,
        request: ModelRequest,
    ) -> Result<ModelStream> {
        self.events(Some((request_id, session_id)), request).await
    }
}

impl BridgeModel {
    async fn events(
        &self,
        identity: Option<(Uuid, Uuid)>,
        request: ModelRequest,
    ) -> Result<ModelStream> {
        let request = Request::Stream {
            identity,
            request: Box::new(request),
        };
        let server = self.start(&request, &[]).await?;
        Ok(Box::pin(futures_util::stream::try_unfold(
            Some(server),
            |server| async move {
                let Some(mut server) = server else {
                    return Ok(None);
                };
                let event = match server.next().await? {
                    Some(Reply::Text { text }) => ModelEvent::Text(text),
                    Some(Reply::Reasoning { text }) => ModelEvent::Reasoning(text),
                    Some(Reply::ToolCallDelta { delta }) => ModelEvent::ToolCallDelta(delta),
                    Some(Reply::Metadata { metadata }) => ModelEvent::Metadata(*metadata),
                    Some(Reply::Complete { calls, usage }) => {
                        server.finish().await;
                        return Ok(Some((ModelEvent::Complete { calls, usage }, None)));
                    }
                    Some(Reply::Error {
                        retryable: true,
                        message,
                    }) => return Err(Error::RetryableModel(message)),
                    Some(Reply::Error { message, .. }) => return Err(Error::Model(message)),
                    Some(Reply::Info(_) | Reply::Prepared { .. }) => {
                        return Err(Error::Model("unexpected model process reply".into()));
                    }
                    None => return Err(Error::Model(server.diagnostic().await)),
                };
                Ok(Some((event, Some(server))))
            },
        )))
    }
}
