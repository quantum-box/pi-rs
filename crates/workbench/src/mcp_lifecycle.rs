//! Pi's initialize-first negotiation on top of rmcp's explicit lifecycle modes.
use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use rmcp::{
    RoleClient,
    model::{
        ClientJsonRpcMessage, ClientRequest, ProtocolVersion, RequestId, ServerJsonRpcMessage,
        ServerResult,
    },
    service::{ClientInitializeError, ClientLifecycleMode},
    transport::Transport,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Protocol {
    Implicit,
    Auto,
    Stateless,
}

impl Protocol {
    pub(super) fn lifecycle(self) -> ClientLifecycleMode {
        if self == Self::Stateless {
            ClientLifecycleMode::Discover {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            }
        } else {
            ClientLifecycleMode::Initialize
        }
    }
}

pub(super) const STARTUP_LIMIT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy)]
pub(super) enum Rejection {
    Stateless,
    Unknown,
}

impl Rejection {
    pub(super) fn classify(
        error: &ClientInitializeError,
        observation: &InitializeObservation,
        http_status: Option<u16>,
    ) -> Option<Self> {
        if observation.legacy_result || !matches!(http_status, None | Some(200..=299 | 400)) {
            return None;
        }
        if observation.stateless_result {
            return Some(Self::Stateless);
        }
        if http_status == Some(400)
            || (observation.invalid_result
                && matches!(error, ClientInitializeError::ExpectedInitResult(_)))
            || (observation.correlated_error
                && matches!(error, ClientInitializeError::JsonRpcError(_)))
        {
            return Some(
                if observation
                    .error_code
                    .or_else(|| http_400_error_code(error, http_status))
                    .is_some_and(|code| matches!(code, -32022..=-32020))
                {
                    Self::Stateless
                } else {
                    Self::Unknown
                },
            );
        }
        None
    }

    pub(super) fn allows_stdio_restart(self, error: &ClientInitializeError) -> bool {
        matches!(self, Self::Unknown)
            || matches!(
                error,
                ClientInitializeError::JsonRpcError(_)
                    | ClientInitializeError::ExpectedInitResult(_)
            )
            || discovery_connection_lost(error)
    }

    pub(super) fn discovery_error(
        self,
        initialize: ClientInitializeError,
        discover: ClientInitializeError,
    ) -> ClientInitializeError {
        if matches!(self, Self::Unknown) || discovery_connection_lost(&discover) {
            initialize
        } else {
            discover
        }
    }
}

fn discovery_connection_lost(error: &ClientInitializeError) -> bool {
    matches!(error, ClientInitializeError::ConnectionClosed(_))
        || matches!(error, ClientInitializeError::TransportError { error, .. }
            if error.error.downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::BrokenPipe))
}

fn http_400_error_code(error: &ClientInitializeError, status: Option<u16>) -> Option<i32> {
    use rmcp::transport::streamable_http_client::StreamableHttpError;
    let (Some(400), ClientInitializeError::TransportError { error, .. }) = (status, error) else {
        return None;
    };
    let StreamableHttpError::UnexpectedServerResponse(detail) = error
        .error
        .downcast_ref::<StreamableHttpError<reqwest_mcp::Error>>()?
    else {
        return None;
    };
    let body = detail.strip_prefix("HTTP 400 Bad Request: ")?;
    let message: serde_json::Value = serde_json::from_str(body).ok()?;
    if message["jsonrpc"] != "2.0" || !message["error"]["message"].is_string() {
        return None;
    }
    message["error"]["code"].as_i64()?.try_into().ok()
}

#[derive(Default)]
pub(super) struct InitializeObservation {
    legacy_result: bool,
    invalid_result: bool,
    correlated_error: bool,
    stateless_result: bool,
    error_code: Option<i32>,
}

// rmcp owns its transport during startup. Recover it on a failed handshake so
// stdio can try server/discover on the same process before considering a restart.
pub(super) struct InitializeTransport<T> {
    inner: Option<T>,
    returned: Arc<Mutex<Option<T>>>,
    observation: Arc<Mutex<InitializeObservation>>,
    initialize_id: Option<RequestId>,
    reserve_id: bool,
}

impl<T> InitializeTransport<T> {
    pub(super) fn new(
        transport: T,
        returned: Arc<Mutex<Option<T>>>,
        observation: Arc<Mutex<InitializeObservation>>,
        reserve_id: bool,
    ) -> Self {
        Self {
            inner: Some(transport),
            returned,
            observation,
            initialize_id: None,
            reserve_id,
        }
    }
}

impl<T> Drop for InitializeTransport<T> {
    fn drop(&mut self) {
        *self.returned.lock().expect("MCP startup transport") = self.inner.take();
    }
}

// rmcp starts a new request sequence in discovery mode. Use a distinct ID for
// the initial probe when both handshakes may use the same stdio process.
const INITIALIZE_ID: i64 = u32::MAX as i64 + 1;

impl<T: Transport<RoleClient>> Transport<RoleClient> for InitializeTransport<T> {
    type Error = T::Error;

    fn send(
        &mut self,
        mut message: ClientJsonRpcMessage,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        if let ClientJsonRpcMessage::Request(request) = &mut message
            && matches!(request.request, ClientRequest::InitializeRequest(_))
        {
            self.initialize_id = Some(request.id.clone());
            if self.reserve_id {
                request.id = RequestId::Number(INITIALIZE_ID);
            }
        }
        self.inner.as_mut().expect("MCP transport").send(message)
    }

    async fn receive(&mut self) -> Option<ServerJsonRpcMessage> {
        let mut message = self
            .inner
            .as_mut()
            .expect("MCP transport")
            .receive()
            .await?;
        let Some(expected) = self.initialize_id.clone() else {
            return Some(message);
        };
        if let ServerJsonRpcMessage::Error(error) = &message {
            self.observation
                .lock()
                .expect("MCP initialize response")
                .error_code = Some(error.error.code.0);
        }
        let id = match &mut message {
            ServerJsonRpcMessage::Response(response) => Some(&mut response.id),
            ServerJsonRpcMessage::Error(error) => error.id.as_mut(),
            _ => return Some(message),
        };
        let wire_id = if self.reserve_id {
            &RequestId::Number(INITIALIZE_ID)
        } else {
            &expected
        };
        let correlated = id.is_some();
        if let Some(id) = id {
            if *id != *wire_id
                && !matches!((wire_id, &*id), (RequestId::Number(number), RequestId::String(text)) if text.parse::<i64>() == Ok(*number))
            {
                return Some(message);
            }
            *id = expected.clone();
        }
        self.initialize_id = None;
        let mut observation = self.observation.lock().expect("MCP initialize response");
        match &message {
            ServerJsonRpcMessage::Response(response)
                if matches!(&response.result, ServerResult::InitializeResult(result)
                    if result.protocol_version == ProtocolVersion::V_2026_07_28) =>
            {
                observation.stateless_result = true;
                // Stop rmcp before it sends notifications/initialized.
                return Some(ServerJsonRpcMessage::error(
                    rmcp::model::ErrorData::invalid_request(
                        "MCP initialize selected the stateless protocol revision",
                        None,
                    ),
                    Some(expected),
                ));
            }
            ServerJsonRpcMessage::Response(response)
                if matches!(response.result, ServerResult::InitializeResult(_)) =>
            {
                observation.legacy_result = true;
            }
            ServerJsonRpcMessage::Response(_) => observation.invalid_result = true,
            ServerJsonRpcMessage::Error(_) => observation.correlated_error = correlated,
            _ => {}
        }
        Some(message)
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        self.inner.as_mut().expect("MCP transport").close().await
    }
}
