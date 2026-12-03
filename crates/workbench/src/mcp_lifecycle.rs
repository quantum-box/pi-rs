//! Pi's initialize-first negotiation on top of rmcp's explicit lifecycle modes.
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use rmcp::{
    RoleClient,
    model::{
        ClientJsonRpcMessage, ClientNotification, ClientRequest, ErrorCode, ErrorData,
        GetExtensions, GetMeta, ProtocolVersion, RequestId, ServerJsonRpcMessage,
        ServerNotification, ServerResult,
    },
    service::{ClientInitializeError, ClientLifecycleMode, InboundStreamOrigin},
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
}

impl<T> InitializeTransport<T> {
    pub(super) fn new(
        transport: T,
        returned: Arc<Mutex<Option<T>>>,
        observation: Arc<Mutex<InitializeObservation>>,
    ) -> Self {
        Self {
            inner: Some(transport),
            returned,
            observation,
            initialize_id: None,
        }
    }
}

impl<T> Drop for InitializeTransport<T> {
    fn drop(&mut self) {
        *self.returned.lock().expect("MCP startup transport") = self.inner.take();
    }
}

impl<T: Transport<RoleClient>> Transport<RoleClient> for InitializeTransport<T> {
    type Error = T::Error;

    fn send(
        &mut self,
        message: ClientJsonRpcMessage,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        if let ClientJsonRpcMessage::Request(request) = &message
            && matches!(request.request, ClientRequest::InitializeRequest(_))
        {
            self.initialize_id = Some(request.id.clone());
        }
        self.inner.as_mut().expect("MCP transport").send(message)
    }

    async fn receive(&mut self) -> Option<ServerJsonRpcMessage> {
        let message = loop {
            let mut message = self
                .inner
                .as_mut()
                .expect("MCP transport")
                .receive()
                .await?;
            match normalize_response_id(&mut message) {
                Ok(()) => break message,
                Err(id) if self.initialize_id.is_some() => {
                    // Preserve an uncorrelated rejection for HTTP 400
                    // classification without letting rmcp match this ID.
                    *id = RequestId::Number(-1);
                    break message;
                }
                Err(_) => continue,
            }
        };
        let Some(expected) = self.initialize_id.clone() else {
            return Some(message);
        };
        if let ServerJsonRpcMessage::Error(error) = &message {
            self.observation
                .lock()
                .expect("MCP initialize response")
                .error_code = Some(error.error.code.0);
        }
        let id = match &message {
            ServerJsonRpcMessage::Response(response) => Some(&response.id),
            ServerJsonRpcMessage::Error(error) => error.id.as_ref(),
            _ => return Some(message),
        };
        let correlated = id.is_some();
        if id.is_some_and(|id| !matches_request_id(&expected, id)) {
            return Some(message);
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
            ServerJsonRpcMessage::Response(response) => {
                if let ServerResult::InitializeResult(result) = &response.result {
                    observation.legacy_result = true;
                    let version = result.protocol_version.as_str();
                    if !matches!(
                        version,
                        "2025-11-25" | "2025-06-18" | "2025-03-26" | "2025-01-01" | "2024-11-05"
                    ) {
                        return Some(ServerJsonRpcMessage::error(
                            ErrorData::invalid_request(
                                format!("Unsupported MCP protocol version: {version}"),
                                None,
                            ),
                            Some(expected),
                        ));
                    }
                } else {
                    observation.invalid_result = true;
                }
            }
            ServerJsonRpcMessage::Error(_) => observation.correlated_error = correlated,
            _ => {}
        }
        Some(message)
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        self.inner.as_mut().expect("MCP transport").close().await
    }
}

// rmcp starts both handshakes at zero. After a rejected initialize, continue
// the wire sequence at one while keeping rmcp's internal request IDs intact.
pub(super) struct DiscoveryTransport<T> {
    inner: T,
    after_initialize: bool,
    version_rejection: Arc<Mutex<Option<ErrorData>>>,
    discover_id: Option<RequestId>,
    server_requests: HashMap<RequestId, ServerRequestCancellation>,
    // Remember ambiguous IDs for the lifetime of the subscription so a
    // repeated, untagged server-request cancellation cannot end it later.
    subscriptions: HashMap<RequestId, bool>,
}

impl<T> DiscoveryTransport<T> {
    pub(super) fn new(
        inner: T,
        after_initialize: bool,
        version_rejection: Arc<Mutex<Option<ErrorData>>>,
    ) -> Self {
        Self {
            inner,
            after_initialize,
            version_rejection,
            discover_id: None,
            server_requests: HashMap::new(),
            subscriptions: HashMap::new(),
        }
    }
}

#[derive(Clone)]
pub(super) struct ServerRequestCancellation(pub(super) pi_rs::CancellationToken);

// Pi aliases canonical unsigned decimal echoes of its numeric request IDs.
fn canonical_client_number(text: &str) -> Option<i64> {
    match text.as_bytes() {
        [b'0'] => Some(0),
        [b'1'..=b'9', ..] => text.parse().ok(),
        _ => None,
    }
}

fn client_request_id(id: &RequestId) -> RequestId {
    match id {
        RequestId::String(text) => {
            canonical_client_number(text).map_or_else(|| id.clone(), RequestId::Number)
        }
        RequestId::Number(_) => id.clone(),
    }
}

fn normalize_response_id(
    message: &mut ServerJsonRpcMessage,
) -> std::result::Result<(), &mut RequestId> {
    let id = match message {
        ServerJsonRpcMessage::Response(response) => Some(&mut response.id),
        ServerJsonRpcMessage::Error(error) => error.id.as_mut(),
        _ => None,
    };
    if let Some(id @ RequestId::String(_)) = id {
        if let RequestId::Number(number) = client_request_id(id) {
            *id = RequestId::Number(number);
        } else if matches!(id, RequestId::String(text) if text.parse::<i64>().is_ok()) {
            // rmcp would otherwise accept an alias such as "+2" or "02".
            return Err(id);
        }
    }
    Ok(())
}

impl<T> DiscoveryTransport<T> {
    /// Modern rmcp only routes inbound cancellation to subscriptions.
    /// Intercept server-request cancellation before it reaches that namespace.
    fn route_cancellation(&mut self, notification: &mut ServerNotification) -> bool {
        let subscription = notification.get_meta().subscription_id();
        let ServerNotification::CancelledNotification(cancelled) = notification else {
            return true;
        };
        let Some(id) = cancelled.params.request_id.as_mut() else {
            return false;
        };
        if subscription.is_none()
            && let Some(request) = self.server_requests.get(id)
        {
            request.0.cancel();
            return false;
        }
        let wire_id = client_request_id(id);
        let Some(&ambiguous) = self.subscriptions.get(&wire_id) else {
            return false;
        };
        if let Some(subscription) = subscription {
            if client_request_id(&subscription) != wire_id {
                return false;
            }
        } else if ambiguous {
            return false;
        }
        self.subscriptions.remove(&wire_id);
        *id = wire_id;
        translate_client_id(id, self.after_initialize);
        true
    }
}

fn matches_request_id(expected: &RequestId, received: &RequestId) -> bool {
    expected == received || *expected == client_request_id(received)
}

fn advance(id: &mut RequestId) {
    if let RequestId::Number(number) = id {
        *number += 1;
    }
}

fn translate_client_id(id: &mut RequestId, after_initialize: bool) {
    *id = client_request_id(id);
    // Wire ID zero belonged to initialize. Translating it to -1 prevents
    // a late initialize reply from matching the discovery request.
    if after_initialize
        && let RequestId::Number(number) = id
        && *number >= 0
    {
        *number -= 1;
    }
}

impl<T: Transport<RoleClient>> Transport<RoleClient> for DiscoveryTransport<T> {
    type Error = T::Error;

    fn send(
        &mut self,
        mut message: ClientJsonRpcMessage,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        match &mut message {
            ClientJsonRpcMessage::Request(request) => {
                if self.after_initialize {
                    advance(&mut request.id);
                }
                match request.request {
                    ClientRequest::DiscoverRequest(_) => {
                        self.discover_id = Some(request.id.clone())
                    }
                    ClientRequest::SubscriptionsListenRequest(_) => {
                        self.subscriptions.insert(
                            request.id.clone(),
                            self.server_requests
                                .keys()
                                .any(|id| client_request_id(id) == request.id),
                        );
                    }
                    _ => {}
                }
            }
            ClientJsonRpcMessage::Notification(notification) => {
                if let ClientNotification::CancelledNotification(cancelled) =
                    &mut notification.notification
                    && let Some(id) = &mut cancelled.params.request_id
                {
                    if self.after_initialize {
                        advance(id);
                    }
                    self.subscriptions.remove(id);
                }
            }
            ClientJsonRpcMessage::Response(response) => {
                self.server_requests.remove(&response.id);
            }
            ClientJsonRpcMessage::Error(error) => {
                if let Some(id) = &error.id {
                    self.server_requests.remove(id);
                }
            }
        }
        self.inner.send(message)
    }

    async fn receive(&mut self) -> Option<ServerJsonRpcMessage> {
        let mut message = loop {
            let mut message = self.inner.receive().await?;
            if normalize_response_id(&mut message).is_err() {
                continue;
            }
            match &mut message {
                ServerJsonRpcMessage::Request(request) if self.discover_id.is_none() => {
                    let std::collections::hash_map::Entry::Vacant(entry) =
                        self.server_requests.entry(request.id.clone())
                    else {
                        // A duplicate outstanding ID cannot replace the original handler.
                        continue;
                    };
                    let cancellation =
                        entry.insert(ServerRequestCancellation(pi_rs::CancellationToken::new()));
                    request
                        .request
                        .extensions_mut()
                        .insert(cancellation.clone());
                    if let Some(ambiguous) =
                        self.subscriptions.get_mut(&client_request_id(&request.id))
                    {
                        *ambiguous = true;
                    }
                }
                ServerJsonRpcMessage::Notification(notification) => {
                    if !self.route_cancellation(&mut notification.notification) {
                        continue;
                    }
                }
                ServerJsonRpcMessage::Response(response) => {
                    self.subscriptions.remove(&client_request_id(&response.id));
                }
                ServerJsonRpcMessage::Error(error) => {
                    if let Some(id) = &error.id {
                        self.subscriptions.remove(&client_request_id(id));
                    }
                }
                ServerJsonRpcMessage::Request(_) => {}
            }
            break message;
        };
        if let ServerJsonRpcMessage::Error(error) = &mut message
            && let Some(expected) = &self.discover_id
            && error
                .id
                .as_ref()
                .is_none_or(|id| matches_request_id(expected, id))
            && error.error.code == ErrorCode::UNSUPPORTED_PROTOCOL_VERSION
        {
            // rmcp would renegotiate or turn this into NoCompatibleProtocolVersion.
            // Pi's single-version probe treats it like any other JSON-RPC error.
            *self.version_rejection.lock().expect("MCP discovery error") =
                Some(error.error.clone());
            error.error.code = ErrorCode::HEADER_MISMATCH;
        }
        if matches!(
            message,
            ServerJsonRpcMessage::Response(_) | ServerJsonRpcMessage::Error(_)
        ) {
            self.discover_id = None;
        }
        match &mut message {
            ServerJsonRpcMessage::Response(response) => {
                translate_client_id(&mut response.id, self.after_initialize);
                if let ServerResult::SubscriptionsListenResult(result) = &mut response.result
                    && let Some(mut id) = result.meta.subscription_id()
                {
                    translate_client_id(&mut id, self.after_initialize);
                    result.meta.set_subscription_id(id);
                }
            }
            ServerJsonRpcMessage::Error(error) => {
                if let Some(id) = &mut error.id {
                    translate_client_id(id, self.after_initialize);
                }
            }
            ServerJsonRpcMessage::Notification(notification) => {
                let meta = notification.notification.get_meta_mut();
                if let Some(mut id) = meta.subscription_id() {
                    translate_client_id(&mut id, self.after_initialize);
                    meta.set_subscription_id(id);
                }
            }
            ServerJsonRpcMessage::Request(request) => {
                // HTTP established the association from its SSE stream.
                // Translate that local marker while retaining the server's own ID.
                if let Some(InboundStreamOrigin::OutboundRequest(id)) = request
                    .request
                    .extensions_mut()
                    .get_mut::<InboundStreamOrigin>()
                {
                    translate_client_id(id, self.after_initialize);
                }
            }
        }
        Some(message)
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        self.inner.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_canonical_unsigned_decimal_strings_alias_client_ids() {
        for (text, number) in [
            ("0", 0),
            ("2", 2),
            ("8", 8),
            ("9223372036854775807", i64::MAX),
        ] {
            let id = RequestId::String(text.into());
            assert_eq!(client_request_id(&id), RequestId::Number(number));
            assert!(matches_request_id(&RequestId::Number(number), &id));
        }
        for text in [
            "02",
            "+8",
            "-0",
            "-8",
            "00",
            " 2",
            "٢",
            "9223372036854775808",
        ] {
            let id = RequestId::String(text.into());
            assert_eq!(client_request_id(&id), id);
            let mut translated = id.clone();
            translate_client_id(&mut translated, true);
            assert_eq!(translated, id);
        }
    }

    #[test]
    fn response_envelopes_cannot_reintroduce_noncanonical_numeric_aliases() {
        for (text, expected) in [
            ("0", Some(0)),
            ("2", Some(2)),
            ("02", None),
            ("+8", None),
            ("-0", None),
        ] {
            let mut message = ServerJsonRpcMessage::error(
                ErrorData::invalid_request("fixture", None),
                Some(RequestId::String(text.into())),
            );
            assert_eq!(
                normalize_response_id(&mut message).is_ok(),
                expected.is_some(),
                "{text}"
            );
            if let Some(expected) = expected {
                let ServerJsonRpcMessage::Error(error) = message else {
                    unreachable!("fixture is an error response");
                };
                assert_eq!(error.id, Some(RequestId::Number(expected)));
            }
        }
    }
}
