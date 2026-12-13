//! User-facing Google AI Ultra quota and authorization failures.

use pi_rs_core::{Error, Result, sanitized_provider_error};
use reqwest::{
    Response,
    header::{HeaderMap, LOCATION, RETRY_AFTER},
};
use serde_json::Value;

const SIGN_IN_AGAIN: &str = "Run /login to sign in again.";
const LEARN_MORE: &str = "Learn more: https://ai.dev/connect";
const MIN_RESET_SECONDS: f64 = 300.0;

pub(super) enum UltraResponse {
    Streaming(Response),
    Retryable {
        status: u16,
        headers: HeaderMap,
        error: Error,
    },
}

impl UltraResponse {
    pub(super) async fn inspect(
        response: Response,
        model: &str,
        secrets: &[String],
        request_headers: &HeaderMap,
    ) -> Result<Self> {
        let status = response.status();
        let mut headers = response.headers().clone();
        // Redirect targets may contain transformed copies of the bearer token.
        headers.remove(LOCATION);
        pi_rs_core::observe_provider_response(status, &headers, secrets, request_headers).await;
        if status.is_success() {
            return Ok(Self::Streaming(response));
        }
        if status.is_redirection() {
            return Err(Error::Model(format!(
                "Google AI Ultra rejected HTTP {status} redirect"
            )));
        }
        let bytes = pi_rs_core::read_provider_error_body(response.bytes_stream()).await;
        let code = status.as_u16();
        if matches!(code, 400 | 422)
            && bytes.as_ref().is_some_and(|bytes| {
                pi_rs_core::provider_context_overflow_from_bytes(bytes, true, secrets)
            })
        {
            return Err(context_overflow());
        }
        let body = String::from_utf8_lossy(bytes.as_deref().unwrap_or_default());
        let error = parse_error_body(&body);
        match classify(code, retry_after(&headers), &error, model, secrets) {
            error @ Error::RetryableModel(_) => Ok(Self::Retryable {
                status: code,
                headers,
                error,
            }),
            error => Err(error),
        }
    }

    pub(super) fn retry_info(&self) -> (u16, &HeaderMap) {
        match self {
            Self::Streaming(response) => (response.status().as_u16(), response.headers()),
            Self::Retryable {
                status, headers, ..
            } => (*status, headers),
        }
    }

    pub(super) fn into_streaming_response(self) -> Result<Response> {
        match self {
            Self::Streaming(response) => Ok(response),
            Self::Retryable { error, .. } => Err(error),
        }
    }
}

pub(super) fn classify_stream_error(
    error: &Value,
    model: &str,
    secrets: &[String],
) -> Option<Error> {
    let status = error["code"]
        .as_u64()
        .and_then(|code| u16::try_from(code).ok())
        .or_else(|| match error["code"].as_str()? {
            "invalid_request" => Some(400),
            "unauthenticated" => Some(401),
            "permission_denied" => Some(403),
            "too_many_requests" | "resource_exhausted" | "quota_exceeded" => Some(429),
            "internal" => Some(500),
            "service_unavailable" => Some(503),
            "gateway_timeout" => Some(504),
            _ => None,
        })?;
    Some(classify(status, None, error, model, secrets))
}

fn classify(
    status: u16,
    wait: Option<f64>,
    error: &Value,
    model: &str,
    secrets: &[String],
) -> Error {
    if status == 413 {
        return Error::Model("413 request too large".into());
    }
    if matches!(status, 400 | 422) && pi_rs_core::provider_context_overflow(error, secrets) {
        return context_overflow();
    }
    let error = sanitized_provider_error(error, secrets);
    let message = error["message"]
        .as_str()
        .or_else(|| error["errorMessage"].as_str())
        .or_else(|| error.as_str())
        .unwrap_or_default();
    let lower = message.to_ascii_lowercase();
    let shown = message.replace("\0\0", "[redacted]");
    let shown: String = shown
        .trim()
        .chars()
        .take(1024)
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect();
    // Mark throttling explicitly so quota errors cannot trigger context compaction.
    let mut result = if status == 429 {
        "429 rate limit".to_owned()
    } else {
        status.to_string()
    };
    if !shown.is_empty() {
        result.push(' ');
        result.push_str(&shown);
    }
    let (hint, retryable) = if status == 429 {
        let hint = quota_hint(&error, message, &lower, wait, model);
        let retryable = hint.is_none();
        (hint, retryable)
    } else {
        (
            status_hint(status, &error, &lower, model),
            matches!(status, 408 | 409 | 500..=599),
        )
    };
    if let Some(hint) = hint {
        result.push(' ');
        result.push_str(&hint);
    }
    if retryable {
        Error::RetryableModel(result)
    } else {
        Error::Model(result)
    }
}

fn status_hint(status: u16, error: &Value, lower: &str, model: &str) -> Option<String> {
    let reason = detail(error, "google.rpc.ErrorInfo")["reason"].as_str();
    match status {
        400 if ["not supported for per-user quota", "isn't supported for this request", "aren't supported for this request"]
            .iter().any(|text| lower.contains(text)) => Some(not_on_plan(model)),
        401 => Some(SIGN_IN_AGAIN.into()),
        403 if reason == Some("ACCESS_TOKEN_SCOPE_INSUFFICIENT")
            || lower.contains("insufficient authentication scopes") => Some(SIGN_IN_AGAIN.into()),
        403 if reason == Some("SERVICE_DISABLED")
            || lower.contains("oauth client is not authorized") => Some("The Google AI Ultra plan is currently unavailable in pi-rs.".into()),
        402 | 403 => Some("Your Google account does not have an eligible Google AI Ultra plan. Upgrade at https://ai.dev/ultra, or use a Gemini API key.".into()),
        _ => None,
    }
}

fn quota_hint(
    error: &Value,
    message: &str,
    lower: &str,
    wait: Option<f64>,
    model: &str,
) -> Option<String> {
    let explained = ["reached your monthly ", "reached today's "]
        .iter()
        .any(|prefix| {
            lower
                .split_once(prefix)
                .is_some_and(|(_, tail)| tail.contains("allowance") || tail.contains("limit"))
        });
    let normalized = normalized_limit(lower);
    let violation = detail(error, "google.rpc.QuotaFailure")["violations"].as_array();
    let shared = violation.and_then(|violations| {
        violations.iter().find(|entry| {
            entry["quotaId"].as_str().is_some_and(|id| {
                ["Month", "Per30Days", "Week", "PerDay"]
                    .iter()
                    .any(|period| id.contains(period))
            })
        })
    });
    let limit = shared
        .or_else(|| violation.and_then(|entries| entries.first()))
        .map(|entry| &entry["quotaValue"]);
    let zero = limit.is_some_and(|limit| {
        limit
            .as_f64()
            .or_else(|| limit.as_str()?.trim().parse().ok())
            == Some(0.0)
    });
    let upgrade_only = wait.is_none()
        && message.contains("Please upgrade your tier")
        && !message.contains("Please retry in");
    if normalized == Some(true) || (!explained && (zero || upgrade_only)) {
        return Some(not_on_plan(model));
    }
    let reset = wait
        .filter(|wait| *wait >= MIN_RESET_SECONDS)
        .map(format_duration);
    if !explained && normalized.is_none() && shared.is_none() && reset.is_none() {
        return None;
    }
    let hint = if explained {
        reset.map_or_else(
            || LEARN_MORE.to_owned(),
            |reset| format!("Resets in {reset}. {LEARN_MORE}"),
        )
    } else {
        let reset = reset.map_or_else(String::new, |reset| format!(" (resets in {reset})"));
        format!(
            "Monthly Google AI Ultra allowance reached{reset}. Use a Gemini API key until then. {LEARN_MORE}"
        )
    };
    Some(hint)
}

// A normalized quota message can additionally say the model's limit is zero.
fn normalized_limit(message: &str) -> Option<bool> {
    message
        .match_indices("rate limit exceeded")
        .find_map(|(index, prefix)| {
            let tail = &message[index + prefix.len()..];
            let (qualifier, limit) = tail.split_once(" (")?;
            let per_model = qualifier
                .strip_prefix(" for model ")
                .is_some_and(|id| !id.is_empty() && !id.contains(char::is_whitespace));
            if !qualifier.is_empty() && !per_model {
                return None;
            }
            let (terms, _) = limit.split_once(')')?;
            let (resource, period) = terms.split_once(" per ")?;
            let (amount, resource) = match resource.strip_prefix("limit: ") {
                Some(resource) => {
                    let (digits, resource) = resource.split_once(' ')?;
                    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                        return None;
                    }
                    (Some(digits), resource)
                }
                None => (None, resource),
            };
            let recognized = matches!(resource, "tokens" | "requests" | "usage" | "allowance")
                && matches!(period, "month" | "day");
            recognized.then_some(amount == Some("0"))
        })
}

fn parse_error_body(body: &str) -> Value {
    let body = body.trim();
    let json = if body.starts_with(['{', '[']) {
        body
    } else if let Some(data) = body.lines().find_map(|line| line.strip_prefix("data:")) {
        data.trim()
    } else if body.starts_with('<') {
        return Value::Null;
    } else {
        return Value::String(body.into());
    };
    let parsed: Value = serde_json::from_str(json).unwrap_or_default();
    let first = parsed
        .as_array()
        .and_then(|entries| entries.first())
        .unwrap_or(&parsed);
    if let Some(error) = first.get("error") {
        error.clone()
    } else if ["code", "status", "message", "errorMessage"]
        .iter()
        .any(|field| first.get(field).is_some())
    {
        first.clone()
    } else {
        Value::Null
    }
}

fn detail<'a>(error: &'a Value, kind: &str) -> &'a Value {
    error["details"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| {
            entry["@type"]
                .as_str()
                .is_some_and(|name| name.ends_with(kind))
        })
        .unwrap_or(&Value::Null)
}

fn retry_after(headers: &HeaderMap) -> Option<f64> {
    let mut values = headers.get_all(RETRY_AFTER).iter();
    let value = values.next()?.to_str().ok()?.trim();
    let number: f64 = if value.is_empty() {
        0.0
    } else {
        value.parse().ok()?
    };
    (values.next().is_none() && number.is_finite() && number >= 0.0).then_some(number)
}

fn format_duration(seconds: f64) -> String {
    let minutes = (seconds / 60.0).ceil() as u64;
    let days = minutes / 1440;
    let hours = (minutes % 1440) / 60;
    let minutes = minutes % 60;
    if days != 0 {
        format!("{days}d {hours}h")
    } else if hours != 0 {
        format!("{hours}h {minutes}m")
    } else {
        format!("{minutes}m")
    }
}

fn not_on_plan(model: &str) -> String {
    format!("{model} is not available on the Google AI Ultra plan. Choose another model.")
}

fn context_overflow() -> Error {
    Error::Model("context window exceeded".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AI_ULTRA_DEFAULT_MODEL, Google};
    use futures_util::TryStreamExt;
    use pi_rs_core::{Message, Model, ModelEvent, ModelRequest, ProviderRetry};
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        sync::mpsc,
        time::Duration,
    };

    const ACCESS: &str = "ultra-fixture-access-token";
    const DONE: &str = concat!(
        "data: {\"event_type\":\"step.start\",\"index\":0,\"step\":{\"type\":\"model_output\"}}\n\n",
        "data: {\"event_type\":\"step.delta\",\"index\":0,\"delta\":{\"type\":\"text\",\"text\":\"ok\"}}\n\n",
        "data: {\"event_type\":\"step.stop\",\"index\":0}\n\n",
        "data: {\"event_type\":\"interaction.completed\",\"interaction\":{\"status\":\"completed\"}}\n\n",
    );

    async fn run_fixture(
        first: (u16, &str, String),
        model: &str,
    ) -> (Result<Vec<ModelEvent>>, Vec<Value>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}/v1beta", listener.local_addr().unwrap());
        let (stop, stopped) = mpsc::channel();
        let (status, extra, body) = first;
        let extra = extra.to_owned();
        let worker = std::thread::spawn(move || {
            let mut requests = Vec::new();
            while stopped.try_recv() == Err(mpsc::TryRecvError::Empty) {
                let (mut stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(2));
                        continue;
                    }
                    Err(error) => panic!("Ultra fixture accept failed: {error}"),
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut wire = String::new();
                let mut reader = BufReader::new(&stream);
                loop {
                    let mut line = String::new();
                    assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                    wire.push_str(&line);
                    if line == "\r\n" {
                        break;
                    }
                }
                let length = wire
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().unwrap())
                    })
                    .unwrap();
                let mut body_bytes = vec![0; length];
                reader.read_exact(&mut body_bytes).unwrap();
                assert!(wire.starts_with("POST /v1beta/interactions:createPerUserQuota "));
                let authorization = format!("Bearer {ACCESS}");
                assert!(wire.lines().any(|line| {
                    line.split_once(':').is_some_and(|(name, value)| {
                        name.eq_ignore_ascii_case("authorization") && value.trim() == authorization
                    })
                }));
                let (status, extra, reply) = if requests.is_empty() {
                    (status, extra.as_str(), body.as_str())
                } else {
                    (200, "", DONE)
                };
                requests.push(serde_json::from_slice(&body_bytes).unwrap());
                write!(stream, "HTTP/1.1 {status} Fixture\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n{extra}\r\n{reply}", reply.len()).unwrap();
            }
            requests
        });
        let mut google = Google::new_ai_ultra(ACCESS, "fixture/0.0.0")
            .unwrap()
            .with_thinking(Some("max"));
        // The public Ultra constructor always uses the official Google endpoint.
        google.endpoint = endpoint.parse().unwrap();
        google.provider_retry = ProviderRetry {
            max_retries: 2,
            ..ProviderRetry::default()
        };
        let request = ModelRequest {
            model: model.into(),
            messages: vec![Message::User {
                content: "hi".into(),
            }],
            tools: Vec::new(),
            max_output_tokens: u32::MAX,
        };
        let result = match google.stream(request).await {
            Ok(stream) => stream.try_collect().await,
            Err(error) => Err(error),
        };
        let _ = stop.send(());
        (result, worker.join().unwrap())
    }

    #[test]
    fn interprets_all_supported_error_shapes_and_status_hints() {
        let cases = [
            (
                429,
                Some(1_050_000.0),
                r#"{"error":{"message":"You've reached your monthly Google AI Ultra allowance."}}"#,
                "Resets in 12d 3h. Learn more:",
            ),
            (
                429,
                None,
                r#"{"error":{"message":"Resource exhausted.","details":[{"@type":"type.googleapis.com/google.rpc.QuotaFailure","violations":[{"quotaId":"PerMinute","quotaValue":"15"},{"quotaId":"GenerateTokensPer30DaysPerUser","quotaValue":"1000000"}]}]}}"#,
                "Monthly Google AI Ultra allowance reached.",
            ),
            (
                429,
                Some(300.0),
                r#"{"error":{"message":"Too many requests."}}"#,
                "(resets in 5m)",
            ),
            (
                429,
                None,
                r#"{"error":{"message":"Rate limit exceeded for model gemini-4-argon (limit: 0 tokens per day)"}}"#,
                "Choose another model.",
            ),
            (
                400,
                None,
                "event: error\ndata: {\"error\":{\"message\":\"Model isn't supported for this request.\"}}\n\n",
                "Choose another model.",
            ),
            (
                401,
                None,
                r#"[{"error":{"code":401,"message":"Expired."}}]"#,
                "Expired. Run /login",
            ),
            (
                403,
                None,
                r#"[{"code":403,"message":"Denied.","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"ACCESS_TOKEN_SCOPE_INSUFFICIENT"}]}]"#,
                "Run /login",
            ),
            (
                403,
                None,
                r#"{"error":{"message":"Denied.","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"SERVICE_DISABLED"}]}}"#,
                "currently unavailable in pi-rs.",
            ),
            (
                402,
                None,
                r#"{"error":{"message":"Denied."}}"#,
                "Upgrade at https://ai.dev/ultra",
            ),
            (
                400,
                None,
                r#"{"error":{"message":"context length exceeded"}}"#,
                "context window exceeded",
            ),
            (
                400,
                None,
                r#"{"message":"context length exceeded"}"#,
                "context window exceeded",
            ),
            (
                400,
                None,
                r#"{"errorMessage":"context length exceeded"}"#,
                "context window exceeded",
            ),
        ];
        for (status, wait, body, hint) in cases {
            let error = classify(
                status,
                wait,
                &parse_error_body(body),
                AI_ULTRA_DEFAULT_MODEL,
                &[],
            );
            assert!(
                matches!(error, Error::Model(message) if message.contains(hint)),
                "missing {hint}"
            );
        }
    }

    #[tokio::test]
    async fn retries_only_the_per_minute_quota_and_keeps_the_stream() {
        for (body, hint) in [
            (
                r#"{"message":"You've reached your monthly Google AI Ultra allowance."}"#,
                "Learn more: https://ai.dev/connect",
            ),
            (
                r#"{"error":{"message":"You've reached your monthly Google AI Ultra allowance."}}"#,
                "Learn more: https://ai.dev/connect",
            ),
            (
                r#"{"error":{"message":"Rate limit exceeded (limit: 0 requests per day)"}}"#,
                "Choose another model.",
            ),
        ] {
            let (result, requests) = run_fixture(
                (
                    429,
                    "X-Should-Retry: true\r\nRetry-After: 0\r\n",
                    body.into(),
                ),
                AI_ULTRA_DEFAULT_MODEL,
            )
            .await;
            assert_eq!(requests.len(), 1);
            assert!(matches!(result, Err(Error::Model(message)) if message.contains(hint)));
        }
        let (result, requests) = run_fixture(
            (
                429,
                "Retry-After: 0\r\n",
                r#"{"error":{"message":"Too many requests."}}"#.into(),
            ),
            AI_ULTRA_DEFAULT_MODEL,
        )
        .await;
        assert_eq!(requests.len(), 2);
        assert!(
            result
                .unwrap()
                .iter()
                .any(|event| matches!(event, ModelEvent::Text(text) if text == "ok"))
        );
    }

    #[tokio::test]
    async fn keeps_quota_stream_errors_permanent_and_hides_credential_echoes() {
        let frame = serde_json::json!({"event_type":"error","error":{
            "code": "too_many_requests",
            "message": format!("You reached your monthly allowance. {ACCESS}\u{1b}[1m")
        }});
        let (result, requests) = run_fixture(
            (200, "", format!("data: {frame}\n\n")),
            AI_ULTRA_DEFAULT_MODEL,
        )
        .await;
        assert_eq!(requests.len(), 1);
        let Err(Error::Model(message)) = result else {
            panic!("expected a terminal plan allowance")
        };
        assert!(message.contains(LEARN_MORE));
        assert!(message.contains("[redacted]"));
        assert!(!message.contains(ACCESS));
        assert!(!message.contains('\u{1b}'));

        let location = format!("Location: http://127.0.0.1:9/{ACCESS}\r\n");
        let (result, requests) =
            run_fixture((302, &location, ACCESS.into()), AI_ULTRA_DEFAULT_MODEL).await;
        assert_eq!(requests.len(), 1);
        assert!(
            matches!(result, Err(Error::Model(message)) if message.contains("302") && !message.contains(ACCESS))
        );
    }

    #[tokio::test]
    async fn recognizes_flat_context_overflow_before_streaming() {
        let (result, requests) = run_fixture(
            (
                400,
                "",
                r#"{"errorMessage":"context length exceeded"}"#.into(),
            ),
            AI_ULTRA_DEFAULT_MODEL,
        )
        .await;
        assert_eq!(requests.len(), 1);
        assert!(
            matches!(result, Err(Error::Model(message)) if message == "context window exceeded")
        );
    }

    #[tokio::test]
    async fn sends_each_fixed_model_with_the_plan_limits() {
        for (requested, id, thinking_level) in [
            (
                "google-ai-ultra/gemini-4-hydrogen",
                "gemini-4-hydrogen",
                "xhigh",
            ),
            ("gemini-4-neon", "gemini-4-neon", "xhigh"),
            ("gemini-4-carbon", "gemini-4-carbon", "high"),
            ("gemini-3.5-flash-lite", "gemini-3.5-flash-lite", "high"),
        ] {
            let (result, requests) = run_fixture((200, "", DONE.into()), requested).await;
            result.unwrap();
            let [body] = requests.as_slice() else {
                panic!("expected one request for {id}")
            };
            assert_eq!(body["model"], id);
            assert_eq!(body["generation_config"]["thinking_level"], thinking_level);
            assert_eq!(
                body["generation_config"]["max_output_tokens"],
                crate::AI_ULTRA_MAX_TOKENS
            );
        }
    }
}
