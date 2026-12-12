use crate::CancellationToken;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, RwLock};

/// Inspect a bounded provider error stream for Pi's permanent account and
/// quota limits. The response body is never returned or logged. Unknown,
/// incomplete, failed, and slow responses retain the caller's retry policy.
#[doc(hidden)]
pub struct ProviderLimitInfo {
    pub permanent: bool,
    pub recognized_code: Option<&'static str>,
}

#[doc(hidden)]
pub async fn provider_limit_info<S, B, E>(stream: S, secrets: &[String]) -> ProviderLimitInfo
where
    S: futures_util::Stream<Item = std::result::Result<B, E>>,
    B: AsRef<[u8]>,
{
    use futures_util::StreamExt;
    const LIMIT: usize = 64 * 1024;
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        futures_util::pin_mut!(stream);
        let mut bytes = Vec::new();
        let mut complete = false;
        while bytes.len() < LIMIT {
            let Some(chunk) = stream.next().await else {
                complete = true;
                break;
            };
            let chunk = chunk.ok()?;
            let chunk = chunk.as_ref();
            bytes.extend_from_slice(&chunk[..chunk.len().min(LIMIT - bytes.len())]);
        }
        Some(provider_limit_info_from_bytes(&bytes, complete, secrets))
    })
    .await
    .ok()
    .flatten()
    .unwrap_or(ProviderLimitInfo {
        permanent: false,
        recognized_code: None,
    })
}

#[doc(hidden)]
pub fn provider_limit_info_from_bytes(
    bytes: &[u8],
    complete: bool,
    secrets: &[String],
) -> ProviderLimitInfo {
    let value: serde_json::Value = serde_json::from_slice(bytes)
        .ok()
        .or_else(|| (!complete).then(|| provider_prefix_value(bytes)).flatten())
        .unwrap_or_default();
    let value = sanitized_provider_error(&value, secrets);
    let error = value.get("error").unwrap_or(&value);
    let recognized_code = match error["code"].as_str() {
        Some("subscription_sharing_usage_limit_exceeded") => {
            Some("subscription_sharing_usage_limit_exceeded")
        }
        Some("subscription_sharing_user_not_eligible") => {
            Some("subscription_sharing_user_not_eligible")
        }
        Some("subscription_sharing_usage_unavailable") => {
            Some("subscription_sharing_usage_unavailable")
        }
        _ => None,
    };
    ProviderLimitInfo {
        permanent: permanent_limit_body(bytes, complete, secrets),
        recognized_code,
    }
}

#[doc(hidden)]
pub async fn permanent_provider_limit<S, B, E>(stream: S, secrets: &[String]) -> bool
where
    S: futures_util::Stream<Item = std::result::Result<B, E>>,
    B: AsRef<[u8]>,
{
    provider_limit_info(stream, secrets).await.permanent
}

/// Collect configured credentials and header values without retaining them in diagnostics.
#[doc(hidden)]
pub fn provider_error_secrets<'a>(
    token: Option<&'a str>,
    headers: impl Iterator<Item = (&'a str, &'a str)>,
) -> Vec<String> {
    let mut secrets = Vec::new();
    if let Some(token) = token.filter(|token| !token.is_empty()) {
        secrets.push(token.to_owned());
    }
    for (name, value) in headers {
        if value.is_empty() {
            continue;
        }
        if let Some((scheme, credential)) = value.split_once([' ', '\t'])
            && scheme.eq_ignore_ascii_case("bearer")
            && !credential.trim_start_matches([' ', '\t']).is_empty()
        {
            secrets.push(value.to_owned());
            secrets.push(credential.trim_start_matches([' ', '\t']).to_owned());
        } else if is_provider_auth_header(name) || should_mask_provider_secret(value) {
            secrets.push(value.to_owned());
        }
    }
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    secrets.dedup();
    secrets
}

// Header sensitivity flags can be set on routing headers too. Use the
// conventional authentication names so those values are always redacted.
pub(crate) fn is_provider_auth_header(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    matches!(
        name.as_str(),
        "authorization"
            | "proxy-authorization"
            | "chatgpt-account-id"
            | "api-key"
            | "x-api-key"
            | "x-auth-token"
            | "x-access-token"
            | "x-goog-api-key"
            | "x-amz-security-token"
    ) || name.ends_with("-api-key")
        || name.ends_with("-auth-token")
}

fn mask_provider_secrets(text: &str, secrets: &[String]) -> String {
    let mut masked = text.to_owned();
    for secret in secrets {
        if !secret.is_empty() {
            masked = masked.replace(secret, "\0\0");
        }
    }
    masked
}

// A complete provider error expression in a header is ambiguous: preserving
// the classification avoids hiding an actual error. Explicit tokens are always
// masked, even when their contents coincide with an error expression.
fn should_mask_provider_secret(secret: &str) -> bool {
    if secret.is_empty() {
        return false;
    }
    let lower = secret.to_ascii_lowercase();
    // A short header may be only a fragment of a longer matching expression
    // (for example `rate` within `rate limit`). Derive literal fragments from
    // the actual matcher so masking cannot remove those fragments either.
    let words = lower.split(|c: char| !c.is_ascii_alphanumeric());
    let matcher_fragment = words.clone().any(|word| !word.is_empty())
        && words.filter(|word| !word.is_empty()).all(|word| {
            transient_pattern()
                .as_str()
                .split(|c: char| !c.is_ascii_alphanumeric())
                .any(|part| !part.is_empty() && part.contains(word))
        });
    if transient_header_expression(&lower) || matcher_fragment {
        return false;
    }
    ![
        "gousagelimiterror",
        "freeusagelimiterror",
        "monthly usage limit reached",
        "available balance",
        "insufficient_quota",
        "out of budget",
        "quota exceeded",
        "billing limit reached",
        "subscription_sharing_usage_limit_exceeded",
        "subscription_sharing_workplace_individual_usage_limit_exceeded",
    ]
    .iter()
    .any(|marker| marker.contains(&lower))
}

#[doc(hidden)]
pub fn sanitized_provider_error(
    value: &serde_json::Value,
    secrets: &[String],
) -> serde_json::Value {
    let mut value = if let Some(text) = value
        .as_str()
        .filter(|text| text.trim_start().starts_with('{'))
    {
        // A credential can span multiple JSON tokens. Mask those echoes before
        // parsing, then scrub decoded fields for escaped credential values.
        let masked = mask_provider_secrets(text, secrets);
        let encoded = masked.replace('\0', "\\u0000");
        static VALUES: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
        let values = VALUES.get_or_init(|| {
            regex::Regex::new(
                r#"("(?:\\.|[^"\\])*")|[A-Za-z0-9+.-]*(?:\\u0000){2}(?:[A-Za-z0-9+.-]|\\u0000)*"#,
            )
            .expect("static JSON strings and redacted values")
        });
        let encoded = values.replace_all(&encoded, |captures: &regex::Captures<'_>| {
            // Keep masked strings intact and use null for an unquoted value.
            captures
                .get(1)
                .map_or("null", |value| value.as_str())
                .to_owned()
        });
        match serde_json::from_str::<serde_json::Value>(&encoded) {
            Ok(value) if value.get("error").is_some() || masked == text => value,
            masked_result => match serde_json::from_str::<serde_json::Value>(text) {
                // Never treat root metadata as the error if masking removed
                // the nested error or made a valid JSON envelope unreadable.
                Ok(original) if original.get("error").is_some() => serde_json::Value::Null,
                Ok(_) => masked_result.unwrap_or_default(),
                Err(_) => masked_result.unwrap_or(serde_json::Value::String(masked)),
            },
        }
    } else {
        value.clone()
    };
    fn scrub(value: &mut serde_json::Value, secrets: &[String]) {
        match value {
            serde_json::Value::String(text) => *text = mask_provider_secrets(text, secrets),
            serde_json::Value::Object(values) => {
                values.values_mut().for_each(|v| scrub(v, secrets))
            }
            serde_json::Value::Array(values) => values.iter_mut().for_each(|v| scrub(v, secrets)),
            _ => {}
        }
    }
    scrub(&mut value, secrets);
    value
}

// JSON envelope fields outside the provider error are metadata, not a reason
// to suppress retries. Never scan request IDs or arbitrary nested values.
#[doc(hidden)]
pub fn permanent_provider_error(value: &serde_json::Value, secrets: &[String]) -> bool {
    let value = sanitized_provider_error(value, secrets);
    is_permanent_provider_error(value.get("error").unwrap_or(&value))
}

fn is_permanent_provider_error(error: &serde_json::Value) -> bool {
    if let Some(text) = error.as_str() {
        return permanent_limit_text(text.as_bytes(), true);
    }
    let Some(object) = error.as_object() else {
        return false;
    };
    ["message", "code", "type", "errorMessage"]
        .iter()
        .any(|key| {
            let Some(value) = object.get(*key) else {
                return false;
            };
            if *key == "code" && (value.as_u64() == Some(1308) || value.as_str() == Some("1308")) {
                return true;
            }
            value
                .as_str()
                .is_some_and(|text| permanent_limit_text(text.as_bytes(), true))
        })
}

fn transient_pattern() -> &'static regex::Regex {
    static PATTERN: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    PATTERN.get_or_init(|| regex::Regex::new(concat!(
            r"overloaded|server_busy|servers are currently busy|currently experiencing high demand|model is at capacity|admission ceiling|rate.?limit|too many requests|",
            r"service.?(?:is.?)?(?:temporarily.?)?unavailable|provider.?(?:is.?)?temporarily.?unavailable|server.?error|internal.?error|provider.?returned.?(?:an.?)?error|",
            r"exceeded request buffer limit while retrying upstream|unable to forward upstream|upstream.?request.?failed|upstream_stream_read_error|stream was interrupted|http/?2 stream failed|",
            r"network.?error|connection.?error|connection.?refused|connection.?lost|connection.?closed|other side closed|fetch failed|request to \S+ failed, reason:|",
            r"(?:^|[^a-z0-9_])(?:econnreset|econnaborted|econnrefused|etimedout|epipe)(?:$|[^a-z0-9_])|connection reset by peer|",
            r"getaddrinfo|enotfound|eai_again|upstream.?connect|reset before headers|socket hang up|socket connection was closed|timed? out|timeout|terminated|",
            r"websocket.?closed|websocket.?error|websocket.?connection.?limit.?reached|",
            r"ended without|stream ended before message_stop|stream ended before a terminal response event|http2 request did not get a response|",
            r"provider finish_reason: error|returned an empty response|stopped before completing the response|stream disconnected before completion|cut short after the reply had begun|",
            r"ended the response before it was complete|connection to the provider was reset|reported a failure while generating the response|pending stream has been canceled|",
            r"retry delay|you can retry your request|try your request again|please retry your request|repeat the request later|",
            r"resourceexhausted|subscription_sharing_usage_unavailable|subscription_sharing_user_unavailable"
        )).expect("valid provider retry pattern"))
}

fn transient_header_expression(text: &str) -> bool {
    static WHOLE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let whole = WHOLE.get_or_init(|| {
        regex::Regex::new(&format!("^(?:{})$", transient_pattern().as_str()))
            .expect("valid provider retry pattern")
    });
    whole.is_match(text)
        || matches!(
            text,
            "429" | "500" | "502" | "503" | "504" | "520" | "524" | "525" | "api_error"
        )
}

/// Recognize Pi's transient provider messages without scanning unrelated
/// metadata. Permanent quota markers always take precedence.
#[doc(hidden)]
pub fn retryable_provider_error(value: &serde_json::Value, secrets: &[String]) -> bool {
    let value = sanitized_provider_error(value, secrets);
    let error = value.get("error").unwrap_or(&value);
    if is_permanent_provider_error(error) {
        return false;
    }
    let matches = |text: &str| {
        let lower = text.to_ascii_lowercase();
        let pattern = transient_pattern();
        if pattern.is_match(&lower) {
            return true;
        }
        ["429", "500", "502", "503", "504", "520", "524", "525"]
            .iter()
            .any(|code| {
                lower.match_indices(code).any(|(index, _)| {
                    let before = lower[..index].bytes().next_back();
                    let after = lower[index + code.len()..].bytes().next();
                    !before.is_some_and(|b| b.is_ascii_alphanumeric())
                        && !after.is_some_and(|b| b.is_ascii_alphanumeric())
                })
            })
    };
    if let Some(text) = error.as_str() {
        return matches(text);
    }
    let Some(object) = error.as_object() else {
        return false;
    };
    ["message", "code", "type", "errorMessage"]
        .iter()
        .any(|key| {
            let Some(value) = object.get(*key) else {
                return false;
            };
            (*key == "type"
                && value
                    .as_str()
                    .is_some_and(|kind| kind.eq_ignore_ascii_case("api_error"))
                && !is_provider_context_overflow(error))
                || value.as_str().is_some_and(matches)
                || value.as_u64().is_some_and(|code| {
                    matches!(code, 429 | 500 | 502 | 503 | 504 | 520 | 524 | 525)
                })
        })
}

// Keep only complete, directly nested error fields observed before an EOF at
// the bounded prefix. Unrelated metadata and incomplete values are ignored.
fn provider_prefix_value(body: &[u8]) -> Option<serde_json::Value> {
    use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, Visitor};
    use serde_json::Value;
    use std::fmt;
    struct Root<'a>(&'a mut serde_json::Map<String, Value>);
    struct Fields<'a>(&'a mut serde_json::Map<String, Value>);
    impl<'de> DeserializeSeed<'de> for Root<'_> {
        type Value = ();
        fn deserialize<D: serde::Deserializer<'de>>(
            self,
            d: D,
        ) -> std::result::Result<(), D::Error> {
            struct RootVisitor<'a>(&'a mut serde_json::Map<String, Value>);
            impl<'de> Visitor<'de> for RootVisitor<'_> {
                type Value = ();
                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("error envelope")
                }
                fn visit_map<M: MapAccess<'de>>(
                    self,
                    mut map: M,
                ) -> std::result::Result<(), M::Error> {
                    while let Some(key) = map.next_key::<String>()? {
                        if key == "error" {
                            self.0.clear();
                            map.next_value_seed(Fields(self.0))?;
                        } else {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                    Ok(())
                }
            }
            d.deserialize_map(RootVisitor(self.0))
        }
    }
    impl<'de> DeserializeSeed<'de> for Fields<'_> {
        type Value = ();
        fn deserialize<D: serde::Deserializer<'de>>(
            self,
            d: D,
        ) -> std::result::Result<(), D::Error> {
            struct FieldsVisitor<'a>(&'a mut serde_json::Map<String, Value>);
            impl<'de> Visitor<'de> for FieldsVisitor<'_> {
                type Value = ();
                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("error fields")
                }
                fn visit_map<M: MapAccess<'de>>(
                    self,
                    mut map: M,
                ) -> std::result::Result<(), M::Error> {
                    while let Some(key) = map.next_key::<String>()? {
                        if matches!(key.as_str(), "message" | "code" | "type" | "errorMessage") {
                            self.0.remove(&key);
                            let value = map.next_value::<Value>()?;
                            self.0.insert(key, value);
                        } else {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                    Ok(())
                }
            }
            d.deserialize_map(FieldsVisitor(self.0))
        }
    }
    let mut fields = serde_json::Map::new();
    let mut de = serde_json::Deserializer::from_slice(body);
    match Root(&mut fields).deserialize(&mut de) {
        Err(error) if error.is_eof() && !fields.is_empty() => Some(Value::Object(fields)),
        _ => None,
    }
}

fn permanent_limit_body(bytes: &[u8], complete: bool, secrets: &[String]) -> bool {
    let text = String::from_utf8_lossy(bytes);
    match serde_json::from_slice::<serde_json::Value>(bytes) {
        Ok(value) => permanent_provider_error(&value, secrets),
        // A partial or invalid JSON document can contain arbitrary metadata;
        // do not mistake it for an error message.
        Err(_) if !complete && text.trim_start().starts_with('{') => {
            let Some(value) = provider_prefix_value(bytes) else {
                return false;
            };
            let mut probe = Vec::with_capacity(bytes.len() + 1);
            probe.extend_from_slice(bytes);
            probe.push(if bytes.last().is_some_and(u8::is_ascii_digit) {
                b'0'
            } else {
                b' '
            });
            provider_prefix_value(&probe).is_some_and(|next| next == value)
                && permanent_provider_error(&value, secrets)
        }
        Err(_) if text.trim_start().starts_with(['{', '[']) => false,
        Err(_) => {
            let mut masked = mask_provider_secrets(&String::from_utf8_lossy(bytes), secrets);
            if !complete {
                // A bounded body can end in the middle of an echoed secret.
                let suffix = secrets
                    .iter()
                    .flat_map(|secret| {
                        secret
                            .char_indices()
                            .skip(1)
                            .map(move |(end, _)| &secret[..end])
                    })
                    .filter(|prefix| masked.ends_with(prefix))
                    .map(str::len)
                    .max()
                    .unwrap_or(0);
                masked.truncate(masked.len() - suffix);
            }
            permanent_limit_text(masked.as_bytes(), complete)
        }
    }
}

fn permanent_limit_text(bytes: &[u8], complete: bool) -> bool {
    let text = String::from_utf8_lossy(bytes).to_ascii_lowercase();
    const MARKERS: &[&str] = &[
        "gousagelimiterror",
        "freeusagelimiterror",
        "monthly usage limit reached",
        "available balance",
        "insufficient_quota",
        "out of budget",
        "quota exceeded",
        "billing",
        "subscription_sharing_usage_limit_exceeded",
        "subscription_sharing_workplace_individual_usage_limit_exceeded",
    ];
    if MARKERS.iter().any(|marker| text.contains(marker)) {
        return true;
    }
    text.match_indices("\"code\"").any(|(index, _)| {
        let rest = text[index + 6..].trim_start();
        let Some(rest) = rest.strip_prefix(':') else {
            return false;
        };
        let rest = rest
            .trim_start()
            .strip_prefix('\"')
            .unwrap_or(rest.trim_start());
        rest.strip_prefix("1308").is_some_and(|tail| {
            (complete || !tail.is_empty()) && !tail.starts_with(|c: char| c.is_ascii_digit())
        })
    })
}

/// Session-level retries. Low-level hosts opt in explicitly.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetrySettings {
    pub enabled: bool,
    pub max_retries: u32,
    pub base_delay_ms: u64,
    pub max_agent_delay_ms: u64,
}
impl RetrySettings {
    pub const fn pi_defaults() -> Self {
        Self {
            enabled: true,
            max_retries: 3,
            base_delay_ms: 2000,
            max_agent_delay_ms: 60_000,
        }
    }
    pub fn delay_ms(self, attempt: u32) -> u64 {
        self.base_delay_ms
            .saturating_mul(
                1_u64
                    .checked_shl(attempt.saturating_sub(1))
                    .unwrap_or(u64::MAX),
            )
            .min(self.max_agent_delay_ms)
    }
}
impl Default for RetrySettings {
    fn default() -> Self {
        let mut settings = Self::pi_defaults();
        settings.enabled = false;
        settings
    }
}

#[derive(Clone, Debug, Default)]
pub struct RetryControl {
    settings: Arc<RwLock<RetrySettings>>,
    waiting: Arc<Mutex<Option<CancellationToken>>>,
    response_attempt: Arc<AtomicU32>,
}
impl RetryControl {
    pub fn new(settings: RetrySettings) -> Self {
        let control = Self::default();
        control.configure(settings);
        control
    }
    pub fn settings(&self) -> RetrySettings {
        *self.settings.read().expect("retry settings")
    }
    pub fn configure(&self, settings: RetrySettings) {
        *self.settings.write().expect("retry settings") = settings;
    }
    pub fn set_enabled(&self, enabled: bool) {
        self.settings.write().expect("retry settings").enabled = enabled;
    }
    pub fn is_retrying(&self) -> bool {
        self.waiting.lock().expect("retry wait").is_some()
    }
    pub fn abort(&self) {
        if let Some(cancel) = self.waiting.lock().expect("retry wait").as_ref() {
            cancel.cancel();
        }
    }
    pub(crate) fn response_attempt(&self) -> u32 {
        self.response_attempt.load(Ordering::Relaxed)
    }
    pub(crate) fn track_response_attempt(&self) -> ReportedResponseAttempt<'_> {
        ReportedResponseAttempt(&self.response_attempt)
    }
    pub(crate) fn begin_wait(&self) -> RetryWait {
        let cancel = CancellationToken::new();
        *self.waiting.lock().expect("retry wait") = Some(cancel.clone());
        RetryWait {
            control: self.clone(),
            cancel,
        }
    }
}

// Only the agent response loop writes this counter. Summaries share the
// cancellable wait but have their own retry notifications and attempt budgets.
pub(crate) struct ReportedResponseAttempt<'a>(&'a AtomicU32);

impl ReportedResponseAttempt<'_> {
    pub(crate) fn set(&self, attempt: u32) {
        self.0.store(attempt, Ordering::Relaxed);
    }

    pub(crate) fn pause(&self) -> u32 {
        self.0.swap(0, Ordering::Relaxed)
    }
}

impl Drop for ReportedResponseAttempt<'_> {
    fn drop(&mut self) {
        self.set(0);
    }
}

pub(crate) struct RetryWait {
    control: RetryControl,
    pub(crate) cancel: CancellationToken,
}
impl Drop for RetryWait {
    fn drop(&mut self) {
        self.control.waiting.lock().expect("retry wait").take();
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type")]
pub enum RetryEvent {
    #[serde(rename = "auto_retry_start", rename_all = "camelCase")]
    Start {
        attempt: u32,
        max_attempts: u32,
        delay_ms: u64,
        error_message: String,
    },
    #[serde(rename = "auto_retry_end", rename_all = "camelCase")]
    End {
        success: bool,
        attempt: u32,
        #[serde(skip_serializing_if = "Option::is_none")]
        final_error: Option<String>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn dropping_wait_clears_the_active_retry() {
        let control = RetryControl::default();
        let wait = control.begin_wait();
        assert!(control.is_retrying());
        control.abort();
        assert!(wait.cancel.is_cancelled());
        drop(wait);
        assert!(!control.is_retrying());
    }
    #[test]
    fn delay_doubles_and_caps_with_safe_arithmetic() {
        let settings = RetrySettings::pi_defaults();
        assert_eq!(
            [1, 2, 3, 20].map(|attempt| settings.delay_ms(attempt)),
            [2000, 4000, 8000, 60000]
        );
        assert!(!RetrySettings::default().enabled);
        assert_eq!(
            RetrySettings {
                base_delay_ms: 0,
                ..settings
            }
            .delay_ms(u32::MAX),
            0
        );
        assert_eq!(
            RetrySettings {
                base_delay_ms: u64::MAX,
                ..settings
            }
            .delay_ms(u32::MAX),
            60000
        );
        let event = serde_json::to_value(RetryEvent::Start {
            attempt: 1,
            max_attempts: 3,
            delay_ms: 2000,
            error_message: "temporary".into(),
        })
        .unwrap();
        assert_eq!(event["type"], "auto_retry_start");
        assert_eq!(event["maxAttempts"], 3);
        assert_eq!(event["delayMs"], 2000);
    }
}

#[cfg(test)]
mod quota_tests {
    use super::*;
    #[tokio::test]
    async fn bounded_quota_stream_handles_limits_failures_and_cancellation() {
        use futures_util::stream;
        let chunks = stream::iter(vec![
            Ok::<_, ()>(b"insufficient_".to_vec()),
            Ok(b"quota".to_vec()),
        ]);
        assert!(permanent_provider_limit(chunks, &[]).await);
        let metadata =
            br#"{"error":{"message":"rate limit"},"request_id":"billing-secret"}"#.to_vec();
        assert!(!permanent_provider_limit(stream::iter(vec![Ok::<_, ()>(metadata)]), &[]).await);
        let mut too_long = vec![b'x'; 64 * 1024];
        too_long.extend_from_slice(b"insufficient_quota");
        assert!(!permanent_provider_limit(stream::iter(vec![Ok::<_, ()>(too_long)]), &[]).await);
        let failed = stream::iter(vec![Ok::<_, ()>(b"insufficient_".to_vec()), Err(())]);
        assert!(!permanent_provider_limit(failed, &[]).await);
        let pending = stream::pending::<std::result::Result<Vec<u8>, ()>>();
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(20),
                permanent_provider_limit(pending, &[])
            )
            .await
            .is_err()
        );
        let usage = br#"{"error":{"code":"subscription_sharing_usage_limit_exceeded"}}"#.to_vec();
        let info = provider_limit_info(stream::iter(vec![Ok::<_, ()>(usage)]), &[]).await;
        assert!(info.permanent);
        assert_eq!(
            info.recognized_code,
            Some("subscription_sharing_usage_limit_exceeded")
        );
    }

    #[test]
    fn bounded_json_retains_only_complete_error_fields() {
        let long = "x".repeat(70_000);
        for prefix in [
            r#"{"error":{"type":"insufficient_quota","detail":""#,
            r#"{"request_id":"other","error":{"message":"quota exceeded","extra":""#,
        ] {
            let body = format!("{prefix}{long}\"}}}}");
            assert!(super::permanent_limit_body(
                &body.as_bytes()[..64 * 1024],
                false,
                &[]
            ));
        }
        for prefix in [
            r#"{"request_id":"billing","error":{"message":"temporary","extra":""#,
            r#"{"error":{"metadata":{"type":"insufficient_quota"},"message":"temporary","extra":""#,
            r#"{"error":{"message":"billing"#,
            r#"{"error":{"type":"insufficient_quota","type":""#,
        ] {
            let body = format!("{prefix}{long}");
            assert!(!super::permanent_limit_body(
                &body.as_bytes()[..64 * 1024],
                false,
                &[]
            ));
        }
        assert!(!super::permanent_limit_body(
            br#"{"error":{"type":"insufficient_quota",!"#,
            false,
            &[]
        ));
        assert!(!super::permanent_limit_body(
            br#"{"error":{"code":1308"#,
            false,
            &[]
        ));
        assert!(super::permanent_limit_body(
            br#"{"error":{"code":1308 "#,
            false,
            &[]
        ));
        assert!(super::permanent_limit_body(
            br#"{"error":{"type":"insufficient_quota""#,
            false,
            &[]
        ));
    }

    #[test]
    fn transient_stream_errors_respect_quota_precedence_and_metadata() {
        for value in [
            serde_json::json!({"error":{"message":"rate limit exceeded"}}),
            serde_json::json!({"code":503}),
            serde_json::json!("server_busy"),
        ] {
            assert!(retryable_provider_error(&value, &[]));
        }
        for value in [
            serde_json::json!({"error":{"message":"quota exceeded: rate limit"}}),
            serde_json::json!({"error":{"message":"invalid request"},"request_id":"rate_limit"}),
            serde_json::json!({"error":{"message":"request 14290"}}),
        ] {
            assert!(!retryable_provider_error(&value, &[]));
        }
    }

    #[test]
    fn classifies_temporary_gateway_and_stream_failures() {
        for message in [
            "The upstream provider is temporarily unavailable. Try again shortly.",
            "The provider ended the response before it was complete.",
            "The connection to the provider was reset. Retry shortly.",
            "The provider reported a failure while generating the response.",
            "Provider returned an empty response",
            "The model stopped before completing the response.",
            "Repeat the request later.",
            "Reaching this model's admission ceiling",
            "525 SSL handshake failed",
            "Provider finish_reason: error",
            "read ECONNRESET",
            "Rate limit reached: token limit exceeded",
            "rate_limit: token limit exceeded",
        ] {
            assert!(
                retryable_provider_error(&serde_json::json!(message), &[]),
                "{message}"
            );
        }
        for value in [
            serde_json::json!({"code": 525}),
            serde_json::json!({"error": {"type":"api_error","message":"Please try again."}}),
            serde_json::json!(r#"{"error":{"type":"api_error","message":"Please try again."}}"#),
        ] {
            assert!(retryable_provider_error(&value, &[]), "{value}");
        }
        for value in [
            serde_json::json!("Provider unavailable"),
            serde_json::json!("reference ECONEPIPE_12"),
            serde_json::json!("reference 15259"),
            serde_json::json!("Provider finish_reason: content_filter"),
            serde_json::json!("Upstream response did not include complete usage data"),
            serde_json::json!(
                r#"{"error":{"message":"invalid request"},"details":{"type":"api_error"}}"#
            ),
            serde_json::json!(
                r#"{"error":{"type":"api_error","message":"Monthly quota exceeded"}}"#
            ),
        ] {
            assert!(!retryable_provider_error(&value, &[]), "{value}");
        }
    }

    #[test]
    fn encoded_errors_redact_before_and_after_parsing() {
        let entire = r#"{"message":"rate limit"}"#.to_owned();
        let value = serde_json::json!(entire);
        assert!(!retryable_provider_error(&value, &[entire]));

        let token = "fixture-billing-token".to_owned();
        let encoded = serde_json::json!(
            r#"{"error":{"type":"api_error","message":"try again fixture-billing-token"}}"#
        );
        assert!(!permanent_provider_error(
            &encoded,
            std::slice::from_ref(&token)
        ));
        assert!(retryable_provider_error(&encoded, &[token]));

        let escaped = serde_json::json!(r#"{"error":{"message":"fixture-\u0062illing-token"}}"#);
        assert!(!permanent_provider_error(
            &escaped,
            &["fixture-billing-token".to_owned()]
        ));

        let invalid_after_masking = serde_json::json!(
            r#"{"error":{"message":"invalid request"},"details":42639,"request_id":"rate limit"}"#
        );
        assert!(!retryable_provider_error(
            &invalid_after_masking,
            &["42639".to_owned()]
        ));
        let quota =
            serde_json::json!(r#"{"error":{"type":"insufficient_quota"},"request_id":42639}"#);
        for secret in ["42639", "263"] {
            assert!(permanent_provider_error(&quota, &[secret.to_owned()]));
            assert!(!retryable_provider_error(
                &invalid_after_masking,
                &[secret.to_owned()]
            ));
        }

        let redacted_key =
            serde_json::json!(r#"{"error":{"message":"invalid request"},"message":"rate limit"}"#);
        assert!(!retryable_provider_error(
            &redacted_key,
            &["error".to_owned()]
        ));
    }

    #[test]
    fn transient_patterns_and_secret_masking_follow_pi() {
        let partial_secret = ["sk-provider-billing-secret".to_owned()];
        assert!(!permanent_limit_body(
            b"rate limit sk-provider-billing",
            false,
            &partial_secret
        ));
        let secrets = provider_error_secrets(
            Some("sk-provider-billing-secret"),
            [("x-custom", "Bearer header-quota exceeded-secret")].into_iter(),
        );
        for message in [
            "rate limit",
            "rate-limit",
            "rate_limit",
            "request to host failed, reason:",
        ] {
            assert!(
                retryable_provider_error(&serde_json::json!(message), &secrets),
                "{message}"
            );
        }
        for message in [
            "rate---limit",
            "server busy",
            "t o o many requests",
            "rate limit sk-provider-billing-secret quota exceeded",
        ] {
            assert!(
                !retryable_provider_error(&serde_json::json!(message), &secrets),
                "{message}"
            );
        }
        for secret in ["sk-provider-billing-secret", "header-quota exceeded-secret"] {
            let value = serde_json::json!({"error":{"message":format!("rate limit {secret}")}});
            assert!(!permanent_provider_error(&value, &secrets));
            assert!(retryable_provider_error(&value, &secrets));
        }
    }

    const TRANSIENT_EXAMPLES: &[&str] = &[
        "overloaded",
        "server_busy",
        "rate limit",
        "service is temporarily unavailable",
        "service-is-unavailable",
        "server error",
        "timeout",
        "request to host failed, reason:",
        "resourceexhausted",
        "429",
        "503",
    ];

    #[test]
    fn transient_messages_survive_header_collisions_and_secret_echoes() {
        for message in TRANSIENT_EXAMPLES {
            let value = serde_json::json!({"error":{"message":message}});
            let baseline = retryable_provider_error(&value, &[]);
            assert!(baseline, "fixture must be a Pi transient: {message}");
            let secrets = provider_error_secrets(
                Some("sk-provider-billing-secret"),
                [("x-custom", *message)].into_iter(),
            );
            assert!(
                retryable_provider_error(&value, &secrets),
                "header collision: {message}"
            );
            let echo = serde_json::json!({"error":{"message":format!("{message} sk-provider-billing-secret")}});
            assert!(
                retryable_provider_error(&echo, &secrets),
                "credential echo: {message}"
            );
            assert!(
                !permanent_provider_error(&echo, &secrets),
                "credential echo: {message}"
            );
        }
        for phrase in [
            "timeout",
            "service-is-unavailable",
            "rate:limit",
            "rate:",
            "http/2",
            "rate",
            "service",
        ] {
            assert!(!should_mask_provider_secret(phrase), "{phrase}");
        }
    }

    #[test]
    fn complete_credentials_are_masked_even_when_they_contain_retry_markers() {
        for header in [
            "Bearer  sk-billing-timeout-secret",
            "bEaReR\t\t sk-billing-timeout-secret",
        ] {
            let secrets = provider_error_secrets(None, [("x-custom", header)].into_iter());
            let echo = serde_json::json!("sk-billing-timeout-secret");
            assert!(!permanent_provider_error(&echo, &secrets));
            assert!(!retryable_provider_error(&echo, &secrets));
        }
        for credential in ["sk-billing-timeout-secret", "sk-timeout-secret", "timeout"] {
            let secrets =
                provider_error_secrets(Some(credential), [("x-custom", "timeout")].into_iter());
            let echo = serde_json::json!({"error":{"message":credential}});
            assert!(!permanent_provider_error(&echo, &secrets), "{credential}");
            assert!(!retryable_provider_error(&echo, &secrets), "{credential}");
            if credential != "timeout" {
                let actual =
                    serde_json::json!({"error":{"message":format!("timeout {credential}")}});
                assert!(retryable_provider_error(&actual, &secrets));
                assert!(!permanent_provider_error(&actual, &secrets));
            }
        }
        let secrets = provider_error_secrets(
            None,
            [
                ("x-custom", "timeout"),
                ("x-custom", "sk-billing-timeout-secret"),
            ]
            .into_iter(),
        );
        assert!(retryable_provider_error(
            &serde_json::json!("timeout"),
            &secrets
        ));
        assert!(!permanent_provider_error(
            &serde_json::json!("sk-billing-timeout-secret"),
            &secrets
        ));
        assert!(!retryable_provider_error(
            &serde_json::json!("sk-billing-timeout-secret"),
            &secrets
        ));
    }

    #[test]
    fn auth_header_values_are_masked_even_if_they_match_errors() {
        for name in [
            "authorization",
            "proxy-authorization",
            "x-api-key",
            "api-key",
            "x-goog-api-key",
            "x-auth-token",
            "x-custom-api-key",
        ] {
            for value in ["quota exceeded", "timeout"] {
                let secrets = provider_error_secrets(None, [(name, value)].into_iter());
                assert!(
                    !permanent_provider_error(&serde_json::json!(value), &secrets),
                    "{name} {value}"
                );
                assert!(
                    !retryable_provider_error(&serde_json::json!(value), &secrets),
                    "{name} {value}"
                );
            }
        }
        let routing = provider_error_secrets(
            None,
            [("x-tenant", "quota exceeded"), ("x-routing", "timeout")].into_iter(),
        );
        assert!(permanent_provider_error(
            &serde_json::json!("quota exceeded"),
            &routing
        ));
        assert!(retryable_provider_error(
            &serde_json::json!("timeout"),
            &routing
        ));
    }

    #[test]
    fn ordinary_header_values_do_not_hide_quota_markers() {
        let headers = ["billing", "quota", "quota exceeded", "BILLING"];
        let secrets = provider_error_secrets(
            Some("sk-provider-billing-secret"),
            headers.into_iter().map(|value| ("x-custom", value)),
        );
        for message in ["billing limit reached", "quota exceeded"] {
            let value = serde_json::json!({"error":{"message": message}});
            assert!(permanent_provider_error(&value, &secrets), "{message}");
            assert!(
                permanent_limit_body(message.as_bytes(), true, &secrets),
                "{message}"
            );
        }
        let value =
            serde_json::json!({"error":{"message":"rate limit sk-provider-billing-secret"}});
        assert!(!permanent_provider_error(&value, &secrets));
        assert!(retryable_provider_error(&value, &secrets));
    }

    #[test]
    fn partial_transient_headers_do_not_hide_errors_or_expose_credentials() {
        let secrets = provider_error_secrets(
            Some("sk-billing-timeout-secret"),
            [("x-custom", "rate:"), ("x-custom", "http/2")].into_iter(),
        );
        for message in ["rate:limit", "http/2 stream failed"] {
            let value = serde_json::json!({"error":{"message": format!("{message} sk-billing-timeout-secret")}});
            assert!(retryable_provider_error(&value, &secrets), "{message}");
            assert!(!permanent_provider_error(&value, &secrets), "{message}");
        }
        let echo = serde_json::json!("sk-billing-timeout-secret");
        assert!(!permanent_provider_error(&echo, &secrets));
        assert!(!retryable_provider_error(&echo, &secrets));
    }

    #[test]
    fn permanent_limits_match_pi_without_matching_longer_codes() {
        for value in [
            "insufficient_quota",
            "Billing limit",
            r#"{"code":"1308"}"#,
            "FreeUsageLimitError",
        ] {
            assert!(permanent_limit_text(value.as_bytes(), true));
        }
        for value in ["rate limit exceeded", r#"{"code":13080}"#] {
            assert!(!permanent_limit_text(value.as_bytes(), true));
        }
        assert!(!permanent_limit_body(br#"{"code":1308"#, false, &[]));
        assert!(!permanent_limit_body(
            br#"{"request_id":"billing-secret"}"#,
            true,
            &[]
        ));
        assert!(permanent_provider_error(
            &serde_json::json!({"error":{"code":1308}}),
            &[]
        ));
        assert!(permanent_provider_error(
            &serde_json::json!({"error":{"message":"quota exceeded"}}),
            &[]
        ));
    }
}

// Pi's context-overflow detection excludes throttling before matching provider
// messages. This returns only a boolean and never emits provider error text.
pub(crate) fn context_overflow_error(message: &str) -> bool {
    // Bedrock diagnostics can contain provider-controlled request IDs. Those
    // are metadata, not evidence about the error itself.
    let message = if message.starts_with("Bedrock error") {
        message
            .rsplit_once(": request id: ")
            .map_or(message, |(error, _)| error)
    } else {
        message
    };
    static EXCLUDED: std::sync::OnceLock<regex::RegexSet> = std::sync::OnceLock::new();
    static OVERFLOW: std::sync::OnceLock<regex::RegexSet> = std::sync::OnceLock::new();
    let excluded = EXCLUDED.get_or_init(|| {
        regex::RegexSet::new([
            r"(?i)^(throttling error|service unavailable):",
            r"(?i)rate limit",
            r"(?i)too many requests",
        ])
        .expect("static non-overflow patterns")
    });
    if excluded.is_match(message) {
        return false;
    }
    OVERFLOW.get_or_init(|| regex::RegexSet::new([
        r"(?i)prompt (?:is )?too long",
        r"(?i)prompt exceeds max length",
        r"(?i)request_too_large",
        r"(?i)input is too long for requested model",
        r"(?i)exceeds the context window",
        r"(?i)exceeds (?:the )?(?:model'?s )?maximum context length(?: of [0-9,]+ tokens?|\s*\([0-9,]+\))",
        r"(?i)context window exceeded",
        r"(?i)input token count.*exceeds the maximum",
        r"(?i)maximum prompt length is [0-9]+",
        r"(?i)reduce the length of the messages",
        r"(?i)maximum context length is [0-9]+ tokens",
        r"(?i)exceeds (?:the )?maximum allowed input length of [0-9,]+ tokens?",
        r"(?i)input \([0-9]+ tokens\) is longer than the model'?s context length \([0-9]+ tokens\)",
        r"(?i)exceeds the limit of [0-9]+",
        r"(?i)exceeds the available context size",
        r"(?i)greater than the context length",
        r"(?i)context window exceeds limit",
        r"(?i)exceeded model token limit",
        r"(?i)too large for model with [0-9]+ maximum context length",
        r"(?i)prompt has [0-9,]+ tokens?, but the configured context size is [0-9,]+ tokens?",
        r"(?i)model_context_window_exceeded",
        r"(?i)prompt too long; exceeded (?:max )?context length",
        r"(?i)range of input length should be",
        r"(?i)context[_ ]length[_ ]exceeded",
        r"(?i)too many tokens",
        r"(?i)token limit exceeded",
        r"(?i)^(?:[A-Za-z0-9_ -]+ API error \(413\):|413(?:\s|:|$))",
    ]).expect("static overflow patterns")).is_match(message)
}

/// Recognize an overflow only in the provider error itself, after removing
/// configured secrets. Request IDs and other envelope metadata are ignored.
#[doc(hidden)]
pub fn provider_context_overflow(value: &serde_json::Value, secrets: &[String]) -> bool {
    let value = sanitized_provider_error(value, secrets);
    let error = value.get("error").unwrap_or(&value);
    !is_permanent_provider_error(error) && is_provider_context_overflow(error)
}

fn is_provider_context_overflow(error: &serde_json::Value) -> bool {
    if let Some(text) = error.as_str() {
        return context_overflow_error(text);
    }
    let Some(object) = error.as_object() else {
        return false;
    };
    if ["type", "code"]
        .iter()
        .filter_map(|key| object.get(*key).and_then(serde_json::Value::as_str))
        .any(|value| {
            let value = value.to_ascii_lowercase();
            value.contains("rate_limit")
                || value.contains("too_many_requests")
                || value.contains("throttl")
        })
    {
        return false;
    }
    let fields = ["message", "code", "type", "errorMessage"]
        .iter()
        .filter_map(|key| object.get(*key).and_then(serde_json::Value::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    context_overflow_error(&fields)
}

/// Inspect only a bounded, time-limited error body. No response text is
/// returned or logged, and incomplete or unrecognized input fails closed.
#[doc(hidden)]
pub async fn provider_context_overflow_stream<S, B, E>(stream: S, secrets: &[String]) -> bool
where
    S: futures_util::Stream<Item = std::result::Result<B, E>>,
    B: AsRef<[u8]>,
{
    provider_context_overflow_stream_or_empty(stream, secrets, false).await
}

/// Recognize context overflow in an already bounded provider error body.
#[doc(hidden)]
pub fn provider_context_overflow_from_bytes(
    bytes: &[u8],
    complete: bool,
    secrets: &[String],
) -> bool {
    match serde_json::from_slice::<serde_json::Value>(bytes) {
        Ok(value) => provider_context_overflow(&value, secrets),
        Err(_) if !complete => provider_prefix_value(bytes)
            .is_some_and(|value| provider_context_overflow(&value, secrets)),
        Err(_) => {
            let text = String::from_utf8_lossy(bytes);
            !text.trim_start().starts_with(['{', '['])
                && context_overflow_error(&mask_provider_secrets(&text, secrets))
        }
    }
}

/// Recognize an empty, completely received body only when the caller has
/// established that the provider and status use Pi's bodyless-overflow rule.
#[doc(hidden)]
pub async fn provider_context_overflow_stream_or_empty<S, B, E>(
    stream: S,
    secrets: &[String],
    empty_is_overflow: bool,
) -> bool
where
    S: futures_util::Stream<Item = std::result::Result<B, E>>,
    B: AsRef<[u8]>,
{
    read_provider_error_body(stream).await.is_some_and(|bytes| {
        (bytes.is_empty() && empty_is_overflow)
            || provider_context_overflow_from_bytes(&bytes, true, secrets)
    })
}

/// Read a complete, bounded provider error body without logging it.
#[doc(hidden)]
pub async fn read_provider_error_body<S, B, E>(stream: S) -> Option<Vec<u8>>
where
    S: futures_util::Stream<Item = std::result::Result<B, E>>,
    B: AsRef<[u8]>,
{
    use futures_util::StreamExt;
    crate::runtime::time::timeout(std::time::Duration::from_secs(2), async {
        futures_util::pin_mut!(stream);
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.ok()?;
            if bytes.len().saturating_add(chunk.as_ref().len()) > 64 * 1024 {
                return None;
            }
            bytes.extend_from_slice(chunk.as_ref());
        }
        Some(bytes)
    })
    .await
    .ok()
    .flatten()
}

#[cfg(test)]
mod overflow_tests {
    use super::{context_overflow_error, provider_context_overflow};

    #[test]
    fn bounded_overflow_uses_an_error_field_without_scanning_metadata() {
        let body = br#"{"error":{"code":"context_length_exceeded"},"metadata":"unfinished"#;
        assert!(super::provider_context_overflow_from_bytes(
            body,
            false,
            &[]
        ));
        let metadata = br#"{"metadata":"context_length_exceeded","unfinished":""#;
        assert!(!super::provider_context_overflow_from_bytes(
            metadata,
            false,
            &[]
        ));
    }

    #[tokio::test]
    async fn bodyless_overflow_requires_complete_successful_stream() {
        use futures_util::stream;
        assert!(
            super::provider_context_overflow_stream_or_empty(
                stream::empty::<Result<&[u8], ()>>(),
                &[],
                true
            )
            .await
        );
        assert!(
            !super::provider_context_overflow_stream_or_empty(
                stream::empty::<Result<&[u8], ()>>(),
                &[],
                false
            )
            .await
        );
        assert!(
            !super::provider_context_overflow_stream_or_empty(
                stream::iter([Err::<&[u8], _>(())]),
                &[],
                true
            )
            .await
        );
        assert!(
            !super::provider_context_overflow_stream_or_empty(
                stream::iter([Ok::<_, ()>(b" ".as_slice())]),
                &[],
                true
            )
            .await
        );
    }

    #[tokio::test]
    async fn overflow_stream_respects_json_boundaries_and_limits() {
        use futures_util::stream;
        let chunks = stream::iter(vec![
            Ok::<_, ()>(br#"{"error":{"message":"prompt is "#.as_slice()),
            Ok(br#"too long"}}"#.as_slice()),
        ]);
        assert!(super::provider_context_overflow_stream(chunks, &[]).await);
        let truncated = stream::iter(vec![Ok::<_, ()>(
            br#"{"error":{"message":"prompt is too long"#.as_slice(),
        )]);
        assert!(!super::provider_context_overflow_stream(truncated, &[]).await);
        let oversized = vec![b'x'; 64 * 1024 + 1];
        assert!(
            !super::provider_context_overflow_stream(
                stream::iter(vec![Ok::<_, ()>(oversized)]),
                &[]
            )
            .await
        );
        let secret = stream::iter(vec![Ok::<_, ()>(b"prompt is too long".as_slice())]);
        assert!(
            !super::provider_context_overflow_stream(secret, &["prompt is too long".into()]).await
        );
    }

    #[test]
    fn provider_overflow_ignores_metadata_secrets_and_rate_limits() {
        use serde_json::json;
        assert!(provider_context_overflow(
            &json!({"error":{"message":"prompt is too long"}}),
            &[]
        ));
        assert!(!provider_context_overflow(
            &json!({"error":{"message":"unrelated"},"request_id":"prompt is too long"}),
            &[]
        ));
        assert!(!provider_context_overflow(
            &json!({"error":{"message":"prompt is too long"}}),
            &["prompt is too long".into()]
        ));
        assert!(!provider_context_overflow(
            &json!({"error":{"type":"rate limit", "message":"too many tokens"}}),
            &[]
        ));
        assert!(!provider_context_overflow(
            &json!({"error":{"type":"rate_limit_error", "message":"too many tokens"}}),
            &[]
        ));
        assert!(!provider_context_overflow(
            &json!({"error":{"message":"quota exceeded: too many tokens"}}),
            &[]
        ));
    }

    #[test]
    fn pi_overflow_patterns_exclude_rate_limits_and_body_statuses() {
        for message in [
            "prompt is too long: 213462 tokens > 200000 maximum",
            "Input length (265330) exceeds model's maximum context length (262144)",
            "The input token count 1196265 exceeds the maximum number of tokens allowed",
            "context_length_exceeded",
            "Anthropic API error (413): request too large",
            "413 status code (no body)",
        ] {
            assert!(context_overflow_error(message), "{message}");
        }
        for message in [
            "Throttling error: too many tokens; retry later",
            "rate limit: too many tokens",
            "too many requests: context window exceeded",
            "error body mentions 413 but is unrelated",
            "temporary network failure",
            "Bedrock error: ValidationException: invalid request: request id: context_length_exceeded",
        ] {
            assert!(!context_overflow_error(message), "{message}");
        }
    }
}
