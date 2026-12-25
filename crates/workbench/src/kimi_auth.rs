//! Kimi Code device authorization and Pi-compatible credentials.
use pi_rs::{Error, Result};
use reqwest::{Client, Url};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const CLIENT_ID: &str = "17e5f671-d194-4dfb-9706-5516cb48c098";
const GRANT: &str = "urn:ietf:params:oauth:grant-type:device_code";
const REFRESH_TIMEOUT: Duration = Duration::from_secs(15);
#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Credential {
    pub access: String,
    pub refresh: String,
    pub expires: u64,
    #[serde(rename = "type")]
    pub kind: String,
}
#[derive(Deserialize)]
struct Token {
    access_token: String,
    refresh_token: String,
    expires_in: u64,
}
#[derive(Deserialize)]
struct Device {
    device_code: String,
    user_code: String,
    verification_uri: String,
    verification_uri_complete: String,
    interval: Option<f64>,
    expires_in: Option<f64>,
}
fn error(message: &str) -> Error {
    Error::Config(format!("Kimi Code OAuth: {message}"))
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
fn seconds(value: Option<f64>, default: f64) -> Duration {
    Duration::from_secs_f64(
        value
            .filter(|n| n.is_finite() && *n > 0.0)
            .unwrap_or(default)
            .min(86400.0),
    )
}
fn trusted(value: &str) -> Result<Url> {
    let url = Url::parse(value).map_err(|_| error("invalid URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(error("invalid URL"));
    }
    Ok(url)
}
fn host() -> Result<Url> {
    let value = std::env::var("KIMI_CODE_OAUTH_HOST")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("KIMI_OAUTH_HOST")
                .ok()
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| "https://auth.kimi.com".into());
    let url = trusted(&value)?;
    if url.scheme() != "https"
        && !matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
    {
        return Err(error("OAuth host must use HTTPS or loopback HTTP"));
    }
    if url.query().is_some() {
        return Err(error("invalid OAuth host"));
    }
    Ok(url)
}
#[derive(Clone)]
struct Service {
    host: Url,
    client: Client,
}
impl Service {
    fn new(settings: &super::config::Settings) -> Result<Self> {
        let mut builder = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30));
        for proxy in super::http_proxy::configured(settings)? {
            builder = builder.proxy(proxy);
        }
        if let Some(timeout) = settings.http_idle_timeout() {
            builder = builder.read_timeout(timeout);
        }
        Ok(Self {
            host: host()?,
            client: builder.build().map_err(|_| error("cannot create client"))?,
        })
    }
    async fn post(
        &self,
        path: &str,
        form: &[(&str, &str)],
    ) -> Result<(reqwest::StatusCode, Value)> {
        let url = format!("{}/{}", self.host.as_str().trim_end_matches('/'), path);
        let mut encoded = Url::parse("https://localhost").unwrap();
        encoded.query_pairs_mut().extend_pairs(form.iter().copied());
        let mut response = self
            .client
            .post(url)
            .header("accept", "application/json")
            .header("content-type", "application/x-www-form-urlencoded")
            .body(encoded.query().unwrap_or_default().to_owned())
            .send()
            .await
            .map_err(|_| error("request failed"))?;
        let status = response.status();
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| error("request failed"))?
        {
            if body.len() + chunk.len() > 65536 {
                return Err(error("response too large"));
            }
            body.extend_from_slice(&chunk);
        }
        Ok((status, serde_json::from_slice(&body).unwrap_or(Value::Null)))
    }
    async fn login(&self, announce: impl Fn(&Url, &str)) -> Result<Credential> {
        let (status, json) = self
            .post(
                "api/oauth/device_authorization",
                &[("client_id", CLIENT_ID)],
            )
            .await?;
        if !status.is_success() {
            return Err(error(&format!("device authorization failed ({status})")));
        }
        let device: Device = serde_json::from_value(json)
            .map_err(|_| error("invalid device authorization response"))?;
        if !super::model_auth::valid_key(&device.device_code)
            || !super::model_auth::valid_key(&device.user_code)
        {
            return Err(error("invalid device code"));
        }
        trusted(&device.verification_uri)?;
        let verification = trusted(&device.verification_uri_complete)?;
        announce(&verification, &device.user_code);
        let mut interval = seconds(device.interval, 5.0).max(Duration::from_secs(1));
        let poll = async {
            loop {
                tokio::time::sleep(interval).await;
                let (status, json) = self
                    .post(
                        "api/oauth/token",
                        &[
                            ("client_id", CLIENT_ID),
                            ("device_code", &device.device_code),
                            ("grant_type", GRANT),
                        ],
                    )
                    .await?;
                if status.is_success() && json["access_token"].is_string() {
                    return credential(json);
                }
                match json["error"].as_str() {
                    Some("authorization_pending") => (),
                    Some("slow_down") => {
                        interval = json["interval"]
                            .as_f64()
                            .filter(|v| v.is_finite() && *v > 0.0)
                            .map(|v| seconds(Some(v), 5.0).max(Duration::from_secs(1)))
                            .unwrap_or(interval.saturating_add(Duration::from_secs(5)))
                    }
                    Some("expired_token") => return Err(error("device authorization expired")),
                    Some("access_denied") => return Err(error("authorization denied")),
                    _ => return Err(error(&format!("device token request failed ({status})"))),
                }
            }
        };
        tokio::time::timeout(seconds(device.expires_in, 900.0), poll)
            .await
            .map_err(|_| error("device authorization expired"))?
    }
    async fn refresh(&self, refresh: &str, deadline: Instant) -> Result<Credential> {
        for attempt in 0..4 {
            if attempt > 0 {
                let backoff = Duration::from_secs(1 << (attempt - 1));
                if deadline.saturating_duration_since(Instant::now()) <= backoff {
                    return Err(error("token refresh timed out"));
                }
                tokio::time::sleep(backoff).await;
            }
            if Instant::now() >= deadline {
                return Err(error("token refresh timed out"));
            }
            // Once the POST is admitted, a late response can be the only
            // copy of a rotated credential. Use the HTTP request's timeout.
            let response = self
                .post(
                    "api/oauth/token",
                    &[
                        ("client_id", CLIENT_ID),
                        ("grant_type", "refresh_token"),
                        ("refresh_token", refresh),
                    ],
                )
                .await;
            match response {
                Ok((status, json)) if status.is_success() => return credential(json),
                Ok((status, json))
                    if status == 401 || status == 403 || json["error"] == "invalid_grant" =>
                {
                    return Err(error("refresh unauthorized; sign in again"));
                }
                Ok((status, _)) if (status == 429 || status.is_server_error()) && attempt < 3 => (),
                Ok((status, _)) => return Err(error(&format!("refresh failed ({status})"))),
                Err(_) if attempt < 3 => (),
                Err(e) => return Err(e),
            }
        }
        Err(error("refresh failed"))
    }
}
fn credential(json: Value) -> Result<Credential> {
    let token: Token = serde_json::from_value(json).map_err(|_| error("invalid token response"))?;
    if !super::model_auth::valid_key(&token.access_token)
        || !super::model_auth::valid_key(&token.refresh_token)
        || token.expires_in == 0
    {
        return Err(error("invalid token response"));
    }
    Ok(Credential {
        kind: "oauth".into(),
        access: token.access_token,
        refresh: token.refresh_token,
        expires: now().saturating_add(token.expires_in.saturating_mul(1000)),
    })
}
fn auth_path() -> std::path::PathBuf {
    super::config::agent_dir().join("auth.json")
}
#[cfg(test)]
fn load(path: &std::path::Path) -> Result<Option<Credential>> {
    let value = super::config::read_object_unlocked(path)?;
    parse_credential(&value)
}
fn parse_credential(value: &Value) -> Result<Option<Credential>> {
    let Some(entry) = value.get("kimi-coding").filter(|e| e["type"] == "oauth") else {
        return Ok(None);
    };
    let credential: Credential =
        serde_json::from_value(entry.clone()).map_err(|_| error("invalid saved credentials"))?;
    if !super::model_auth::valid_key(&credential.access)
        || !super::model_auth::valid_key(&credential.refresh)
    {
        return Err(error("invalid saved credentials"));
    }
    Ok(Some(credential))
}
fn save(path: &std::path::Path, guard: &super::auth_lock::Guard, value: &Credential) -> Result<()> {
    super::config::update_object_locked(path, Some(guard), |data| {
        data.insert("kimi-coding".into(), serde_json::to_value(value)?);
        Ok(())
    })
}
pub(super) async fn login(
    settings: &super::config::Settings,
    announce: impl Fn(&Url, &str),
) -> Result<()> {
    let value = Service::new(settings)?.login(announce).await?;
    let path = auth_path();
    let guard = super::auth_lock::acquire_async(&path).await?;
    save(&path, &guard, &value)
}
pub(super) async fn logout() -> Result<bool> {
    let path = auth_path();
    let guard = super::auth_lock::acquire_async(&path).await?;
    let mut removed = false;
    super::config::update_object_locked(&path, Some(&guard), |data| {
        if data
            .get("kimi-coding")
            .is_some_and(|v| v["type"] == "oauth" || v["type"] == "api_key")
        {
            data.remove("kimi-coding");
            removed = true;
        }
        Ok(())
    })?;
    Ok(removed)
}
const NORMAL_MINIMUM: Duration = Duration::from_secs(300);
fn expires_soon(value: &Credential, minimum: Duration) -> bool {
    value.expires <= now().saturating_add(minimum.as_millis().try_into().unwrap_or(u64::MAX))
}
async fn access_at(
    path: std::path::PathBuf,
    service: Service,
    minimum: Option<Duration>,
    no_refresh: bool,
) -> Result<String> {
    let refresh_window = minimum.unwrap_or_default().max(NORMAL_MINIMUM);
    let guard = match super::auth_lock::acquire_async(&path).await {
        Ok(guard) => guard,
        Err(err) => {
            let stored = super::config::read_readonly_auth(&path, err)?;
            let value =
                parse_credential(&stored)?.ok_or_else(|| error("credentials not configured"))?;
            if no_refresh || !expires_soon(&value, refresh_window) {
                return Ok(value.access);
            }
            return Err(error("cannot refresh credentials in a read-only store"));
        }
    };
    let value = parse_credential(&super::config::read_auth_object_locked(&guard)?)?
        .ok_or_else(|| error("credentials not configured"))?;
    guard.check()?;
    if no_refresh || !expires_soon(&value, refresh_window) {
        return Ok(value.access);
    }
    // Tokio waits for started blocking tasks on runtime shutdown. The separate
    // runtime keeps the exchange alive even when the caller's runtime stops.
    let deadline = Instant::now() + REFRESH_TIMEOUT;
    let worker = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| error("cannot start refresh runtime"))?;
        let barrier = super::process::refresh_barrier()?;
        let guard = super::process::guard_refresh_auth(barrier, guard);
        let previous = serde_json::to_value(&value)?;
        let value = runtime.block_on(service.refresh(&value.refresh, deadline))?;
        super::config::update_object_locked(&path, Some(&guard), |data| {
            let unchanged = data.get("kimi-coding").is_some_and(|current| {
                ["type", "access", "refresh", "expires"]
                    .iter()
                    .all(|key| current[*key] == previous[*key])
            });
            if !unchanged {
                return Err(error("credentials changed during refresh"));
            }
            data.insert("kimi-coding".into(), serde_json::to_value(&value)?);
            Ok(())
        })?;
        // Pi applies the same five-minute floor when an explicit minimum is
        // requested after refresh; ordinary model access accepts the new token.
        if minimum.is_some() && expires_soon(&value, refresh_window) {
            return Err(error("refreshed token expires too soon"));
        }
        Ok(value.access)
    });
    tokio::time::timeout_at(deadline.into(), worker)
        .await
        .map_err(|_| error("token refresh timed out"))?
        .map_err(|_| error("refresh task failed"))?
}
pub(super) async fn access(
    settings: &super::config::Settings,
    minimum: Option<Duration>,
    no_refresh: bool,
) -> Result<String> {
    access_at(auth_path(), Service::new(settings)?, minimum, no_refresh).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn device_poll_and_rotating_refresh_use_upstream_protocol() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let responses = [
                r#"{"device_code":"device","user_code":"CODE","verification_uri":"https://kimi.example/code","verification_uri_complete":"https://kimi.example/code?user_code=CODE","interval":0.01,"expires_in":10}"#,
                r#"{"error":"authorization_pending"}"#,
                r#"{"access_token":"first","refresh_token":"rotate-1","expires_in":3600}"#,
                r#"{"access_token":"second","refresh_token":"rotate-2","expires_in":3600}"#,
            ];
            let mut requests = Vec::new();
            for (index, body) in responses.iter().enumerate() {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                loop {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap();
                    assert!(n > 0);
                    bytes.extend_from_slice(&buf[..n]);
                    if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                        let header = String::from_utf8_lossy(&bytes[..end]).to_lowercase();
                        let len = header
                            .lines()
                            .find_map(|line| {
                                line.strip_prefix("content-length: ")
                                    .and_then(|v| v.parse::<usize>().ok())
                            })
                            .unwrap();
                        if bytes.len() >= end + 4 + len {
                            break;
                        }
                    }
                }
                requests.push(String::from_utf8(bytes).unwrap());
                let status = if index == 1 {
                    "400 Bad Request"
                } else {
                    "200 OK"
                };
                stream.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            }
            requests
        });
        let service = Service {
            host: Url::parse(&origin).unwrap(),
            client: Client::builder().no_proxy().build().unwrap(),
        };
        let token = service
            .login(|url, code| {
                assert_eq!(url.as_str(), "https://kimi.example/code?user_code=CODE");
                assert_eq!(code, "CODE");
            })
            .await
            .unwrap();
        assert_eq!(token.access, "first");
        let updated = service
            .refresh(&token.refresh, Instant::now() + REFRESH_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(updated.refresh, "rotate-2");
        let requests = server.await.unwrap();
        assert!(requests[0].starts_with("POST /api/oauth/device_authorization "));
        assert!(requests[0].contains(&format!("client_id={CLIENT_ID}")));
        assert!(requests[1].contains("device_code=device"));
        assert!(
            requests[1]
                .contains("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Adevice_code")
        );
        assert!(requests[3].contains("grant_type=refresh_token"));
        assert!(requests[3].contains("refresh_token=rotate-1"));
        let json = serde_json::to_value(updated).unwrap();
        assert_eq!(json["type"], "oauth");
        assert_eq!(json["access"], "second");
        assert_eq!(json["refresh"], "rotate-2");
        assert!(json["expires"].as_u64().unwrap() > now());
    }
    #[test]
    fn rejects_invalid_tokens_and_urls() {
        assert!(credential(serde_json::json!({"access_token":"a","expires_in":5})).is_err());
        assert!(
            credential(serde_json::json!({"access_token":"a","refresh_token":"b","expires_in":0}))
                .is_err()
        );
        assert!(trusted("javascript:alert(1)").is_err());
    }
    fn fixture(path: &std::path::Path, expires: u64) {
        std::fs::write(path, serde_json::json!({"kimi-coding":{"type":"oauth","access":"old","refresh":"old-refresh","expires":expires},"other":{"type":"api_key","key":"keep"}}).to_string()).unwrap();
    }
    async fn refresh_server(
        expires_in: u64,
    ) -> (
        Service,
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            // Fail instead of hanging `started.await` when no request arrives.
            let (mut stream, _) = tokio::time::timeout(Duration::from_secs(20), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let mut request = [0u8; 4096];
            let n = stream.read(&mut request).await.unwrap();
            assert!(String::from_utf8_lossy(&request[..n]).starts_with("POST /api/oauth/token "));
            started_tx.send(()).unwrap();
            reply_rx.await.unwrap();
            let body = format!(
                r#"{{"access_token":"new","refresh_token":"rotated","expires_in":{expires_in}}}"#
            );
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        });
        (
            Service {
                host,
                client: Client::builder().no_proxy().build().unwrap(),
            },
            started_rx,
            reply_tx,
            task,
        )
    }
    #[tokio::test]
    async fn caller_deadline_preserves_a_late_rotating_response() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        fixture(&path, now());
        let (service, started, reply, server) = refresh_server(3600).await;
        let mut refresh = tokio::spawn(access_at(path.clone(), service.clone(), None, false));
        tokio::select! {
            started = started => started.unwrap(),
            _ = &mut refresh => panic!("refresh did not reach the fixture before timing out"),
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(14)).await;
        tokio::task::yield_now().await;
        assert!(!refresh.is_finished());
        // Give the timer wheel and the refresh task a chance to run without
        // extending the caller's deadline by several seconds of real time.
        for _ in 0..25 {
            if refresh.is_finished() {
                break;
            }
            tokio::time::advance(Duration::from_millis(100)).await;
        }
        assert!(
            refresh.is_finished(),
            "caller must stop waiting by 16.5 seconds while the reply is held"
        );
        let result = refresh.await.unwrap();
        tokio::time::resume();
        assert!(matches!(result, Err(err) if err.to_string().contains("token refresh timed out")));
        reply.send(()).unwrap();
        server.await.unwrap();
        let late = tokio::time::timeout(
            Duration::from_secs(5),
            access_at(path.clone(), service, None, false),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(late, "new");
        assert_eq!(load(&path).unwrap().unwrap().refresh, "rotated");
    }

    #[tokio::test]
    async fn shared_pi_lock_serializes_refresh_and_api_key_writer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        fixture(&path, now() + 60_000);
        // Simulate Pi's proper-lockfile holder, whose lock is a directory.
        let lock = dir.path().join("auth.json.lock");
        std::fs::create_dir(&lock).unwrap();
        let (service, mut started, reply, server) = refresh_server(3600).await;
        let task = tokio::spawn(access_at(path.clone(), service.clone(), None, false));
        assert!(
            tokio::time::timeout(Duration::from_millis(150), &mut started)
                .await
                .is_err()
        );
        std::fs::remove_dir(&lock).unwrap();
        started.await.unwrap();
        let second = tokio::spawn(access_at(path.clone(), service, None, false));
        let writer_path = path.clone();
        let writer = std::thread::spawn(move || {
            super::super::config::update_object(&writer_path, |data| {
                data.insert(
                    "kimi-coding".into(),
                    serde_json::json!({"type":"api_key","key":"user-key"}),
                );
                Ok(())
            })
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!writer.is_finished());
        reply.send(()).unwrap();
        assert_eq!(task.await.unwrap().unwrap(), "new");
        server.await.unwrap();
        writer.join().unwrap().unwrap();
        // The second caller either observes the rotated credential or the API key.
        let result = second.await.unwrap();
        assert!(result.is_err() || result.unwrap() == "new");
        let json = super::super::config::read_object(&path).unwrap();
        assert_eq!(json["kimi-coding"]["key"], "user-key");
        assert_eq!(json["other"]["key"], "keep");
    }
    #[tokio::test]
    async fn refresh_persists_rotation_before_minimum_error_and_survives_cancellation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        fixture(&path, now() + 60_000);
        let (service, started, reply, server) = refresh_server(60).await;
        let task = tokio::spawn(access_at(
            path.clone(),
            service,
            Some(Duration::from_secs(3600)),
            false,
        ));
        started.await.unwrap();
        reply.send(()).unwrap();
        assert!(task.await.unwrap().is_err());
        server.await.unwrap();
        assert_eq!(load(&path).unwrap().unwrap().refresh, "rotated");
        fixture(&path, now() + 60_000);
        let (service, started, reply, server) = refresh_server(60).await;
        let normal = tokio::spawn(access_at(path.clone(), service, None, false));
        started.await.unwrap();
        reply.send(()).unwrap();
        assert_eq!(normal.await.unwrap().unwrap(), "new");
        server.await.unwrap();
        fixture(&path, now() + 60_000);
        let (service, started, reply, server) = refresh_server(3600).await;
        let task = tokio::spawn(access_at(path.clone(), service, None, false));
        started.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        reply.send(()).unwrap();
        server.await.unwrap();
        // The background exchange holds the credential lock through persistence.
        let guard = super::super::auth_lock::acquire_async(&path).await.unwrap();
        let persisted = super::super::config::read_auth_object_locked(&guard).unwrap();
        assert_eq!(
            parse_credential(&persisted).unwrap().unwrap().refresh,
            "rotated"
        );
    }
    #[tokio::test]
    async fn noncooperating_api_key_change_is_not_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        fixture(&path, now());
        let (service, started, reply, server) = refresh_server(3600).await;
        let task = tokio::spawn(access_at(path.clone(), service, None, false));
        started.await.unwrap();
        std::fs::write(
            &path,
            r#"{"kimi-coding":{"type":"api_key","key":"new-key"}}"#,
        )
        .unwrap();
        reply.send(()).unwrap();
        assert!(task.await.unwrap().is_err());
        server.await.unwrap();
        assert_eq!(
            super::super::config::read_object(&path).unwrap()["kimi-coding"]["key"],
            "new-key"
        );
    }
    #[test]
    fn runtime_shutdown_waits_for_rotated_token_persistence() {
        use std::io::{Read, Write};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        fixture(&path, now());
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let host = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut bytes = [0; 4096];
            assert!(stream.read(&mut bytes).unwrap() > 0);
            started_tx.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(250));
            let body = r#"{"access_token":"new","refresh_token":"rotated","expires_in":3600}"#;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let service = Service {
            host,
            client: Client::builder().no_proxy().build().unwrap(),
        };
        runtime.block_on(async {
            let request = tokio::spawn(access_at(path.clone(), service, None, false));
            started_rx.await.unwrap();
            request.abort();
        });
        let start = std::time::Instant::now();
        drop(runtime);
        assert!(start.elapsed() >= Duration::from_millis(100));
        assert_eq!(load(&path).unwrap().unwrap().refresh, "rotated");
        server.join().unwrap();
    }
    #[test]
    fn readers_wait_for_pi_in_place_auth_write() {
        use std::sync::mpsc;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        fixture(&path, now());
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let writer_path = path.clone();
        let writer = std::thread::spawn(move || {
            let guard = super::super::auth_lock::acquire(&writer_path).unwrap();
            std::fs::write(&writer_path, b"{\"kimi-coding\":").unwrap();
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            fixture(&writer_path, now() + 3_600_000);
            drop(guard);
        });
        started_rx.recv().unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let keys_path = path.clone();
        let keys_done = done_tx.clone();
        let keys = std::thread::spawn(move || {
            let keys = super::super::model_auth::Keys::load_path(&keys_path).unwrap();
            let provider = super::super::Provider::named("kimi-coding").unwrap();
            assert!(keys.has(&provider));
            keys_done.send(()).unwrap();
        });
        let access_path = path.clone();
        let access = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let service = Service {
                host: Url::parse("http://127.0.0.1:1/").unwrap(),
                client: Client::builder().no_proxy().build().unwrap(),
            };
            assert_eq!(
                runtime
                    .block_on(access_at(access_path, service, None, false))
                    .unwrap(),
                "old"
            );
            done_tx.send(()).unwrap();
        });
        assert!(done_rx.recv_timeout(Duration::from_millis(150)).is_err());
        release_tx.send(()).unwrap();
        done_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        done_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        writer.join().unwrap();
        keys.join().unwrap();
        access.join().unwrap();
    }
}
