//! Google AI Ultra sign-in for a Google-approved Desktop app OAuth client.

use std::fmt;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use p256::ecdsa::{Signature, SigningKey, signature::Signer};
use pi_rs_core::{Error, Result};
use reqwest::{Client, StatusCode, Url, header::HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

const AUTHORIZE_URL: &str = "https://accounts.google.com/o/oauth2/v2/auth";
const TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const QUOTA_SCOPE: &str = "https://www.googleapis.com/auth/generative-language.peruserquota";
const SIGN_IN_AGAIN: &str = "Your Google AI Ultra plan sign-in is no longer valid. Sign in again.";
const REFRESH_MARGIN_MS: u64 = 5 * 60 * 1000;
const MAX_TOKEN_RESPONSE_BYTES: usize = 128 * 1024;
pub const CALLBACK_PATH: &str = "/oauth2callback";
pub const LOGIN_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// The host supplies its own Google-approved Desktop app client. Clones share
/// the HTTP client. OAuth credentials are sent only to Google's token endpoint.
#[derive(Clone)]
pub struct GoogleAiUltraClient {
    client_id: String,
    client_secret: Zeroizing<String>,
    http: Client,
    #[cfg(test)]
    test_token_url: Option<Url>,
}

impl GoogleAiUltraClient {
    pub fn new(client_id: impl Into<String>, client_secret: impl Into<String>) -> Result<Self> {
        let client_id = client_id.into();
        let client_secret = Zeroizing::new(client_secret.into());
        if !valid_secret(&client_id) || !valid_secret(&client_secret) {
            return Err(Error::Config(
                "Google AI Ultra requires the app's own approved Google Desktop OAuth client ID and secret"
                    .into(),
            ));
        }
        Ok(Self {
            client_id,
            client_secret,
            http: token_client(true)?,
            #[cfg(test)]
            test_token_url: None,
        })
    }

    /// Begin sign-in using a callback the host already bound on 127.0.0.1.
    pub fn start_login(&self, redirect_uri: &Url) -> Result<GoogleAiUltraLogin> {
        if redirect_uri.scheme() != "http"
            || redirect_uri.host_str() != Some("127.0.0.1")
            || redirect_uri.port().is_none_or(|port| port == 0)
            || redirect_uri.path() != CALLBACK_PATH
            || !redirect_uri.username().is_empty()
            || redirect_uri.password().is_some()
            || redirect_uri.query().is_some()
            || redirect_uri.fragment().is_some()
        {
            return Err(Error::Config(
                "Invalid Google AI Ultra loopback callback URL".into(),
            ));
        }

        let verifier = Zeroizing::new(random_token::<32>()?);
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        let state = random_token::<32>()?;
        let nonce = random_token::<32>()?;
        let key = create_signing_key()?;
        let scope = format!("openid email profile {QUOTA_SCOPE}");
        let mut authorization_url = Url::parse(AUTHORIZE_URL).expect("valid Google OAuth URL");
        authorization_url.query_pairs_mut().extend_pairs([
            ("client_id", self.client_id.as_str()),
            ("redirect_uri", redirect_uri.as_str()),
            ("response_type", "code"),
            ("scope", &scope),
            ("code_challenge", &challenge),
            ("code_challenge_method", "S256"),
            ("state", &state),
            ("nonce", &nonce),
        ]);
        Ok(GoogleAiUltraLogin {
            client: self.clone(),
            authorization_url,
            redirect_uri: redirect_uri.clone(),
            verifier,
            state,
            nonce,
            key,
            deadline: Instant::now() + LOGIN_TIMEOUT,
        })
    }

    /// Check the client binding before using a stored credential's access token.
    pub fn matches_credential(&self, credential: &GoogleAiUltraCredential) -> bool {
        self.client_id == credential.client_id
            && valid_secret(credential.access())
            && valid_secret(&credential.refresh)
            && credential.dpop_key.signing_key().is_ok()
    }

    /// Refresh with the original DPoP private key. Hosts sharing a credential
    /// must serialize refreshes, reload after locking, and persist atomically.
    pub async fn refresh(
        &self,
        credential: &GoogleAiUltraCredential,
    ) -> Result<GoogleAiUltraCredential> {
        if self.client_id != credential.client_id
            || !valid_secret(&credential.refresh)
            || credential
                .refresh_expires
                .is_some_and(|expires| expires <= unix_millis())
        {
            return Err(Error::Config(SIGN_IN_AGAIN.into()));
        }
        let key = credential.dpop_key.signing_key()?;
        let input = [
            ("grant_type", "refresh_token"),
            ("refresh_token", credential.refresh.as_str()),
        ];
        let mut nonce = credential
            .dpop_nonce
            .clone()
            .filter(|value| valid_nonce(value));
        let mut use_server_time = None;
        let mut nonce_retried = false;
        let mut result = self
            .post_refresh(&input, &key, nonce.as_deref(), use_server_time)
            .await?;
        // Google may ask for a fresh nonce or a proof issued at its clock time.
        // Retry each challenge at most once and use a fresh proof ID every time.
        for _ in 0..2 {
            match (result.status, result.body.error.as_deref()) {
                (StatusCode::BAD_REQUEST, Some("use_dpop_nonce"))
                    if !nonce_retried && result.nonce.is_some() && result.nonce != nonce =>
                {
                    nonce = result.nonce.take();
                    nonce_retried = true;
                }
                (StatusCode::BAD_REQUEST, Some("invalid_dpop_proof"))
                    if use_server_time.is_none() && result.server_time.is_some() =>
                {
                    use_server_time = result.server_time;
                }
                _ => break,
            }
            result = self
                .post_refresh(&input, &key, nonce.as_deref(), use_server_time)
                .await?;
        }
        if result.status != StatusCode::OK || result.body.error.is_some() {
            return Err(token_error("Google AI Ultra token refresh failed", &result));
        }

        let access = result.body.take_access_token()?;
        if result
            .body
            .scope
            .as_deref()
            .is_some_and(|scope| !has_quota_scope(scope))
        {
            return Err(quota_scope_error());
        }
        let now = unix_millis();
        let expires = expiry(now, result.body.expires_in.unwrap_or(3599))?;
        let refresh_expires = result
            .body
            .refresh_token_expires_in
            .map(|seconds| expiry(now, seconds))
            .transpose()?
            .or(credential.refresh_expires);
        let refresh = match result.body.refresh_token {
            Some(token) if valid_secret(&token) => token,
            Some(_) => return Err(invalid_token_response()),
            None => credential.refresh.clone(),
        };
        Ok(GoogleAiUltraCredential {
            access,
            refresh,
            expires,
            refresh_expires,
            client_id: self.client_id.clone(),
            dpop_key: credential.dpop_key.clone(),
            dpop_nonce: result.nonce.or(nonce),
        })
    }

    async fn post_refresh(
        &self,
        input: &[(&str, &str)],
        key: &SigningKey,
        nonce: Option<&str>,
        iat: Option<u64>,
    ) -> Result<TokenReply> {
        let jti = random_token::<24>()?;
        self.post_token(input, dpop_proof(key, &jti, nonce, iat)?)
            .await
    }

    async fn post_token(&self, params: &[(&str, &str)], proof: HeaderValue) -> Result<TokenReply> {
        let mut form = params.to_vec();
        form.extend([
            ("client_id", self.client_id.as_str()),
            ("client_secret", self.client_secret.as_str()),
        ]);
        #[cfg(not(test))]
        let endpoint = TOKEN_URL;
        #[cfg(test)]
        let endpoint = self.test_token_url.as_ref().map_or(TOKEN_URL, Url::as_str);

        let mut response = self
            .http
            .post(endpoint)
            .header(reqwest::header::ACCEPT, "application/json")
            .header("DPoP", proof)
            .form(&form)
            .send()
            .await
            .map_err(|_| token_transport_error())?;
        let status = response.status();
        if status.is_redirection() {
            return Err(Error::Config(
                "Google AI Ultra token endpoint returned a redirect".into(),
            ));
        }
        let nonce = response
            .headers()
            .get("DPoP-Nonce")
            .and_then(|value| value.to_str().ok())
            .filter(|value| valid_nonce(value))
            .map(str::to_owned);
        let server_time = response
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| httpdate::parse_http_date(value).ok())
            .and_then(|value| value.duration_since(UNIX_EPOCH).ok())
            .map(|duration| duration.as_secs());
        let mut data = Zeroizing::new(Vec::new());
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| token_transport_error())?
        {
            if data.len() + chunk.len() > MAX_TOKEN_RESPONSE_BYTES {
                return Err(invalid_token_response());
            }
            data.extend_from_slice(&chunk);
        }
        let body = match serde_json::from_slice(&data) {
            Ok(body) => body,
            Err(_) if status != StatusCode::OK => TokenResponse::default(),
            Err(_) => return Err(invalid_token_response()),
        };
        Ok(TokenReply {
            status,
            body,
            nonce,
            server_time,
        })
    }
}

fn token_client(https_only: bool) -> Result<Client> {
    Client::builder()
        .https_only(https_only)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|_| Error::Config("Could not build Google AI Ultra OAuth HTTP client".into()))
}

/// A single-use PKCE and OpenID Connect login attempt.
pub struct GoogleAiUltraLogin {
    client: GoogleAiUltraClient,
    authorization_url: Url,
    redirect_uri: Url,
    verifier: Zeroizing<String>,
    state: String,
    nonce: String,
    key: SigningKey,
    deadline: Instant,
}

impl GoogleAiUltraLogin {
    pub fn authorization_url(&self) -> &Url {
        &self.authorization_url
    }

    pub fn state(&self) -> &str {
        &self.state
    }

    /// Validate the browser's full callback URL before exchanging its code.
    pub async fn finish(self, redirect: &Url) -> Result<GoogleAiUltraCredential> {
        if Instant::now() >= self.deadline {
            return Err(Error::Config("Google AI Ultra sign-in timed out".into()));
        }
        let code = self.callback_code(redirect)?;
        // Google's authorization-code proof uses the code's hash as jti.
        let jti = URL_SAFE_NO_PAD.encode(Sha256::digest(code.as_bytes()));
        let proof = dpop_proof(&self.key, &jti, None, None)?;
        let mut result = self
            .client
            .post_token(
                &[
                    ("grant_type", "authorization_code"),
                    ("code", &code),
                    ("code_verifier", self.verifier.as_str()),
                    ("redirect_uri", self.redirect_uri.as_str()),
                ],
                proof,
            )
            .await?;
        if result.status != StatusCode::OK || result.body.error.is_some() {
            return Err(token_error("Google AI Ultra sign-in failed", &result));
        }
        let access = result.body.take_access_token()?;
        let body = result.body;
        let refresh = body
            .refresh_token
            .filter(|token| valid_secret(token))
            .ok_or_else(invalid_token_response)?;
        if !body.scope.as_deref().is_some_and(has_quota_scope) {
            return Err(quota_scope_error());
        }
        let now = unix_millis();
        check_id_token(
            body.id_token.as_ref().map(|token| token.as_str()),
            &self.nonce,
            &self.client.client_id,
            now,
        )?;
        Ok(GoogleAiUltraCredential {
            access,
            refresh,
            expires: expiry(now, body.expires_in.unwrap_or(3599))?,
            refresh_expires: body
                .refresh_token_expires_in
                .map(|seconds| expiry(now, seconds))
                .transpose()?,
            client_id: self.client.client_id,
            dpop_key: PrivateJwk::from_signing_key(&self.key),
            // The AI Ultra refresh exchange starts with a separate nonce.
            dpop_nonce: None,
        })
    }

    fn callback_code(&self, redirect: &Url) -> Result<Zeroizing<String>> {
        let invalid = || Error::Config("Invalid Google AI Ultra OAuth callback".into());
        if redirect.as_str().len() > 8192
            || redirect.origin() != self.redirect_uri.origin()
            || redirect.path() != self.redirect_uri.path()
            || !redirect.username().is_empty()
            || redirect.password().is_some()
            || redirect.fragment().is_some()
        {
            return Err(invalid());
        }
        let mut state = None;
        let mut result = None;
        for (name, value) in redirect.query_pairs() {
            match name.as_ref() {
                "state" if state.is_none() => state = Some(value == self.state),
                "code" if result.is_none() && valid_secret(&value) => {
                    result = Some(Ok(Zeroizing::new(value.into_owned())));
                }
                "error" if result.is_none() => {
                    let message = if value == "access_denied" {
                        "Google AI Ultra sign-in was canceled"
                    } else {
                        "Google AI Ultra authorization failed"
                    };
                    result = Some(Err(Error::Config(message.into())));
                }
                "state" | "code" | "error" => return Err(invalid()),
                _ => (),
            }
        }
        if state != Some(true) {
            return Err(invalid());
        }
        result.ok_or_else(invalid)?
    }
}

/// A credential and its bound DPoP key. Serialize only into protected auth
/// storage. Use the access token only with Google's AI Ultra model endpoint.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GoogleAiUltraCredential {
    access: Zeroizing<String>,
    refresh: Zeroizing<String>,
    expires: u64,
    client_id: String,
    dpop_key: PrivateJwk,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dpop_nonce: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refresh_expires: Option<u64>,
}

impl GoogleAiUltraCredential {
    pub fn access(&self) -> &str {
        &self.access
    }

    /// Unix time in milliseconds when the access token expires.
    pub fn expires_at(&self) -> u64 {
        self.expires
    }

    pub fn needs_refresh(&self) -> bool {
        self.expires <= unix_millis().saturating_add(REFRESH_MARGIN_MS)
    }
}

impl fmt::Debug for GoogleAiUltraCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GoogleAiUltraCredential")
            .field("expires", &self.expires)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct PrivateJwk {
    kty: String,
    crv: String,
    x: String,
    y: String,
    d: Zeroizing<String>,
}

impl PrivateJwk {
    fn from_signing_key(key: &SigningKey) -> Self {
        let (x, y) = public_coordinates(key);
        let private = Zeroizing::new(<[u8; 32]>::from(key.to_bytes()));
        Self {
            kty: "EC".into(),
            crv: "P-256".into(),
            x,
            y,
            d: Zeroizing::new(URL_SAFE_NO_PAD.encode(private.as_ref())),
        }
    }

    fn signing_key(&self) -> Result<SigningKey> {
        let invalid = || Error::Config(SIGN_IN_AGAIN.into());
        let mut key_bytes = Zeroizing::new([0u8; 33]);
        if self.kty != "EC"
            || self.crv != "P-256"
            || self.d.len() != 43
            || URL_SAFE_NO_PAD
                .decode_slice(self.d.as_str(), key_bytes.as_mut())
                .ok()
                != Some(32)
        {
            return Err(invalid());
        }
        let key = SigningKey::from_slice(&key_bytes[..32]).map_err(|_| invalid())?;
        let (x, y) = public_coordinates(&key);
        if self.x != x || self.y != y {
            return Err(invalid());
        }
        Ok(key)
    }
}

fn create_signing_key() -> Result<SigningKey> {
    let mut candidate = Zeroizing::new([0u8; 32]);
    loop {
        fill_random(candidate.as_mut())?;
        if let Ok(key) = SigningKey::from_slice(candidate.as_ref()) {
            return Ok(key);
        }
    }
}

fn fill_random(buffer: &mut [u8]) -> Result<()> {
    getrandom::fill(buffer).map_err(|_| Error::Config("Could not generate OAuth randomness".into()))
}

fn random_token<const N: usize>() -> Result<String> {
    let mut buffer = Zeroizing::new([0u8; N]);
    fill_random(buffer.as_mut())?;
    Ok(URL_SAFE_NO_PAD.encode(buffer.as_ref()))
}

fn public_coordinates(key: &SigningKey) -> (String, String) {
    let point = key.verifying_key().to_encoded_point(false);
    let point = point.as_bytes();
    (
        URL_SAFE_NO_PAD.encode(&point[1..33]),
        URL_SAFE_NO_PAD.encode(&point[33..65]),
    )
}

fn dpop_proof(
    key: &SigningKey,
    jti: &str,
    nonce: Option<&str>,
    iat: Option<u64>,
) -> Result<HeaderValue> {
    let (x, y) = public_coordinates(key);
    let header = json!({
        "typ": "dpop+jwt", "alg": "ES256",
        "jwk": {"kty": "EC", "crv": "P-256", "x": x, "y": y},
    });
    let mut claims = json!({
        "htm": "POST", "htu": TOKEN_URL, "jti": jti,
        "iat": iat.unwrap_or_else(|| unix_millis() / 1000),
    });
    if let Some(nonce) = nonce {
        claims["nonce"] = json!(nonce);
    }
    let input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let signature: Signature = key.sign(input.as_bytes());
    let jwt = format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()));
    let mut value = HeaderValue::from_str(&jwt)
        .map_err(|_| Error::Config("Could not encode Google AI Ultra DPoP proof".into()))?;
    value.set_sensitive(true);
    Ok(value)
}

#[derive(Default, Deserialize)]
struct TokenResponse {
    access_token: Option<Zeroizing<String>>,
    refresh_token: Option<Zeroizing<String>>,
    expires_in: Option<u64>,
    refresh_token_expires_in: Option<u64>,
    scope: Option<String>,
    id_token: Option<Zeroizing<String>>,
    token_type: Option<String>,
    error: Option<String>,
}

impl TokenResponse {
    fn take_access_token(&mut self) -> Result<Zeroizing<String>> {
        if self
            .token_type
            .as_deref()
            .is_some_and(|kind| !kind.eq_ignore_ascii_case("Bearer"))
        {
            return Err(invalid_token_response());
        }
        self.access_token
            .take()
            .filter(|token| valid_secret(token))
            .ok_or_else(invalid_token_response)
    }
}

struct TokenReply {
    status: StatusCode,
    body: TokenResponse,
    nonce: Option<String>,
    server_time: Option<u64>,
}

fn valid_secret(value: &str) -> bool {
    !value.is_empty() && value.len() <= 8192 && value.bytes().all(|byte| byte.is_ascii_graphic())
}

fn valid_nonce(value: &str) -> bool {
    value.len() <= 1024 && valid_secret(value)
}

fn has_quota_scope(scope: &str) -> bool {
    scope
        .split_ascii_whitespace()
        .any(|value| value == QUOTA_SCOPE)
}

fn token_error(prefix: &str, result: &TokenReply) -> Error {
    match result.body.error.as_deref() {
        Some("invalid_grant" | "unauthorized_client") => Error::Config(SIGN_IN_AGAIN.into()),
        Some("invalid_client") => {
            Error::Config("Google rejected the configured AI Ultra OAuth client".into())
        }
        Some("access_denied" | "invalid_scope") => quota_scope_error(),
        _ => Error::Config(format!("{prefix} (HTTP {})", result.status.as_u16())),
    }
}

fn token_transport_error() -> Error {
    Error::Config("Could not reach the Google AI Ultra token endpoint".into())
}

fn quota_scope_error() -> Error {
    Error::Config("Google did not grant access to the Google AI Ultra plan. Sign in again.".into())
}

fn invalid_token_response() -> Error {
    Error::Config("Google AI Ultra token endpoint returned an invalid response".into())
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn expiry(now: u64, seconds: u64) -> Result<u64> {
    seconds
        .checked_mul(1000)
        .filter(|duration| *duration != 0)
        .and_then(|duration| now.checked_add(duration))
        .ok_or_else(invalid_token_response)
}

fn check_id_token(token: Option<&str>, nonce: &str, client_id: &str, now: u64) -> Result<()> {
    #[derive(Deserialize)]
    struct Claims {
        iss: String,
        aud: String,
        exp: u64,
        nonce: String,
    }

    // OpenID Connect Core 3.1.3.7 permits using TLS server validation in place
    // of JWT signature verification for the direct code exchange only.
    let claims = token.and_then(|token| {
        let mut jwt = token.split('.');
        let header = jwt.next()?;
        let body = jwt.next()?;
        let signature = jwt.next()?;
        if header.is_empty() || signature.is_empty() || jwt.next().is_some() {
            return None;
        }
        let data = Zeroizing::new(URL_SAFE_NO_PAD.decode(body).ok()?);
        serde_json::from_slice::<Claims>(&data).ok()
    });
    if claims.is_some_and(|claims| {
        matches!(
            claims.iss.as_str(),
            "https://accounts.google.com" | "accounts.google.com"
        ) && claims.aud == client_id
            && claims.nonce == nonce
            && claims
                .exp
                .checked_mul(1000)
                .is_some_and(|expires| expires > now.saturating_sub(60_000))
    }) {
        Ok(())
    } else {
        Err(Error::Config(
            "Google AI Ultra ID token failed validation".into(),
        ))
    }
}

#[cfg(test)]
mod tests;
