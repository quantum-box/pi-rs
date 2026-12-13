use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};

use p256::ecdsa::{VerifyingKey, signature::Verifier};
use serde_json::Value;

use super::*;

const CLIENT_ID: &str = "123-test.apps.googleusercontent.com";
const CLIENT_SECRET: &str = "mock-desktop-secret";
const CODE: &str = "loopback-authorization-code";
const REFRESH: &str = "mock-bound-refresh-token";
const CALLBACK: &str = "http://127.0.0.1:43129/oauth2callback";

fn mock_client(listener: &TcpListener) -> GoogleAiUltraClient {
    let mut client = GoogleAiUltraClient::new(CLIENT_ID, CLIENT_SECRET).unwrap();
    client.test_token_url =
        Some(Url::parse(&format!("http://{}/token", listener.local_addr().unwrap())).unwrap());
    client.http = token_client(false).unwrap();
    client
}

fn redirect(state: &str) -> Url {
    let mut redirect = Url::parse(CALLBACK).unwrap();
    redirect
        .query_pairs_mut()
        .extend_pairs([("state", state), ("code", CODE)]);
    redirect
}

fn id_token(claims: Value) -> String {
    format!(
        "fixture.{}.signature",
        URL_SAFE_NO_PAD.encode(claims.to_string())
    )
}

struct MockRequest {
    connection: TcpStream,
    form: BTreeMap<String, String>,
    jwt_header: Value,
    jwt_claims: Value,
}

impl MockRequest {
    fn receive(listener: &TcpListener) -> Self {
        let (mut connection, _) = listener.accept().unwrap();
        connection
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut reader = BufReader::new(&mut connection);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert_eq!(line, "POST /token HTTP/1.1\r\n");
        let mut headers = BTreeMap::new();
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        }
        assert_eq!(headers["content-type"], "application/x-www-form-urlencoded");
        let mut body = vec![0u8; headers["content-length"].parse().unwrap()];
        reader.read_exact(&mut body).unwrap();
        let url = Url::parse(&format!(
            "http://unused/?{}",
            String::from_utf8(body).unwrap()
        ))
        .unwrap();
        let form = url.query_pairs().into_owned().collect::<BTreeMap<_, _>>();
        assert_eq!(form["client_id"], CLIENT_ID);
        assert_eq!(form["client_secret"], CLIENT_SECRET);

        let (signed, signature) = headers["dpop"].rsplit_once('.').unwrap();
        let (header, claims) = signed.split_once('.').unwrap();
        let jwt_header: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(header).unwrap()).unwrap();
        let jwt_claims: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(claims).unwrap()).unwrap();
        assert_eq!(jwt_header["typ"], "dpop+jwt");
        assert_eq!(jwt_header["alg"], "ES256");
        let jwk = &jwt_header["jwk"];
        assert_eq!(jwk.as_object().unwrap().len(), 4);
        assert_eq!(jwk["kty"], "EC");
        assert_eq!(jwk["crv"], "P-256");
        let mut point = vec![4u8];
        point.extend(URL_SAFE_NO_PAD.decode(jwk["x"].as_str().unwrap()).unwrap());
        point.extend(URL_SAFE_NO_PAD.decode(jwk["y"].as_str().unwrap()).unwrap());
        let verifying_key = VerifyingKey::from_sec1_bytes(&point).unwrap();
        let signature = URL_SAFE_NO_PAD.decode(signature).unwrap();
        assert_eq!(signature.len(), 64);
        verifying_key
            .verify(
                signed.as_bytes(),
                &Signature::from_slice(&signature).unwrap(),
            )
            .unwrap();
        assert_eq!(jwt_claims["htu"], TOKEN_URL);
        assert_eq!(jwt_claims["htm"], "POST");
        assert!(jwt_claims["iat"].as_u64().unwrap() > 0);
        Self {
            connection,
            form,
            jwt_header,
            jwt_claims,
        }
    }

    fn respond(mut self, status: &str, headers: &str, body: Value) {
        let body = body.to_string();
        write!(self.connection,
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nContent-Type: application/json\r\n{headers}Connection: close\r\n\r\n{body}",
            body.len()).unwrap();
    }
}

#[tokio::test]
async fn google_ai_ultra_pkce_exchange_and_bound_refresh_survive_storage_reload() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = mock_client(&listener);
    let login = client.start_login(&Url::parse(CALLBACK).unwrap()).unwrap();
    let authorization = login.authorization_url();
    assert_eq!(authorization.host_str(), Some("accounts.google.com"));
    assert_eq!(authorization.path(), "/o/oauth2/v2/auth");
    assert!(!authorization.as_str().contains(CLIENT_SECRET));
    let auth = authorization
        .query_pairs()
        .into_owned()
        .collect::<BTreeMap<_, _>>();
    assert_eq!(auth["redirect_uri"], CALLBACK);
    assert_eq!(auth["client_id"], CLIENT_ID);
    assert_eq!(auth["response_type"], "code");
    assert_eq!(auth["code_challenge_method"], "S256");
    assert_eq!(auth["scope"], format!("openid email profile {QUOTA_SCOPE}"));
    assert_ne!(auth["state"], auth["nonce"]);
    assert_eq!(auth["state"], login.state());
    let callback = redirect(login.state());
    let server_date = "Thu, 01 Jan 2026 00:00:00 GMT";
    let server_iat = httpdate::parse_http_date(server_date)
        .unwrap()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();

    let server = std::thread::spawn(move || {
        let exchange = MockRequest::receive(&listener);
        assert_eq!(exchange.form["grant_type"], "authorization_code");
        assert_eq!(exchange.form["redirect_uri"], CALLBACK);
        assert_eq!(exchange.form["code"], CODE);
        assert_eq!(exchange.form["code_verifier"].len(), 43);
        assert_eq!(
            URL_SAFE_NO_PAD.encode(Sha256::digest(exchange.form["code_verifier"].as_bytes())),
            auth["code_challenge"]
        );
        assert_eq!(
            exchange.jwt_claims["jti"],
            URL_SAFE_NO_PAD.encode(Sha256::digest(CODE))
        );
        assert!(exchange.jwt_claims.get("nonce").is_none());
        let original_jwk = exchange.jwt_header["jwk"].clone();

        let identity = id_token(json!({
            "iss": "https://accounts.google.com",
            "aud": CLIENT_ID,
            "exp": unix_millis() / 1000 + 3600,
            "nonce": auth["nonce"],
        }));
        exchange.respond(
            "200 OK",
            "DPoP-Nonce: exchange-only\r\n",
            json!({
                "access_token": "first-access", "refresh_token": REFRESH, "expires_in": 299,
                "refresh_token_expires_in": 7200, "token_type": "Bearer", "scope": QUOTA_SCOPE,
                "id_token": identity,
            }),
        );

        let mut proof_ids = std::collections::HashSet::new();
        for attempt in 0..6 {
            let refresh = MockRequest::receive(&listener);
            assert_eq!(refresh.form["grant_type"], "refresh_token");
            let expected_refresh = if attempt >= 3 {
                "rotated-refresh"
            } else {
                REFRESH
            };
            assert_eq!(refresh.form["refresh_token"], expected_refresh);
            assert!(!refresh.form.contains_key("code_verifier"));
            assert_eq!(refresh.jwt_header["jwk"], original_jwk);
            assert!(proof_ids.insert(refresh.jwt_claims["jti"].as_str().unwrap().to_owned()));
            let claims = &refresh.jwt_claims;
            match attempt {
                0 => {
                    assert!(claims.get("nonce").is_none());
                    refresh.respond(
                        "400 Bad Request",
                        "DPoP-Nonce: first-refresh\r\n",
                        json!({"error": "use_dpop_nonce"}),
                    );
                }
                1 => {
                    assert_eq!(claims["nonce"], "first-refresh");
                    refresh.respond(
                        "400 Bad Request",
                        &format!("Date: {server_date}\r\n"),
                        json!({"error": "invalid_dpop_proof"}),
                    );
                }
                2 => {
                    assert_eq!(claims["nonce"], "first-refresh");
                    assert_eq!(claims["iat"], server_iat);
                    refresh.respond(
                        "200 OK",
                        "DPoP-Nonce: next-refresh\r\n",
                        json!({
                            "access_token": "updated-access", "expires_in": 3599,
                            "refresh_token": "rotated-refresh",
                        }),
                    );
                }
                3 => {
                    assert_eq!(claims["nonce"], "next-refresh");
                    refresh.respond(
                        "400 Bad Request",
                        &format!("Date: {server_date}\r\n"),
                        json!({"error": "invalid_dpop_proof"}),
                    );
                }
                4 => {
                    assert_eq!(claims["nonce"], "next-refresh");
                    assert_eq!(claims["iat"], server_iat);
                    refresh.respond(
                        "400 Bad Request",
                        "DPoP-Nonce: latest-refresh\r\n",
                        json!({"error": "use_dpop_nonce"}),
                    );
                }
                _ => {
                    assert_eq!(claims["nonce"], "latest-refresh");
                    assert_eq!(claims["iat"], server_iat);
                    refresh.respond("200 OK", "", json!({"access_token": "final-access"}));
                }
            }
        }
    });

    let original = login.finish(&callback).await.unwrap();
    assert!(original.needs_refresh());
    assert!(original.expires_at() > unix_millis());
    assert_eq!(original.access(), "first-access");
    let stored = serde_json::to_value(original).unwrap();
    assert_eq!(stored["clientId"], CLIENT_ID);
    assert_eq!(stored["dpopKey"]["d"].as_str().unwrap().len(), 43);
    assert!(!stored.to_string().contains(CLIENT_SECRET));
    let reloaded: GoogleAiUltraCredential = serde_json::from_value(stored.clone()).unwrap();
    assert!(client.matches_credential(&reloaded));
    assert!(!format!("{reloaded:?}").contains("first-access"));
    assert!(!format!("{reloaded:?}").contains(REFRESH));
    assert!(!format!("{reloaded:?}").contains(stored["dpopKey"]["d"].as_str().unwrap()));
    let mut other_client = client.clone();
    other_client.client_id = "other-client".into();
    assert!(!other_client.matches_credential(&reloaded));
    assert!(other_client.refresh(&reloaded).await.is_err());
    let mut mismatched_key = stored;
    mismatched_key["dpopKey"]["x"] = json!("edited");
    let wrong_key = serde_json::from_value(mismatched_key).unwrap();
    assert!(!client.matches_credential(&wrong_key));
    assert!(client.refresh(&wrong_key).await.is_err());
    let mut expired_grant = reloaded.clone();
    expired_grant.refresh_expires = Some(unix_millis());
    assert!(
        client
            .refresh(&expired_grant)
            .await
            .unwrap_err()
            .to_string()
            .contains("Sign in again")
    );
    let updated = client.refresh(&reloaded).await.unwrap();
    assert_eq!(updated.access(), "updated-access");
    assert!(!updated.needs_refresh());
    assert_eq!(updated.refresh_expires, reloaded.refresh_expires);
    assert_eq!(
        client.refresh(&updated).await.unwrap().access(),
        "final-access"
    );
    server.join().unwrap();
}

#[tokio::test]
async fn google_ai_ultra_rejects_invalid_or_expired_callbacks_before_exchange() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = mock_client(&listener);
    for wrong in [
        "https://127.0.0.1:43129/oauth2callback",
        "http://localhost:43129/oauth2callback",
        "http://127.0.0.1/oauth2callback",
        "http://127.0.0.1:0/oauth2callback",
        "http://127.0.0.1:43129/path",
        "http://127.0.0.1:43129/oauth2callback?code=irrelevant",
    ] {
        assert!(client.start_login(&Url::parse(wrong).unwrap()).is_err());
    }
    for wrong in [
        "http://127.0.0.1:43129/oauth2callback?state=attacker&code=fixture-secret",
        "http://127.0.0.1:43128/oauth2callback?state={state}&code=fixture-secret",
        "http://127.0.0.1:43129/wrong?state={state}&code=fixture-secret",
        "http://127.0.0.1:43129/oauth2callback?state={state}&state={state}&code=fixture-secret",
        "http://127.0.0.1:43129/oauth2callback?state={state}&code=fixture-secret&code=duplicate",
        "http://127.0.0.1:43129/oauth2callback?state={state}&code=fixture-secret&error=access_denied",
        "http://127.0.0.1:43129/oauth2callback?state={state}&code=fixture-secret#fragment",
    ] {
        let login = client.start_login(&Url::parse(CALLBACK).unwrap()).unwrap();
        let wrong = Url::parse(&wrong.replace("{state}", login.state())).unwrap();
        let error = login.finish(&wrong).await.unwrap_err().to_string();
        assert!(error.contains("Invalid Google AI Ultra OAuth callback"));
        assert!(!error.contains("fixture-secret"));
    }
    let mut login = client.start_login(&Url::parse(CALLBACK).unwrap()).unwrap();
    login.deadline = Instant::now();
    let callback = redirect(login.state());
    assert!(
        login
            .finish(&callback)
            .await
            .unwrap_err()
            .to_string()
            .contains("timed out")
    );
}

#[test]
fn google_ai_ultra_requires_issuer_audience_expiry_and_nonce() {
    let now = 1_000_000;
    let claims =
        json!({"iss": "accounts.google.com", "aud": CLIENT_ID, "exp": 1060, "nonce": "nonce"});
    check_id_token(Some(&id_token(claims.clone())), "nonce", CLIENT_ID, now).unwrap();
    for (field, wrong) in [
        ("iss", json!("https://unrelated.example")),
        ("aud", json!("different-client")),
        ("exp", json!(939)),
        ("exp", json!(u64::MAX)),
        ("nonce", json!("wrong-nonce")),
    ] {
        let mut claims = claims.clone();
        claims[field] = wrong;
        assert!(check_id_token(Some(&id_token(claims)), "nonce", CLIENT_ID, now).is_err());
    }
    assert!(check_id_token(None, "nonce", CLIENT_ID, now).is_err());
}

#[tokio::test]
async fn google_ai_ultra_redacts_token_response_errors_and_does_not_follow_redirects() {
    for (status, headers, body, diagnostic) in [
        (
            "400 Bad Request",
            String::new(),
            json!({"error":"mock-desktop-secret", "error_description": CODE}),
            "(HTTP 400)",
        ),
        (
            "307 Temporary Redirect",
            "Location: http://127.0.0.1:1/should-not-be-contacted\r\n".into(),
            json!({}),
            "returned a redirect",
        ),
        (
            "200 OK",
            String::new(),
            json!({"access_token": "access", "refresh_token": REFRESH, "scope": "openid"}),
            "did not grant access",
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = mock_client(&listener);
        let login = client.start_login(&Url::parse(CALLBACK).unwrap()).unwrap();
        let callback = redirect(login.state());
        let server = std::thread::spawn(move || {
            MockRequest::receive(&listener).respond(status, &headers, body);
        });
        let error = login.finish(&callback).await.unwrap_err().to_string();
        assert!(error.contains(diagnostic));
        assert!(!error.contains(CLIENT_SECRET));
        assert!(!error.contains(CODE));
        server.join().unwrap();
    }
}
