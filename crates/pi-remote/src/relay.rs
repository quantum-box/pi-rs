//! The outgoing connection to Tachyon Realtime. It only moves sealed frames.
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use pi_rs_core::{Error, Result};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};

const PING: Duration = Duration::from_secs(25);
const SILENCE: Duration = Duration::from_secs(60);

pub(crate) enum Heard {
    Text(Value),
    Frame { peer: u32, frame: Vec<u8> },
}

pub(crate) enum Said {
    Frame { peer: u32, frame: Vec<u8> },
    Drop { peer: u32 },
}

/// Why a connection ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ended {
    Lost,
    Replaced,
    Renew,
    Revoked,
}

/// Run one connection until it ends.
pub(crate) async fn run(
    relay: &str,
    ticket: &str,
    said: &mut mpsc::UnboundedReceiver<Said>,
    heard: impl Fn(Heard),
) -> Result<Ended> {
    let mut request = format!("{relay}/v1/realtime/channels/connect")
        .into_client_request()
        .map_err(|_| Error::Config("invalid relay address".into()))?;
    let mut value = ticket
        .parse::<tokio_tungstenite::tungstenite::http::HeaderValue>()
        .map_err(|_| Error::Config("invalid ticket".into()))?;
    value.set_sensitive(true);
    request.headers_mut().insert("x-realtime-ticket", value);
    // Both `ring` and `aws-lc-rs` are linked in, so rustls panics on the first
    // TLS connection unless one is chosen. An earlier choice stays.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let (socket, _) = tokio::time::timeout(
        Duration::from_secs(20),
        tokio_tungstenite::connect_async(request),
    )
    .await
    .map_err(|_| Error::Config("the relay did not answer".into()))?
    .map_err(|_| Error::Config("the relay refused the connection".into()))?;
    let (mut sink, mut stream) = socket.split();
    let mut ping = tokio::time::interval(PING);
    let mut last = tokio::time::Instant::now();
    loop {
        tokio::select! {
            message = stream.next() => {
                last = tokio::time::Instant::now();
                match message {
                    Some(Ok(Message::Text(text))) => {
                        if let Ok(value) = serde_json::from_str(text.as_str()) {
                            heard(Heard::Text(value));
                        }
                    }
                    Some(Ok(Message::Binary(bytes))) => {
                        let Some((peer, frame)) = bytes.split_at_checked(4) else { continue };
                        let peer = u32::from_be_bytes([peer[0], peer[1], peer[2], peer[3]]);
                        heard(Heard::Frame { peer, frame: frame.to_vec() });
                    }
                    Some(Ok(Message::Close(frame))) => {
                        return Ok(match frame.map(|frame| u16::from(frame.code)) {
                            Some(4002) => Ended::Replaced,
                            Some(4003) => Ended::Renew,
                            Some(4004) => Ended::Revoked,
                            _ => Ended::Lost,
                        });
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => return Ok(Ended::Lost),
                }
            }
            message = said.recv() => {
                let message = match message {
                    Some(Said::Frame { peer, frame }) => {
                        let mut bytes = peer.to_be_bytes().to_vec();
                        bytes.extend_from_slice(&frame);
                        Message::binary(bytes)
                    }
                    Some(Said::Drop { peer }) => {
                        Message::text(serde_json::json!({"type":"drop","peer":peer}).to_string())
                    }
                    None => {
                        let _ = sink.close().await;
                        return Ok(Ended::Lost);
                    }
                };
                if !matches!(tokio::time::timeout(SILENCE, sink.send(message)).await, Ok(Ok(()))) {
                    return Ok(Ended::Lost);
                }
            }
            _ = ping.tick() => {
                // After sleep, a dead connection can still look open.
                if last.elapsed() > SILENCE {
                    return Ok(Ended::Lost);
                }
                if !matches!(tokio::time::timeout(SILENCE, sink.send(Message::text("ping"))).await, Ok(Ok(()))) {
                    return Ok(Ended::Lost);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A plain `ws` relay never reaches rustls, so only `wss` shows a missing provider.
    #[tokio::test]
    async fn a_tls_relay_that_hangs_up_is_an_error_and_not_a_panic() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay = format!("wss://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { drop(listener.accept().await) });
        let (_said, mut said) = mpsc::unbounded_channel();
        assert!(run(&relay, "ticket", &mut said, |_| {}).await.is_err());
    }
}
