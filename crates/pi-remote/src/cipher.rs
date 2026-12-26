//! End-to-end encryption between this Mac and one phone. See
//! `PROTOCOL.md`.
use pi_rs_core::{Error, Result};

const PROLOGUE: &[u8] = b"pi-remote-v1";
const PAIRING: &str = "Noise_XXpsk3_25519_ChaChaPoly_SHA256";
const PAIRED: &str = "Noise_KK_25519_ChaChaPoly_SHA256";
const FRAME_LIMIT: usize = 65_535;
const CHUNK: usize = 65_000;
const MESSAGE_LIMIT: usize = 8 * 1024 * 1024;

fn failed(_: snow::Error) -> Error {
    // The reason would only help someone who probes the handshake.
    Error::Config("the encrypted connection failed".into())
}

pub(crate) struct Keypair {
    pub private: Vec<u8>,
    pub public: Vec<u8>,
}

pub(crate) fn generate() -> Result<Keypair> {
    let pair = snow::Builder::new(PAIRED.parse().map_err(failed)?)
        .generate_keypair()
        .map_err(failed)?;
    Ok(Keypair {
        private: pair.private,
        public: pair.public,
    })
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Exactly 64 lowercase hexadecimal digits.
pub(crate) fn parse_key(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 || !text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    let mut key = [0; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(key)
}

/// The Mac's side of a handshake. The phone always speaks first.
pub(crate) struct Handshake(Box<snow::HandshakeState>);

/// One step of the handshake: what to send back, and what the phone said.
pub(crate) struct Step {
    pub reply: Option<Vec<u8>>,
    pub payload: Vec<u8>,
}

impl Handshake {
    pub fn pairing(private: &[u8], secret: &[u8; 32]) -> Result<Self> {
        snow::Builder::new(PAIRING.parse().map_err(failed)?)
            .prologue(PROLOGUE)
            .and_then(|builder| builder.local_private_key(private))
            .and_then(|builder| builder.psk(3, secret))
            .and_then(snow::Builder::build_responder)
            .map(|state| Self(Box::new(state)))
            .map_err(failed)
    }

    pub fn paired(private: &[u8], phone: &[u8; 32]) -> Result<Self> {
        snow::Builder::new(PAIRED.parse().map_err(failed)?)
            .prologue(PROLOGUE)
            .and_then(|builder| builder.local_private_key(private))
            .and_then(|builder| builder.remote_public_key(phone))
            .and_then(snow::Builder::build_responder)
            .map(|state| Self(Box::new(state)))
            .map_err(failed)
    }

    pub fn receive(&mut self, frame: &[u8]) -> Result<Step> {
        if frame.len() > FRAME_LIMIT {
            return Err(Error::Config("oversized handshake".into()));
        }
        let mut buffer = vec![0; FRAME_LIMIT];
        let length = self.0.read_message(frame, &mut buffer).map_err(failed)?;
        let payload = buffer[..length].to_vec();
        let reply = if self.0.is_handshake_finished() {
            None
        } else {
            let length = self.0.write_message(&[], &mut buffer).map_err(failed)?;
            Some(buffer[..length].to_vec())
        };
        Ok(Step { reply, payload })
    }

    pub fn finished(&self) -> bool {
        self.0.is_handshake_finished()
    }

    /// Six digits that differ if someone stands between the two devices.
    pub fn code(&self) -> String {
        let hash = self.0.get_handshake_hash();
        let number = u32::from_be_bytes([hash[0], hash[1], hash[2], hash[3]]);
        format!("{:06}", number % 1_000_000)
    }

    pub fn phone_key(&self) -> Option<String> {
        self.0.get_remote_static().map(hex)
    }

    pub fn into_channel(self) -> Result<Channel> {
        Ok(Channel {
            state: Box::new(self.0.into_transport_mode().map_err(failed)?),
            partial: Vec::new(),
        })
    }
}

pub(crate) struct Channel {
    state: Box<snow::TransportState>,
    partial: Vec<u8>,
}

impl Channel {
    pub fn seal(&mut self, message: &[u8]) -> Result<Vec<Vec<u8>>> {
        if message.len() > MESSAGE_LIMIT {
            return Err(Error::Config("message is too large for the phone".into()));
        }
        let count = message.len().div_ceil(CHUNK).max(1);
        let mut frames = Vec::with_capacity(count);
        for index in 0..count {
            let start = index * CHUNK;
            let chunk = &message[start..message.len().min(start + CHUNK)];
            let mut plain = Vec::with_capacity(chunk.len() + 1);
            plain.push(u8::from(index + 1 < count));
            plain.extend_from_slice(chunk);
            let mut frame = vec![0; plain.len() + 16];
            let length = self
                .state
                .write_message(&plain, &mut frame)
                .map_err(failed)?;
            frame.truncate(length);
            frames.push(frame);
        }
        Ok(frames)
    }

    /// A whole message once its last chunk arrives. Any error ends the
    /// connection.
    pub fn open(&mut self, frame: &[u8]) -> Result<Option<Vec<u8>>> {
        if frame.len() > FRAME_LIMIT {
            return Err(Error::Config("oversized frame".into()));
        }
        let mut plain = vec![0; FRAME_LIMIT];
        let length = self.state.read_message(frame, &mut plain).map_err(failed)?;
        let (flag, chunk) = plain[..length]
            .split_first()
            .ok_or_else(|| Error::Config("empty frame".into()))?;
        if self.partial.len() + chunk.len() > MESSAGE_LIMIT {
            return Err(Error::Config("message is too large".into()));
        }
        self.partial.extend_from_slice(chunk);
        match flag {
            0 => Ok(Some(std::mem::take(&mut self.partial))),
            1 => Ok(None),
            _ => Err(Error::Config("unknown frame".into())),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The phone's side, which ships in the Tachyon AI app.
    pub fn phone(
        private: &[u8],
        mac: Option<&[u8; 32]>,
        secret: Option<&[u8; 32]>,
    ) -> snow::HandshakeState {
        let name = if secret.is_some() { PAIRING } else { PAIRED };
        let mut builder = snow::Builder::new(name.parse().unwrap())
            .prologue(PROLOGUE)
            .unwrap()
            .local_private_key(private)
            .unwrap();
        if let Some(mac) = mac {
            builder = builder.remote_public_key(mac).unwrap();
        }
        if let Some(secret) = secret {
            builder = builder.psk(3, secret).unwrap();
        }
        builder.build_initiator().unwrap()
    }

    fn write(state: &mut snow::HandshakeState, payload: &[u8]) -> Vec<u8> {
        let mut buffer = vec![0; FRAME_LIMIT];
        let length = state.write_message(payload, &mut buffer).unwrap();
        buffer[..length].to_vec()
    }

    fn read(state: &mut snow::HandshakeState, frame: &[u8]) {
        state
            .read_message(frame, &mut vec![0; FRAME_LIMIT])
            .unwrap();
    }

    fn connected() -> (Channel, Channel) {
        let (mac, phone_keys) = (generate().unwrap(), generate().unwrap());
        let mut host =
            Handshake::paired(&mac.private, &phone_keys.public.clone().try_into().unwrap())
                .unwrap();
        let mut client = phone(
            &phone_keys.private,
            Some(&mac.public.try_into().unwrap()),
            None,
        );
        let step = host.receive(&write(&mut client, &[])).unwrap();
        read(&mut client, &step.reply.unwrap());
        assert!(host.finished());
        (
            host.into_channel().unwrap(),
            Channel {
                state: Box::new(client.into_transport_mode().unwrap()),
                partial: Vec::new(),
            },
        )
    }

    #[test]
    fn pairing_agrees_on_the_code_and_the_keys() {
        let (mac, phone_keys) = (generate().unwrap(), generate().unwrap());
        let secret = [7; 32];
        let mut host = Handshake::pairing(&mac.private, &secret).unwrap();
        let mut client = phone(&phone_keys.private, None, Some(&secret));
        let step = host.receive(&write(&mut client, &[])).unwrap();
        read(&mut client, &step.reply.unwrap());
        let step = host
            .receive(&write(&mut client, br#"{"label":"iPhone"}"#))
            .unwrap();
        assert!(step.reply.is_none());
        assert_eq!(step.payload, br#"{"label":"iPhone"}"#);
        assert_eq!(host.phone_key(), Some(hex(&phone_keys.public)));
        assert_eq!(client.get_remote_static().unwrap(), mac.public);
        assert_eq!(host.code().len(), 6);
        let hash = client.get_handshake_hash();
        let number = u32::from_be_bytes(hash[..4].try_into().unwrap()) % 1_000_000;
        assert_eq!(host.code(), format!("{number:06}"));
    }

    #[test]
    fn pairing_without_the_secret_from_the_code_fails() {
        let (mac, phone_keys) = (generate().unwrap(), generate().unwrap());
        let mut host = Handshake::pairing(&mac.private, &[7; 32]).unwrap();
        let mut client = phone(&phone_keys.private, None, Some(&[8; 32]));
        let step = host.receive(&write(&mut client, &[])).unwrap();
        read(&mut client, &step.reply.unwrap());
        assert!(host.receive(&write(&mut client, &[])).is_err());
    }

    #[test]
    fn a_phone_with_another_key_cannot_connect() {
        let (mac, registered, other) = (
            generate().unwrap(),
            generate().unwrap(),
            generate().unwrap(),
        );
        let mut host =
            Handshake::paired(&mac.private, &registered.public.try_into().unwrap()).unwrap();
        let mut client = phone(&other.private, Some(&mac.public.try_into().unwrap()), None);
        assert!(host.receive(&write(&mut client, &[])).is_err());
    }

    #[test]
    fn messages_survive_chunking_and_reject_replay_reordering_and_changes() {
        let (mut host, mut client) = connected();
        for size in [0, 1, CHUNK, CHUNK + 1, 3 * CHUNK] {
            let message = vec![b'x'; size];
            let frames = client.seal(&message).unwrap();
            assert!(frames.iter().all(|frame| frame.len() <= FRAME_LIMIT));
            let mut received = None;
            for frame in &frames {
                received = host.open(frame).unwrap();
            }
            assert_eq!(received, Some(message));
        }
        let first = client.seal(b"one").unwrap().remove(0);
        assert!(host.open(&first).unwrap().is_some());
        assert!(host.open(&first).is_err(), "replay");
        let (mut host, mut client) = connected();
        let _skipped = client.seal(b"one").unwrap();
        assert!(
            host.open(&client.seal(b"two").unwrap()[0]).is_err(),
            "reordering"
        );
        let (mut host, mut client) = connected();
        let mut frame = client.seal(b"one").unwrap().remove(0);
        frame[0] ^= 1;
        assert!(host.open(&frame).is_err(), "change");
    }

    #[test]
    fn a_message_cannot_grow_past_its_limit() {
        let (mut host, mut client) = connected();
        assert!(client.seal(&vec![0; MESSAGE_LIMIT + 1]).is_err());
        let mut plain = vec![1; CHUNK + 1];
        plain[0] = 1;
        let mut failed = false;
        for _ in 0..=MESSAGE_LIMIT / CHUNK + 1 {
            let mut frame = vec![0; plain.len() + 16];
            let length = client.state.write_message(&plain, &mut frame).unwrap();
            if host.open(&frame[..length]).is_err() {
                failed = true;
                break;
            }
        }
        assert!(failed);
    }

    #[test]
    fn keys_are_strict_hexadecimal() {
        assert!(parse_key(&"a".repeat(64)).is_some());
        for bad in ["", "a", &"A".repeat(64), &"g".repeat(64), &"é".repeat(32)] {
            assert!(parse_key(bad).is_none());
        }
    }
}
