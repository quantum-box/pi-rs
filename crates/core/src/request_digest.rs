//! SHA-256 of an encoded model request, without rehashing what did not change.
//!
//! Each model call hashes the whole conversation, several times, and almost all
//! of it equals the previous call. The hasher state is kept every `CHUNK` bytes
//! with the bytes it covers, and hashing resumes after the leading chunks that
//! are identical. The digest is that of the whole input.

use std::sync::Mutex;

use sha2::{Digest, Sha256};

const CHUNK: usize = 4096;

#[derive(Default)]
struct Previous {
    bytes: Vec<u8>,
    /// `states[i]` has consumed the first `(i + 1) * CHUNK` bytes.
    states: Vec<Sha256>,
}

impl Previous {
    /// Returns the digest and the number of bytes that had to be hashed.
    fn digest(&mut self, bytes: Vec<u8>) -> (String, usize) {
        let same = bytes
            .chunks_exact(CHUNK)
            .zip(self.bytes.chunks_exact(CHUNK))
            .take_while(|(new, old)| new == old)
            .count();
        self.states.truncate(same);
        let mut hasher = self.states.last().cloned().unwrap_or_default();
        let rest = &bytes[same * CHUNK..];
        for chunk in rest.chunks(CHUNK) {
            hasher.update(chunk);
            if chunk.len() == CHUNK {
                self.states.push(hasher.clone());
            }
        }
        let hashed = rest.len();
        self.bytes = bytes;
        (format!("{:x}", hasher.finalize()), hashed)
    }
}

static PREVIOUS: Mutex<Option<Previous>> = Mutex::new(None);

/// Lowercase hexadecimal SHA-256 of `serde_json::to_vec(request)`.
pub(crate) fn request_sha256(request: &crate::ModelRequest) -> serde_json::Result<String> {
    let bytes = serde_json::to_vec(request)?;
    // The lock is only held to move the previous input out and back, so that
    // concurrent sessions never wait for each other's hashing.
    let mut previous = PREVIOUS
        .lock()
        .ok()
        .and_then(|mut slot| slot.take())
        .unwrap_or_default();
    let (digest, _) = previous.digest(bytes);
    if let Ok(mut slot) = PREVIOUS.lock() {
        *slot = Some(previous);
    }
    Ok(digest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_changed_tail_is_hashed_and_the_digest_is_unchanged() {
        let mut previous = Previous::default();
        let mut input = vec![b'a'; 10 * CHUNK + 7];
        let check = |previous: &mut Previous, input: &[u8]| {
            let (digest, hashed) = previous.digest(input.to_vec());
            assert_eq!(digest, format!("{:x}", Sha256::digest(input)));
            hashed
        };
        assert_eq!(check(&mut previous, &input), input.len());
        input.extend(vec![b'b'; CHUNK]);
        assert_eq!(check(&mut previous, &input), CHUNK + 7);
        // A change early in the input is never hidden by later equal bytes.
        input[CHUNK + 1] = b'c';
        assert_eq!(check(&mut previous, &input), input.len() - CHUNK);
        input.truncate(2 * CHUNK);
        assert_eq!(check(&mut previous, &input), 0);
        input.truncate(3);
        assert_eq!(check(&mut previous, &input), 3);
    }
}
