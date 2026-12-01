//! Secrets kept in a snapshot's record, sealed with AES-256-GCM under the daemon's
//! `[snapshots] secret_key_file`, so the store never holds them in the clear.

use base64::Engine;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use std::sync::Arc;

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

/// The key that seals secrets in snapshot records.
#[derive(Clone)]
pub struct SnapshotSecret(Arc<LessSafeKey>);

impl std::fmt::Debug for SnapshotSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SnapshotSecret(..)")
    }
}

impl SnapshotSecret {
    /// A key file's contents: 32 raw bytes, or their base64 (surrounding whitespace allowed).
    pub fn from_file_contents(raw: &[u8]) -> Result<Self, String> {
        let bytes = if raw.len() == 32 {
            raw.to_vec()
        } else {
            B64.decode(raw.trim_ascii()).map_err(|_| {
                format!(
                    "a key is 32 bytes, raw or in base64 (`openssl rand -base64 32`); this one is \
                     {} bytes and not base64",
                    raw.len()
                )
            })?
        };
        if bytes.len() != 32 {
            return Err(format!("a key is 32 bytes; this one is {}", bytes.len()));
        }
        let key = UnboundKey::new(&AES_256_GCM, &bytes).map_err(|_| "not an AES-256 key")?;
        Ok(Self(Arc::new(LessSafeKey::new(key))))
    }

    /// `plain` sealed as base64 of nonce then ciphertext; `bound_to` must match on open, so a
    /// sealed value can't be moved to another agent's record.
    pub fn seal(&self, plain: &[u8], bound_to: &str) -> Result<String, String> {
        let mut nonce = [0u8; NONCE_LEN];
        getrandom::fill(&mut nonce).map_err(|e| e.to_string())?;
        let mut buf = plain.to_vec();
        self.0
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(bound_to.as_bytes()),
                &mut buf,
            )
            .map_err(|_| "could not seal")?;
        let mut out = nonce.to_vec();
        out.extend_from_slice(&buf);
        Ok(B64.encode(out))
    }

    /// The plaintext of `sealed`; fails on another key, another `bound_to`, or any tampering.
    pub fn open(&self, sealed: &str, bound_to: &str) -> Result<Vec<u8>, String> {
        let raw = B64.decode(sealed).map_err(|_| "not base64")?;
        if raw.len() < NONCE_LEN {
            return Err("too short".into());
        }
        let (nonce, body) = raw.split_at(NONCE_LEN);
        let nonce = Nonce::try_assume_unique_for_key(nonce).map_err(|_| "bad nonce")?;
        let mut buf = body.to_vec();
        let plain = self
            .0
            .open_in_place(nonce, Aad::from(bound_to.as_bytes()), &mut buf)
            .map_err(|_| "not sealed with this key")?;
        Ok(plain.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(byte: u8) -> SnapshotSecret {
        SnapshotSecret::from_file_contents(&[byte; 32]).unwrap()
    }

    #[test]
    fn sealed_values_open_only_with_the_same_key_and_binding() {
        let k = key(7);
        let s = k.seal(b"s3cret", "me/uid-1").unwrap();
        assert!(!s.contains("s3cret"));
        assert_eq!(k.open(&s, "me/uid-1").unwrap(), b"s3cret");
        assert!(k.open(&s, "me/uid-2").is_err(), "bound to its agent");
        assert!(key(8).open(&s, "me/uid-1").is_err(), "another key");
        let mut raw = B64.decode(&s).unwrap();
        *raw.last_mut().unwrap() ^= 1;
        assert!(k.open(&B64.encode(raw), "me/uid-1").is_err(), "tampered");
        assert_ne!(
            k.seal(b"s3cret", "me/uid-1").unwrap(),
            s,
            "a fresh nonce each time"
        );
    }

    #[test]
    fn keys_are_32_bytes_raw_or_base64() {
        let b64 = format!("{}\n", B64.encode([1u8; 32]));
        let a = SnapshotSecret::from_file_contents(b64.as_bytes()).unwrap();
        let b = SnapshotSecret::from_file_contents(&[1u8; 32]).unwrap();
        assert_eq!(b.open(&a.seal(b"x", "t").unwrap(), "t").unwrap(), b"x");
        assert!(SnapshotSecret::from_file_contents(&[1u8; 16]).is_err());
        assert!(SnapshotSecret::from_file_contents(B64.encode([1u8; 16]).as_bytes()).is_err());
    }
}
