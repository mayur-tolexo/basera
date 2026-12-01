//! Signing outgoing webhooks the Standard Webhooks way (<https://www.standardwebhooks.com>):
//! `webhook-id`, `webhook-timestamp` and `webhook-signature: v1,<base64 HMAC-SHA256 of
//! "id.timestamp.body">`. A secret written `whsec_<base64>` is decoded as the spec says; any
//! other secret is used as its raw bytes, the way Basera's secret files hold it.

use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

pub const ID: &str = "webhook-id";
pub const TIMESTAMP: &str = "webhook-timestamp";
pub const SIGNATURE: &str = "webhook-signature";

fn key(secret: &str) -> Vec<u8> {
    secret
        .strip_prefix("whsec_")
        .and_then(|k| base64::engine::general_purpose::STANDARD.decode(k).ok())
        .unwrap_or_else(|| secret.as_bytes().to_vec())
}

/// The `webhook-signature` value for `body` sent as message `id` at Unix second `timestamp`.
pub fn sign(secret: &str, id: &str, timestamp: i64, body: &[u8]) -> String {
    let Ok(mut m) = <Hmac<Sha256> as KeyInit>::new_from_slice(&key(secret)) else {
        return String::new();
    };
    m.update(format!("{id}.{timestamp}.").as_bytes());
    m.update(body);
    let mac = m.finalize().into_bytes();
    format!(
        "v1,{}",
        base64::engine::general_purpose::STANDARD.encode(mac)
    )
}

/// The three headers for `body`. `id` names the message, so a retry sends the same one and a
/// receiver can drop the duplicate; without a secret only the id and timestamp go.
pub fn headers(
    secret: Option<&str>,
    id: &str,
    timestamp: i64,
    body: &[u8],
) -> Vec<(&'static str, String)> {
    let mut h = vec![(ID, id.to_owned()), (TIMESTAMP, timestamp.to_string())];
    if let Some(s) = secret {
        h.push((SIGNATURE, sign(s, id, timestamp, body)));
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_spec_vector() {
        // From the Standard Webhooks specification's test suite.
        assert_eq!(
            sign(
                "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
                "msg_p5jXN8AQM9LWM0D4loKWxJek",
                1614265330,
                br#"{"test": 2432232314}"#
            ),
            "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="
        );
    }

    #[test]
    fn a_plain_secret_is_its_raw_bytes() {
        let raw = sign("hook-secret", "m1", 10, b"{}");
        let encoded = format!(
            "whsec_{}",
            base64::engine::general_purpose::STANDARD.encode("hook-secret")
        );
        assert_eq!(raw, sign(&encoded, "m1", 10, b"{}"));
        assert_ne!(raw, sign("other", "m1", 10, b"{}"));
        let h = headers(Some("hook-secret"), "m1", 10, b"{}");
        assert_eq!(
            h,
            [
                (ID, "m1".to_owned()),
                (TIMESTAMP, "10".to_owned()),
                (SIGNATURE, raw)
            ]
        );
        assert_eq!(headers(None, "m1", 10, b"{}").len(), 2);
    }
}
