//! Headers between cluster routers and chunks, and the labels routers put on agents.

/// The shared secret that makes a chunk trust the other headers.
pub const SECRET: &str = "x-basera-cluster-secret";
pub const TENANT: &str = "x-basera-tenant";
pub const NAME: &str = "x-basera-principal";
pub const ADMIN: &str = "x-basera-admin";
/// The pool a chunk speaks for when it calls a router (with its pool secret in `SECRET`).
pub const POOL: &str = "x-basera-pool";
/// A grant to upload a snapshot in parts, sent beside a presigned URL. A header, so a chunk that
/// predates it ignores it.
pub const UPLOAD_GRANT: &str = "x-basera-upload-grant";
/// The cluster uid and placement epoch of the agent a router means: a chunk holding another copy
/// under that name (moved since, or recreated) answers 421.
pub const AGENT_UID: &str = "x-basera-agent-uid";
pub const AGENT_EPOCH: &str = "x-basera-agent-epoch";
/// On a chunk's 503: it refused before any handler ran (its lease isn't renewed yet), so the
/// request can be sent again. Never passed on from an agent's own server.
pub const FENCED: &str = "x-basera-fenced";
/// On a chunk's refusal of an agent call: nothing of it ran, so a router may look the agent up
/// again and send it where the agent is.
pub const NOT_RUN: &str = "x-basera-not-run";
/// The agent's placement epoch: snapshots are fenced on it.
pub const EPOCH_LABEL: &str = "basera.dev/epoch";
/// The agent's cluster uid: a recreated agent of the same name never takes an old snapshot.
pub const UID_LABEL: &str = "basera.dev/uid";

/// What an edge following the route feed presents to a pool's chunks: derived from the pool's
/// secret, accepted by its chunks for forwarded calls, but never by a router as the chunk's own
/// credential, and the pool's secret can't be recovered from it.
pub fn edge_secret(pool_secret: &str) -> String {
    use hmac::{Hmac, KeyInit, Mac};
    let Ok(mut m) = <Hmac<sha2::Sha256> as KeyInit>::new_from_slice(pool_secret.as_bytes()) else {
        return String::new();
    };
    m.update(b"basera edge v1");
    m.finalize()
        .into_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
