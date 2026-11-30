//! Headers between cluster routers and chunks, and the labels routers put on agents.

/// The shared secret that makes a chunk trust the other headers.
pub const SECRET: &str = "x-basera-cluster-secret";
pub const TENANT: &str = "x-basera-tenant";
pub const NAME: &str = "x-basera-principal";
pub const ADMIN: &str = "x-basera-admin";
/// The pool a chunk speaks for when it calls a router (with its pool secret in `SECRET`).
pub const POOL: &str = "x-basera-pool";
/// The agent's placement epoch: snapshots are fenced on it.
pub const EPOCH_LABEL: &str = "basera.dev/epoch";
/// The agent's cluster uid: a recreated agent of the same name never takes an old snapshot.
pub const UID_LABEL: &str = "basera.dev/uid";
