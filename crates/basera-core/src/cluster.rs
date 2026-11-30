//! Headers a cluster router uses to name the caller to a chunk.

/// The shared secret that makes a chunk trust the other headers.
pub const SECRET: &str = "x-basera-cluster-secret";
pub const TENANT: &str = "x-basera-tenant";
pub const NAME: &str = "x-basera-principal";
pub const ADMIN: &str = "x-basera-admin";
