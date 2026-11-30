//! The cluster store: which chunks exist and what they hold, where each agent lives, shared
//! kinds and tokens. Written on lifecycle changes only; tool calls never touch it.

mod lease;
mod pg;
mod schema;
mod types;

pub use lease::ChunkLease;
pub use pg::PgStore;
pub use types::*;

use std::time::Duration;

#[async_trait::async_trait]
pub trait ClusterStore: Send + Sync + std::fmt::Debug {
    async fn migrate(&self) -> Result<(), StoreError>;
    /// Registers or renews a chunk, and recomputes what its agents hold.
    async fn renew_chunk(&self, c: &ChunkRegistration, ttl: Duration) -> Result<(), StoreError>;
    async fn chunks(&self) -> Result<Vec<ChunkRow>, StoreError>;
    async fn agent(&self, tenant: &str, name: &str) -> Result<Option<AgentRow>, StoreError>;
    async fn agents(&self, tenant: &str) -> Result<Vec<AgentRow>, StoreError>;
    /// Creates the agent on `chunk_id` and reserves its room there, in one transaction.
    async fn place(&self, a: &NewAgent, chunk_id: &str) -> Result<Placed, StoreError>;
    /// Moves the agent from one of `from` to `to`; `release` gives its room back.
    async fn set_phase(
        &self,
        tenant: &str,
        name: &str,
        from: &[Phase],
        to: Phase,
        release: bool,
    ) -> Result<Option<AgentRow>, StoreError>;
    /// Reserves a suspended agent's room on its chunk again; false when it no longer fits.
    async fn reserve_again(&self, tenant: &str, name: &str) -> Result<bool, StoreError>;
    async fn update_spec(
        &self,
        tenant: &str,
        name: &str,
        spec: &serde_json::Value,
        need: Need,
    ) -> Result<(), StoreError>;
    async fn delete_agent(&self, tenant: &str, name: &str) -> Result<bool, StoreError>;
    async fn put_shared(&self, o: &SharedObject) -> Result<(), StoreError>;
    async fn delete_shared(&self, kind: &str, tenant: &str, name: &str)
    -> Result<bool, StoreError>;
    async fn shared(&self) -> Result<Vec<SharedObject>, StoreError>;
    /// Shared objects deleted in the last day, so chunks that missed the delete still get it.
    async fn shared_tombstones(&self) -> Result<Vec<SharedObject>, StoreError> {
        Ok(Vec::new())
    }
    async fn token(&self, id: &str) -> Result<Option<TokenRow>, StoreError>;
    async fn put_token(&self, t: &TokenRow) -> Result<(), StoreError>;
    async fn tokens(&self) -> Result<Vec<TokenRow>, StoreError>;
    async fn revoke_token(&self, id: &str) -> Result<bool, StoreError>;
    /// Streams "tenant/name" for every agent row change.
    async fn listen_agents(&self) -> Result<tokio::sync::mpsc::Receiver<String>, StoreError>;
}
