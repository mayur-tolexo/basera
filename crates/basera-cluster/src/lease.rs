use crate::{Assignment, ChunkRegistration, ClusterStore, StoreError};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Renews a chunk's lease: through a router, or (before routers served leases) the store.
#[async_trait::async_trait]
pub trait Renew: Send + Sync + std::fmt::Debug {
    /// The agents the cluster assigns to this chunk.
    async fn renew(
        &self,
        reg: &ChunkRegistration,
        ttl: Duration,
    ) -> Result<Vec<Assignment>, StoreError>;
}

/// Renews straight against the cluster store.
#[derive(Debug, Clone)]
pub struct StoreRenew(pub Arc<dyn ClusterStore>);

#[async_trait::async_trait]
impl Renew for StoreRenew {
    async fn renew(
        &self,
        reg: &ChunkRegistration,
        ttl: Duration,
    ) -> Result<Vec<Assignment>, StoreError> {
        self.0.renew_chunk(reg, ttl).await
    }
}

/// Called with the agents the cluster assigns to this chunk after every renewal.
pub type OnAssigned = Arc<dyn Fn(Vec<Assignment>) + Send + Sync>;

/// Reads this chunk's free warm slots before every renewal.
pub type WarmCounts = Arc<dyn Fn() -> serde_json::Value + Send + Sync>;

/// Keeps this chunk registered. Fences it (refuses routed calls) once its lease could have
/// lapsed, so a partitioned chunk never serves an agent the cluster has moved.
#[derive(Debug, Clone)]
pub struct ChunkLease {
    pub fenced: Arc<AtomicBool>,
}

impl ChunkLease {
    pub fn start(
        store: Arc<dyn Renew>,
        reg: ChunkRegistration,
        every: Duration,
        ttl: Duration,
    ) -> Self {
        Self::start_fenced(store, reg, every, ttl, Arc::new(AtomicBool::new(false)))
    }

    /// As `start`, sharing a fence flag the caller already handed out.
    pub fn start_fenced(
        store: Arc<dyn Renew>,
        reg: ChunkRegistration,
        every: Duration,
        ttl: Duration,
        fenced: Arc<AtomicBool>,
    ) -> Self {
        Self::start_with(store, reg, every, ttl, fenced, None)
    }

    /// As `start_fenced`, telling `on_assigned` what the cluster says this chunk holds.
    pub fn start_with(
        store: Arc<dyn Renew>,
        reg: ChunkRegistration,
        every: Duration,
        ttl: Duration,
        fenced: Arc<AtomicBool>,
        on_assigned: Option<OnAssigned>,
    ) -> Self {
        Self::start_reporting(store, reg, every, ttl, fenced, on_assigned, None)
    }

    /// As `start_with`, sending `warm`'s free slots with every renewal.
    pub fn start_reporting(
        store: Arc<dyn Renew>,
        mut reg: ChunkRegistration,
        every: Duration,
        ttl: Duration,
        fenced: Arc<AtomicBool>,
        on_assigned: Option<OnAssigned>,
        warm: Option<WarmCounts>,
    ) -> Self {
        let f = fenced.clone();
        // Fence two renewals early: one because the store's clock started the lease before we
        // saw the answer, one because a failing renewal takes up to `every` to time out.
        let margin = ttl.saturating_sub(every * 2);
        tokio::spawn(async move {
            let mut last_ok = Instant::now();
            let mut tick = tokio::time::interval(every);
            loop {
                tick.tick().await;
                if let Some(w) = &warm {
                    reg.warm = w();
                }
                let started = Instant::now();
                // A black-holed store must not stall the loop past its fence check.
                let result = match tokio::time::timeout(every, store.renew(&reg, ttl)).await {
                    Ok(r) => r,
                    Err(_) => Err(crate::StoreError::Unavailable(
                        "lease renewal timed out".into(),
                    )),
                };
                match result {
                    Ok(assigned) => {
                        last_ok = started;
                        if let Some(on) = &on_assigned {
                            on(assigned);
                        }
                        if f.swap(false, Ordering::SeqCst) {
                            tracing::info!(chunk = %reg.id, "lease renewed, serving again");
                        }
                    }
                    Err(e) => {
                        tracing::warn!(chunk = %reg.id, error = %e, "lease renewal failed");
                        if last_ok.elapsed() >= margin && !f.swap(true, Ordering::SeqCst) {
                            tracing::error!(chunk = %reg.id, "lease lapsing, refusing routed calls");
                        }
                    }
                }
            }
        });
        Self { fenced }
    }
}
