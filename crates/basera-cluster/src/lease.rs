use crate::{ChunkRegistration, ClusterStore};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Keeps this chunk registered. Fences it (refuses routed calls) once its lease could have
/// lapsed, so a partitioned chunk never serves an agent the cluster has moved.
#[derive(Debug, Clone)]
pub struct ChunkLease {
    pub fenced: Arc<AtomicBool>,
}

impl ChunkLease {
    pub fn start(
        store: Arc<dyn ClusterStore>,
        reg: ChunkRegistration,
        every: Duration,
        ttl: Duration,
    ) -> Self {
        Self::start_fenced(store, reg, every, ttl, Arc::new(AtomicBool::new(false)))
    }

    /// As `start`, sharing a fence flag the caller already handed out.
    pub fn start_fenced(
        store: Arc<dyn ClusterStore>,
        reg: ChunkRegistration,
        every: Duration,
        ttl: Duration,
        fenced: Arc<AtomicBool>,
    ) -> Self {
        let f = fenced.clone();
        // Fence one renewal early: the store's clock started the lease before we saw the answer.
        let margin = ttl.saturating_sub(every);
        tokio::spawn(async move {
            let mut last_ok = Instant::now();
            let mut tick = tokio::time::interval(every);
            loop {
                tick.tick().await;
                let started = Instant::now();
                // A black-holed store must not stall the loop past its fence check.
                let result = match tokio::time::timeout(every, store.renew_chunk(&reg, ttl)).await {
                    Ok(r) => r,
                    Err(_) => Err(crate::StoreError::Unavailable(
                        "lease renewal timed out".into(),
                    )),
                };
                match result {
                    Ok(()) => {
                        last_ok = started;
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
