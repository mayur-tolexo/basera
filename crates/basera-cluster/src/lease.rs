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

    /// How long after its last renewal a chunk's agents may be woken elsewhere, as the cluster
    /// last said; `None` if it never did.
    fn give_up_after(&self) -> Option<Duration> {
        None
    }

    /// This chunk's warm slots per class from the last renewal; `None` keeps whole pools.
    fn warm_shares(&self) -> Option<serde_json::Value> {
        None
    }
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

/// Told after every renewal what `Renew::warm_shares` says.
pub type OnWarmShares = Arc<dyn Fn(Option<serde_json::Value>) + Send + Sync>;

/// Reads this chunk's disk before every renewal; `None` when it can't be read.
pub type DiskCounts = Arc<dyn Fn() -> Option<crate::ChunkDisk> + Send + Sync>;

/// Called once when this chunk has been unable to renew for longer than the cluster waits
/// before waking its agents elsewhere.
pub type OnCutOff = Arc<dyn Fn() + Send + Sync>;

/// Time kept back for a chunk's agents to checkpoint before the cluster could wake them
/// elsewhere.
const SUSPEND_BUDGET: Duration = Duration::from_secs(30);

/// Tells the lease its chunk is stopping, and wakes it for an early renewal.
#[derive(Debug, Default)]
pub struct StopSignal {
    stopping: AtomicBool,
    renew: tokio::sync::Notify,
}

impl StopSignal {
    /// Every renewal from now on says the chunk is stopping; the next one starts at once.
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        self.renew.notify_one();
    }

    pub fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }
}

/// What a lease tells its chunk about, beyond the fence.
#[derive(Default, Clone)]
pub struct LeaseHooks {
    pub on_assigned: Option<OnAssigned>,
    pub warm: Option<WarmCounts>,
    /// Reads when this chunk last saw each class's slots wanted, before every renewal.
    pub warm_wanted: Option<WarmCounts>,
    pub on_warm_shares: Option<OnWarmShares>,
    pub disk: Option<DiskCounts>,
    pub on_cut_off: Option<OnCutOff>,
    /// Called with the assignments of the first renewal after `on_cut_off`.
    pub on_back: Option<OnAssigned>,
    pub stop: Option<Arc<StopSignal>>,
}

impl std::fmt::Debug for LeaseHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseHooks").finish_non_exhaustive()
    }
}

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
        reg: ChunkRegistration,
        every: Duration,
        ttl: Duration,
        fenced: Arc<AtomicBool>,
        on_assigned: Option<OnAssigned>,
        warm: Option<WarmCounts>,
    ) -> Self {
        let hooks = LeaseHooks {
            on_assigned,
            warm,
            ..Default::default()
        };
        Self::start_hooked(store, reg, every, ttl, fenced, hooks)
    }

    /// As `start_reporting`, also calling `hooks.on_cut_off` once the chunk has been cut off
    /// past the cluster's patience.
    pub fn start_hooked(
        store: Arc<dyn Renew>,
        mut reg: ChunkRegistration,
        every: Duration,
        ttl: Duration,
        fenced: Arc<AtomicBool>,
        hooks: LeaseHooks,
    ) -> Self {
        let LeaseHooks {
            on_assigned,
            warm,
            warm_wanted,
            on_warm_shares,
            disk,
            on_cut_off,
            on_back,
            stop,
        } = hooks;
        let f = fenced.clone();
        // Fence two renewals early: one because the store's clock started the lease before we
        // saw the answer, one because a failing renewal takes up to `every` to time out.
        let margin = ttl.saturating_sub(every * 2);
        tokio::spawn(async move {
            let mut last_ok = Instant::now();
            let mut cut_off = false;
            let mut tick = tokio::time::interval(every);
            loop {
                match &stop {
                    Some(s) => tokio::select! {
                        _ = tick.tick() => {}
                        _ = s.renew.notified() => {}
                    },
                    None => {
                        tick.tick().await;
                    }
                }
                if let Some(s) = &stop {
                    reg.stopping = s.is_stopping();
                }
                if let Some(w) = &warm {
                    reg.warm = w();
                }
                if let Some(w) = &warm_wanted {
                    reg.warm_wanted = w();
                }
                if let Some(d) = &disk {
                    reg.capacity.disk = d();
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
                        if std::mem::take(&mut cut_off)
                            && let Some(on) = &on_back
                        {
                            on(assigned.clone());
                        }
                        if let Some(on) = &on_assigned {
                            on(assigned);
                        }
                        if let Some(on) = &on_warm_shares {
                            on(store.warm_shares());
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
                        // Early enough that checkpoints finish before the first possible move.
                        let early = |after: Duration| (every * 2 + SUSPEND_BUDGET).min(after / 2);
                        if let (Some(on), Some(after)) = (&on_cut_off, store.give_up_after())
                            && !cut_off
                            && last_ok.elapsed() >= after - early(after)
                        {
                            cut_off = true;
                            tracing::error!(chunk = %reg.id, "cut off long enough for the cluster to wake this chunk's agents elsewhere: suspending them");
                            on();
                        }
                    }
                }
            }
        });
        Self { fenced }
    }
}
