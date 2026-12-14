//! The cluster controller: one router at a time, elected by the store. It declares chunks lost
//! once their lease is overdue, moves agents that waited too long for one to their last backup,
//! settles agents whose start never finished, and deletes snapshots nothing refers to.

use crate::state::Router;
use std::sync::atomic::Ordering;

/// Most snapshots one sweep deletes, so a large backlog drains over several sweeps.
const SWEEP_MAX: usize = 1000;
/// How often long-suspended agents are released, and the most at a time.
const RELEASE_EVERY: std::time::Duration = std::time::Duration::from_secs(60);
const RELEASE_MAX: i64 = 500;

impl Router {
    /// Whether this router is the controller right now.
    pub fn leading(&self) -> bool {
        self.leading_flag().load(Ordering::SeqCst)
    }

    /// Resizes scaled pools, on the controller only.
    pub(crate) fn spawn_scaler(&self) {
        let r = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(r.config().scale_every).await;
                if r.leading()
                    && let Err(e) = r.scale_pools().await
                {
                    tracing::warn!(error = %e, "controller: could not resize pools");
                }
            }
        });
    }

    /// Releases long-suspended agents to the snapshot store, on the controller only.
    pub(crate) fn spawn_releaser(&self) {
        if self.config().release_suspended_after.is_zero() || self.config().snapshots.is_none() {
            return;
        }
        let r = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(RELEASE_EVERY).await;
                if r.leading() {
                    r.release_suspended().await;
                }
            }
        });
    }

    /// Unlinks agents suspended longer than `--release-suspended-after` from their chunks: each
    /// has its latest state in the store, so its chunk drops the copy (the router's verdict is
    /// `drop`) and it wakes from the store on any chunk. Returns how many.
    pub async fn release_suspended(&self) -> u64 {
        let after = self.config().release_suspended_after;
        if after.is_zero() {
            return 0;
        }
        match self.store().release_suspended(after, RELEASE_MAX).await {
            Ok(0) => 0,
            Ok(n) => {
                tracing::info!(
                    agents = n,
                    "released long-suspended agents to the snapshot store"
                );
                n
            }
            Err(e) => {
                tracing::warn!(error = %e, "controller: could not release suspended agents");
                0
            }
        }
    }

    /// Deletes snapshots nothing refers to, on the controller only.
    pub(crate) fn spawn_snapshot_gc(&self) {
        let every = self.config().snapshot_gc_every;
        if every.is_zero() || self.config().snapshots.is_none() {
            return;
        }
        let r = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                if r.leading() {
                    r.sweep_snapshots().await;
                }
            }
        });
    }

    /// Deletes the agent snapshots in the store that no agent or named snapshot refers to and
    /// that are older than the grace: backups whose agent was deleted while they uploaded, or
    /// whose recording never came. Returns how many it deleted.
    pub async fn sweep_snapshots(&self) -> usize {
        let Some(store) = self.config().snapshots.clone() else {
            return 0;
        };
        // Listed before the refs are read, so one recorded in between is kept.
        let listed = match store.list("tenants/").await {
            Ok(Some(l)) => l,
            Ok(None) => return 0,
            Err(e) => {
                tracing::warn!(error = %e, "snapshot sweep: could not list the store");
                return 0;
            }
        };
        let kept = match self.store().snapshot_refs().await {
            Ok(k) => k,
            Err(e) => {
                tracing::warn!(error = %e, "snapshot sweep: could not read the refs to keep");
                return 0;
            }
        };
        let now_ms = chrono::Utc::now().timestamp_millis();
        let grace_ms =
            i64::try_from(self.config().snapshot_gc_grace.as_millis()).unwrap_or(i64::MAX);
        let mut deleted = 0;
        for r in listed {
            if kept.contains(&r.0) {
                continue;
            }
            // `<epoch>-<ms>.tar`: the key says when it was made. Anything else is left alone.
            let Some(made_ms) =
                r.0.rsplit('/')
                    .next()
                    .and_then(|f| f.strip_suffix(".tar"))
                    .and_then(|f| f.rsplit_once('-'))
                    .and_then(|(_, ms)| ms.parse::<i64>().ok())
            else {
                continue;
            };
            if now_ms.saturating_sub(made_ms) < grace_ms {
                continue;
            }
            match store.delete(&r).await {
                Ok(()) => deleted += 1,
                Err(e) => {
                    tracing::warn!(snapshot = %r.0, error = %e, "snapshot sweep: could not delete")
                }
            }
            if deleted >= SWEEP_MAX {
                break;
            }
        }
        if deleted > 0 {
            tracing::info!(
                deleted,
                "snapshot sweep: deleted snapshots nothing refers to"
            );
        }
        deleted
    }

    pub(crate) fn spawn_controller(&self) {
        let r = self.clone();
        tokio::spawn(async move {
            let mut leadership: Option<Box<dyn basera_cluster::Leadership>> = None;
            let mut tick = tokio::time::interval(r.config().controller_every);
            loop {
                tick.tick().await;
                let held = leadership.as_ref().is_some_and(|l| l.held());
                if !held {
                    leadership = match r.store().acquire_leadership().await {
                        Ok(l) => l,
                        Err(e) => {
                            tracing::warn!(error = %e, "controller: store unavailable");
                            None
                        }
                    };
                }
                let leading = leadership.as_ref().is_some_and(|l| l.held());
                if r.leading_flag().swap(leading, Ordering::SeqCst) != leading {
                    tracing::info!(leading, "controller role changed");
                }
                if leading {
                    r.mark_lapsed_chunks().await;
                    r.move_lost_agents().await;
                    r.expire_rescues().await;
                    r.forget_rescues().await;
                    r.forget_lost_chunks().await;
                    r.settle_stale_starts().await;
                }
            }
        });
    }

    /// A start whose router died: running if its chunk runs the agent at this epoch, else
    /// abandoned (Suspended with no chunk when it has a snapshot, else Failed).
    async fn settle_stale_starts(&self) {
        let stale = match self
            .store()
            .stale_starts(self.config().stale_start_after)
            .await
        {
            Ok(s) => s,
            Err(e) => return tracing::warn!(error = %e, "controller: could not read starts"),
        };
        for a in stale {
            let route = a.chunk_id.as_deref().and_then(|c| self.chunk(c));
            let runs = match &route {
                Some(c) => {
                    let p = crate::state::Principal {
                        name: "controller".into(),
                        tenant: a.tenant.clone(),
                        platform_admin: true,
                    };
                    let path = format!("/apis/basera.dev/v1alpha1/agents/{}", a.name);
                    match crate::forward::send(
                        self,
                        c.into(),
                        &p,
                        axum::http::Method::GET,
                        &path,
                        &axum::http::HeaderMap::new(),
                        "",
                    )
                    .await
                    {
                        // Running there at this epoch, or left half-way (created suspended,
                        // not restored): only the first is a start that finished.
                        Ok(resp) if resp.status().is_success() => {
                            let body = axum::body::to_bytes(resp.into_body(), 1 << 20).await;
                            let v: serde_json::Value = body
                                .ok()
                                .and_then(|b| serde_json::from_slice(&b).ok())
                                .unwrap_or_default();
                            let epoch = v["metadata"]["labels"][basera_core::cluster::EPOCH_LABEL]
                                .as_str()
                                .and_then(|e| e.parse::<i64>().ok());
                            Some(epoch == Some(a.epoch) && v["status"]["phase"] == "Running")
                        }
                        Ok(resp) if resp.status().is_client_error() => Some(false),
                        // Can't tell now; ask again next round.
                        _ => None,
                    }
                }
                None => Some(false),
            };
            let settled = match runs {
                Some(true) => self
                    .store()
                    .set_phase(
                        &a.tenant,
                        &a.name,
                        &[basera_cluster::Phase::Starting],
                        basera_cluster::Phase::Running,
                        false,
                    )
                    .await
                    .map(|_| ()),
                Some(false) => self
                    .store()
                    .abandon_start(&a.tenant, &a.name, a.epoch, "start interrupted")
                    .await
                    .map(|_| ()),
                None => Ok(()),
            };
            if let Err(e) = settled {
                tracing::warn!(agent = %a.name, error = %e, "could not settle a stale start");
            }
        }
    }

    async fn forget_lost_chunks(&self) {
        match self
            .store()
            .forget_lost_chunks(self.config().forget_lost_after)
            .await
        {
            Ok(0) => {}
            Ok(n) => tracing::info!(chunks = n, "forgot chunks lost long ago"),
            Err(e) => tracing::warn!(error = %e, "could not forget lost chunks"),
        }
    }

    async fn mark_lapsed_chunks(&self) {
        let lapsed = match self.store().lapsed_chunks(self.config().lost_after).await {
            Ok(l) => l,
            Err(e) => return tracing::warn!(error = %e, "controller: could not read chunks"),
        };
        for chunk in lapsed {
            match self
                .store()
                .mark_chunk_lost(&chunk, self.config().lost_after)
                .await
            {
                Ok(report) => tracing::warn!(
                    chunk = %chunk,
                    suspended = report.suspended,
                    lost = report.lost,
                    "chunk lost: agents with a current snapshot wake elsewhere, the rest wait for it"
                ),
                Err(e) => {
                    tracing::warn!(chunk = %chunk, error = %e, "could not mark the chunk lost")
                }
            }
        }
    }

    async fn move_lost_agents(&self) {
        match self
            .store()
            .move_lost_agents(self.config().move_after)
            .await
        {
            Ok(r) if r.moved + r.failed > 0 => tracing::warn!(
                moved = r.moved,
                failed = r.failed,
                "agents waited too long for their chunk: those with a backup wake from it elsewhere"
            ),
            Ok(_) => {}
            Err(e) => tracing::warn!(error = %e, "could not move agents off lost chunks"),
        }
    }

    async fn forget_rescues(&self) {
        match self
            .store()
            .forget_rescues(self.config().rescue_retention)
            .await
        {
            Ok(0) => {}
            Ok(n) => tracing::info!(
                agents = n,
                "stopped waiting for chunks' copies after the rescue retention"
            ),
            Err(e) => tracing::warn!(error = %e, "could not forget rescues"),
        }
    }

    async fn expire_rescues(&self) {
        let gone = match self
            .store()
            .expire_rescues(self.config().rescue_retention)
            .await
        {
            Ok(g) => g,
            Err(e) => return tracing::warn!(error = %e, "could not expire rescued snapshots"),
        };
        let Some(store) = self.config().snapshots.clone() else {
            return;
        };
        for r in gone {
            let r = basera_snapshot::SnapshotRef(r);
            if let Err(e) = store.delete(&r).await {
                tracing::warn!(snapshot = %r.0, error = %e, "could not delete an expired rescued snapshot");
            }
        }
    }
}
