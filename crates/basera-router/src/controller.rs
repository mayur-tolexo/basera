//! The cluster controller: one router at a time, elected by the store. It declares chunks lost
//! once their lease is overdue, moves agents that waited too long for one to their last backup,
//! and settles agents whose start never finished.

use crate::state::Router;
use std::sync::atomic::Ordering;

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
                        reqwest::Body::from(""),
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
