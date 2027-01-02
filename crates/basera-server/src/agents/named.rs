//! Named snapshots: an agent's files, and its memory on runtimes that checkpoint, saved on
//! request under a name and kept until deleted, to roll the agent back to or to start a fork
//! from.

use super::housekeeping::pack_with_record;
use super::{AGENT, AgentManager, CONTROLLER, Live, START_TIMEOUT, SuspendedAgent, blocking};
use crate::error::ApiErr;
use axum::http::StatusCode;
use basera_api::{AgentSpec, AgentStatus, ForkFrom, GROUP, Object, SnapshotInfo};
use basera_core::{AgentName, DesiredState, Phase, TenantId};
use basera_platform::AgentRef;
use basera_snapshot::{SnapshotError, SnapshotKey, SnapshotRef, SnapshotStore};
use basera_store::{Apply, Key};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Each named snapshot's size, kind and age, as an object of a kind no API serves, so listing
/// never reads the store.
const KIND: &str = "AgentSnapshot";

#[derive(Default)]
pub(super) struct Named {
    /// Agents with a snapshot or rollback under way.
    busy: Mutex<HashSet<String>>,
    tickets: AtomicU64,
    /// Each warm pool's downloaded source, by (tenant, class), so its slots share one download.
    warm: Mutex<HashMap<(String, String), WarmEntry>>,
}

type WarmEntry = Arc<tokio::sync::Mutex<Option<CachedWarm>>>;

struct CachedWarm {
    sref: String,
    bound_to: String,
    tar: Arc<Scratch>,
}

impl Named {
    fn warm_entry(&self, tenant: &str, class: &str) -> Result<WarmEntry, ApiErr> {
        let mut w = self
            .warm
            .lock()
            .map_err(|_| ApiErr::internal("lock poisoned"))?;
        Ok(w.entry((tenant.to_owned(), class.to_owned()))
            .or_default()
            .clone())
    }

    /// Drops the downloaded sources of pools `keep` no longer wants; a slot still installing
    /// from one holds the file until it is done.
    pub(super) fn retain_warm(&self, keep: impl Fn(&(String, String)) -> bool) {
        if let Ok(mut w) = self.warm.lock() {
            w.retain(|k, _| keep(k));
        }
    }
}

/// One agent's snapshot or rollback; another is refused until it is dropped.
struct Claim<'a> {
    named: &'a Named,
    uid: String,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if let Ok(mut b) = self.named.busy.lock() {
            b.remove(&self.uid);
        }
    }
}

impl Named {
    fn claim(&self, uid: &str) -> Result<Claim<'_>, ApiErr> {
        let mut b = self
            .busy
            .lock()
            .map_err(|_| ApiErr::internal("lock poisoned"))?;
        if !b.insert(uid.to_owned()) {
            return Err(ApiErr::new(
                StatusCode::CONFLICT,
                "snapshot_in_progress",
                "another snapshot or rollback of this agent is under way; retry when it is done",
            ));
        }
        Ok(Claim {
            named: self,
            uid: uid.to_owned(),
        })
    }
}

/// A file under the state directory that is removed when dropped.
struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// How a fork's status begins until it first runs.
pub(super) const FORKED_FROM: &str = "forked from ";

pub fn check_snapshot_name(name: &str) -> Result<(), ApiErr> {
    AgentName::new(name).map(drop).map_err(|_| {
        ApiErr::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_name",
            format!(
                "snapshot name {name:?} must be 1 to 63 lowercase letters, digits and '-', starting and ending with a letter or digit"
            ),
        )
    })
}

/// The snapshot a fork takes of its source when it names none.
pub fn fork_snapshot_name(new_agent: &str) -> String {
    let mut n = format!("fork-{new_agent}");
    n.truncate(63);
    n.trim_end_matches('-').to_owned()
}

fn no_store() -> ApiErr {
    ApiErr::new(
        StatusCode::NOT_IMPLEMENTED,
        "snapshots_unavailable",
        "this daemon keeps no snapshots; configure [snapshots] to name, roll back and fork them",
    )
}

fn snapshot_not_found(agent: &str, snapshot: &str) -> ApiErr {
    ApiErr::new(
        StatusCode::NOT_FOUND,
        "snapshot_not_found",
        format!("agent {agent} has no snapshot {snapshot}"),
    )
}

/// A full disk is 507; anything else about storing a snapshot is the store's fault.
pub(super) fn io_err(e: std::io::Error) -> ApiErr {
    if e.kind() == std::io::ErrorKind::StorageFull {
        return ApiErr::new(
            StatusCode::INSUFFICIENT_STORAGE,
            "insufficient_storage",
            format!("no room for the snapshot: {e}"),
        );
    }
    ApiErr::internal(e)
}

fn store_err(e: SnapshotError) -> ApiErr {
    match e {
        SnapshotError::Io(io) => io_err(io),
        SnapshotError::NotFound(what) => ApiErr::new(
            StatusCode::NOT_FOUND,
            "snapshot_not_found",
            format!("{what} is not in the snapshot store"),
        ),
        other => ApiErr::new(
            StatusCode::BAD_GATEWAY,
            "snapshot_store_unavailable",
            other.to_string(),
        ),
    }
}

fn info(o: &Object) -> Option<SnapshotInfo> {
    Some(SnapshotInfo {
        snapshot: o.spec["snapshot"].as_str()?.to_owned(),
        size: o.spec["size"].as_u64()?,
        memory: o.spec["memory"].as_bool()?,
        created_at: o.metadata.created_at?,
    })
}

fn meta_name(uid: &str, snapshot: &str) -> String {
    format!("{uid}.{snapshot}")
}

impl AgentManager {
    pub fn has_snapshot_store(&self) -> bool {
        self.named_store().is_ok()
    }

    fn named_store(&self) -> Result<Arc<dyn SnapshotStore>, ApiErr> {
        self.cfg.snapshots.clone().ok_or_else(no_store)
    }

    fn gate(&self, uid: &str) -> Result<Arc<tokio::sync::Mutex<()>>, ApiErr> {
        let mut s = self
            .starting
            .lock()
            .map_err(|_| ApiErr::internal("lock poisoned"))?;
        Ok(s.entry(uid.to_owned()).or_default().clone())
    }

    #[cfg(test)]
    pub(crate) fn start_gate(&self, uid: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.gate(uid).expect("gate")
    }

    fn scratch(&self, dir: &str, what: &str) -> Result<Scratch, ApiErr> {
        let d = self.cfg.state_dir.join(dir);
        std::fs::create_dir_all(&d).map_err(io_err)?;
        let n = self.named.tickets.fetch_add(1, Ordering::SeqCst);
        Ok(Scratch(d.join(format!("{what}-{n}"))))
    }

    /// The agent, or 404.
    pub(super) async fn agent_named(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<(Object, String), ApiErr> {
        let a = self
            .get(tenant, AGENT, name)
            .await?
            .ok_or_else(|| ApiErr::not_found(format!("agent {name} not found")))?;
        let uid = a.metadata.uid.clone().unwrap_or_default();
        Ok((a, uid))
    }

    async fn metas(&self, tenant: &str, uid: &str) -> Result<Vec<Object>, ApiErr> {
        let (store, t, u) = (self.store.clone(), tenant.to_owned(), uid.to_owned());
        let mut all = blocking(move || {
            let (all, _) = store.list_all(&t, GROUP, KIND)?;
            Ok(all
                .into_iter()
                .filter(|o| o.spec["agentUid"] == u.as_str())
                .collect::<Vec<_>>())
        })
        .await?;
        all.sort_by_key(|o| (o.metadata.created_at, o.metadata.name.clone()));
        Ok(all)
    }

    async fn meta(
        &self,
        tenant: &str,
        uid: &str,
        snapshot: &str,
    ) -> Result<Option<Object>, ApiErr> {
        self.get(tenant, KIND, &meta_name(uid, snapshot)).await
    }

    async fn delete_meta(&self, tenant: &str, uid: &str, snapshot: &str) -> Result<(), ApiErr> {
        let (store, t, n) = (
            self.store.clone(),
            tenant.to_owned(),
            meta_name(uid, snapshot),
        );
        blocking(move || {
            match store.delete(
                Key {
                    tenant: &t,
                    group: GROUP,
                    kind: KIND,
                    name: &n,
                },
                None,
                CONTROLLER,
            ) {
                Ok(_) | Err(basera_store::StoreError::NotFound(_)) => Ok(()),
                Err(e) => Err(e.into()),
            }
        })
        .await
    }

    /// Agent `name`'s snapshots, oldest first.
    pub async fn snapshots(&self, tenant: &str, name: &str) -> Result<Vec<SnapshotInfo>, ApiErr> {
        self.named_store()?;
        let (_, uid) = self.agent_named(tenant, name).await?;
        Ok(self
            .metas(tenant, &uid)
            .await?
            .iter()
            .filter_map(info)
            .collect())
    }

    /// Saves agent `name` as snapshot `snapshot` in the snapshot store; without `memory`, its
    /// files only.
    #[tracing::instrument(name = "agent_snapshot", skip(self))]
    pub async fn create_snapshot(
        &self,
        tenant: &str,
        name: &str,
        snapshot: &str,
        memory: bool,
    ) -> Result<SnapshotInfo, ApiErr> {
        self.take_snapshot(tenant, name, snapshot, true, memory)
            .await
    }

    /// `keep` applies `spec.snapshots.keep`; a fork's own snapshot must not evict another.
    async fn take_snapshot(
        &self,
        tenant: &str,
        name: &str,
        snapshot: &str,
        keep: bool,
        memory: bool,
    ) -> Result<SnapshotInfo, ApiErr> {
        let store = self.named_store()?;
        check_snapshot_name(snapshot)?;
        let (agent, uid) = self.agent_named(tenant, name).await?;
        let _claim = self.named.claim(&uid)?;
        if self.meta(tenant, &uid, snapshot).await?.is_some() {
            return Err(ApiErr::new(
                StatusCode::CONFLICT,
                "snapshot_exists",
                format!("agent {name} already has a snapshot {snapshot}; delete it first"),
            ));
        }
        let tar = self.scratch("exports", &format!("{uid}-named"))?;
        let bound_to = self.snapshot_binding(tenant, &agent);
        let (size, memory) = self
            .capture(tenant, name, &uid, &tar.0, bound_to, memory)
            .await?;
        let key = SnapshotKey::named(tenant, &uid, snapshot);
        let r = store.put(&key, &tar.0).await.map_err(store_err)?;
        drop(tar);
        // Deleted meanwhile: its snapshot would be unreachable.
        let still = self.get(tenant, AGENT, name).await?;
        if still.and_then(|a| a.metadata.uid) != Some(uid.clone()) {
            let _ = store.delete(&r).await;
            return Err(ApiErr::not_found(format!("agent {name} was deleted")));
        }
        let saved = self
            .put_meta(tenant, name, &uid, snapshot, &r, size, memory)
            .await?;
        self.journal
            .append(
                tenant,
                name,
                &uid,
                "snapshot_created",
                CONTROLLER,
                json!({"snapshot": snapshot, "size": size, "memory": memory}),
            )
            .await;
        let spec: Option<AgentSpec> = serde_json::from_value(agent.spec).ok();
        if keep && let Some(keep) = spec.and_then(|s| s.snapshots).and_then(|s| s.keep) {
            self.keep_newest(tenant, name, &uid, keep as usize, store.as_ref())
                .await;
        }
        info(&saved).ok_or_else(|| ApiErr::internal("snapshot record unreadable"))
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_meta(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        snapshot: &str,
        r: &SnapshotRef,
        size: u64,
        memory: bool,
    ) -> Result<Object, ApiErr> {
        let spec = json!({
            "agent": name,
            "agentUid": uid,
            "snapshot": snapshot,
            "ref": r.0,
            "size": size,
            "memory": memory,
        });
        let (store, t, n) = (
            self.store.clone(),
            tenant.to_owned(),
            meta_name(uid, snapshot),
        );
        blocking(move || {
            let (o, _) = store.apply(Apply {
                key: Key {
                    tenant: &t,
                    group: GROUP,
                    kind: KIND,
                    name: &n,
                },
                api_version: "basera.dev/v1alpha1",
                spec: &spec,
                labels: &Default::default(),
                initial_status: json!({}),
                expected_rv: None,
                principal: CONTROLLER,
                uid: None,
            })?;
            Ok(o)
        })
        .await
    }

    /// `spec.snapshots.keep`: the oldest snapshots beyond `keep` go.
    async fn keep_newest(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        keep: usize,
        store: &dyn SnapshotStore,
    ) {
        let Ok(all) = self.metas(tenant, uid).await else {
            return;
        };
        let extra = all.len().saturating_sub(keep.max(1));
        for o in all.into_iter().take(extra) {
            let snap = o.spec["snapshot"].as_str().unwrap_or_default().to_owned();
            if let Some(r) = o.spec["ref"].as_str()
                && let Err(e) = store.delete(&SnapshotRef(r.to_owned())).await
            {
                tracing::warn!(snapshot = %r, error = %e, "could not delete a snapshot beyond keep");
                continue;
            }
            if self.delete_meta(tenant, uid, &snap).await.is_ok() {
                self.journal
                    .append(
                        tenant,
                        name,
                        uid,
                        "snapshot_deleted",
                        CONTROLLER,
                        json!({"snapshot": snap, "reason": "keep"}),
                    )
                    .await;
            }
        }
    }

    /// Deletes snapshot `snapshot` of agent `name`.
    pub async fn delete_snapshot(
        &self,
        tenant: &str,
        name: &str,
        snapshot: &str,
        principal: &str,
    ) -> Result<(), ApiErr> {
        let store = self.named_store()?;
        let (_, uid) = self.agent_named(tenant, name).await?;
        let _claim = self.named.claim(&uid)?;
        let meta = self
            .meta(tenant, &uid, snapshot)
            .await?
            .ok_or_else(|| snapshot_not_found(name, snapshot))?;
        if let Some(r) = meta.spec["ref"].as_str() {
            store
                .delete(&SnapshotRef(r.to_owned()))
                .await
                .map_err(store_err)?;
        }
        self.delete_meta(tenant, &uid, snapshot).await?;
        self.journal
            .append(
                tenant,
                name,
                &uid,
                "snapshot_deleted",
                principal,
                json!({"snapshot": snapshot}),
            )
            .await;
        Ok(())
    }

    /// The agent was deleted: its snapshots' records go now; the janitor prunes their objects.
    pub(super) async fn forget_named(&self, tenant: &str, uid: &str) {
        let Ok(all) = self.metas(tenant, uid).await else {
            return;
        };
        for o in all {
            if let Some(s) = o.spec["snapshot"].as_str() {
                let _ = self.delete_meta(tenant, uid, s).await;
            }
        }
    }

    /// Writes agent `name` into the snapshot tar `out`, encrypted for `bound_to`, with its memory
    /// when `memory` is asked for and it is running on a runtime that checkpoints, or suspended
    /// with a checkpoint. Returns (size, memory).
    async fn capture(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        out: &Path,
        bound_to: String,
        memory: bool,
    ) -> Result<(u64, bool), ApiErr> {
        let record = self.record(tenant, name, uid).await?;
        let seal = self.seal_for(bound_to);
        // No start, stop or death handling for the agent while its files are read.
        let gate = self.gate(uid)?;
        let _held = gate.lock().await;
        let workspace = self.workspace_dir(tenant, uid);
        let live = self.get_live(uid);
        let memory_runtime = memory && live.as_ref().is_some_and(|l| l.keeps_memory());
        let packed = match live {
            Some(l) if memory_runtime => return self.capture_memory(&l, record, out, seal).await,
            Some(l) => {
                // A frozen sandbox can't change its files; one that can't freeze is read as it
                // runs, which the packer tolerates.
                let mut park = l.park.lock().await;
                let froze =
                    park.is_none() && l.can_freeze && l.runtime.freeze(&l.worker).await.is_ok();
                let layer = self.layer_dir(tenant, uid);
                let packed =
                    pack_with_record(record, workspace, None, layer, out.to_path_buf(), seal).await;
                if froze && let Err(e) = l.runtime.thaw(&l.worker).await {
                    *park = Some(super::Park::idle());
                    drop(park);
                    tracing::warn!(agent = %name, error = %e, "thaw after a snapshot failed; suspending");
                    self.suspend_now(uid, "thaw failed").await;
                }
                packed
            }
            None => {
                let ckpt = self.checkpoint_dir(tenant, uid);
                let ckpt = (memory && ckpt.is_dir()).then_some(ckpt);
                let memory = ckpt.is_some();
                let layer = self.layer_dir(tenant, uid);
                let size =
                    pack_with_record(record, workspace, ckpt, layer, out.to_path_buf(), seal)
                        .await?
                        .map_err(io_err)?;
                return Ok((size, memory));
            }
        };
        Ok((packed?.map_err(io_err)?, false))
    }

    /// A running agent on a runtime that checkpoints: checkpoint, pack the stopped sandbox's
    /// files and memory together, and restore it in place. The agent is paused for that long.
    async fn capture_memory(
        &self,
        l: &Arc<Live>,
        record: Vec<u8>,
        out: &Path,
        seal: Option<(basera_snapshot::Keyring, String)>,
    ) -> Result<(u64, bool), ApiErr> {
        let mut park = l.park.lock().await;
        let was_frozen = park.is_some();
        // The sandbox runs again after the checkpoint: one its owner froze is frozen again.
        let owner_park = park.filter(|p| p.owner.is_some());
        let dir = self.scratch("exports", &format!("{}-checkpoint", l.uid))?;
        let kept = match self.me.upgrade() {
            // Spawned, so it runs to the end if its caller goes away: a sandbox left paused
            // would hold the agent's files and cells for good.
            Some(me) => {
                let (l, out, dir, seal) =
                    (l.clone(), out.to_path_buf(), dir.0.clone(), seal.clone());
                tokio::spawn(async move { me.capture_kept(&l, record, &out, seal, &dir).await })
                    .await
                    .unwrap_or_else(|e| Kept::Done(Err(ApiErr::internal(e))))
            }
            None => Kept::Unsupported(record),
        };
        let record = match kept {
            Kept::Done(r) => {
                *park = None;
                let refrozen = self.refreeze(l, &mut park, owner_park).await;
                drop(park);
                // A snapshot is activity: the agent isn't frozen the moment it runs on.
                l.touch();
                if was_frozen && !refrozen {
                    self.journal
                        .phase(
                            &l.tenant,
                            &l.name,
                            Phase::Running,
                            Some(l.worker.0.clone()),
                            None,
                            false,
                        )
                        .await;
                }
                return r;
            }
            Kept::Unsupported(record) => record,
        };
        // From here the sandbox may stop: its watcher must not take that for a death.
        l.sandbox_gen.fetch_add(1, Ordering::SeqCst);
        // Pipe attaches and tunnels reach out of the sandbox, which no checkpoint can keep.
        l.end_streams("agent checkpointed for a snapshot").await;
        let parked = super::park_procs(l);
        let saved = l.runtime.checkpoint(&l.worker, &dir.0).await;
        let saved =
            saved.and_then(|()| super::write_parked(&dir.0, &parked).map_err(super::driver_err));
        let saved = saved.and_then(|()| {
            super::write_names(&dir.0, l._gateway.as_ref()).map_err(super::driver_err)
        });
        let saved = saved.and_then(|()| {
            super::write_hostname(&dir.0, &l.uid, &l.sandbox).map_err(super::driver_err)
        });
        if let Err(e) = saved {
            // A checkpoint that failed may still have stopped it; the new watcher sees that.
            super::unpark_procs(l, &parked, false);
            self.watch(l);
            return Err(ApiErr::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "snapshot_failed",
                format!("checkpoint failed: {e}"),
            ));
        }
        let packed = pack_with_record(
            record,
            l.workspace.clone(),
            Some(dir.0.clone()),
            self.layer_dir(&l.tenant, &l.uid),
            out.to_path_buf(),
            seal,
        )
        .await;
        let agent = AgentRef {
            tenant: TenantId::new(&l.tenant).map_err(ApiErr::internal)?,
            name: AgentName::new(&l.name).map_err(ApiErr::internal)?,
            uid: l.uid.clone(),
        };
        let restored = tokio::time::timeout(
            START_TIMEOUT,
            l.runtime.restore(&agent, &l.workspace, &l.sandbox, &dir.0),
        )
        .await;
        match restored {
            Ok(Ok(w)) if w == l.worker => {
                *park = None;
                // Parked by this daemon just now, so every process carries its mark.
                self.reattach_procs(l, parked, &[]);
                let refrozen = self.refreeze(l, &mut park, owner_park).await;
                drop(park);
                if was_frozen && !refrozen {
                    self.journal
                        .phase(
                            &l.tenant,
                            &l.name,
                            Phase::Running,
                            Some(l.worker.0.clone()),
                            None,
                            false,
                        )
                        .await;
                }
                self.watch(l);
            }
            other => {
                if let Ok(Ok(w)) = other {
                    let _ = l.runtime.stop(&w).await;
                }
                drop(park);
                tracing::warn!(agent = %l.name, "restore after a snapshot failed; suspending with its checkpoint");
                self.suspend_with_checkpoint(l, &dir.0).await;
            }
        }
        Ok((packed?.map_err(io_err)?, true))
    }

    /// Freezes an agent its owner froze again before its park lock goes, so no call queued on
    /// it runs meanwhile; true when frozen. It keeps its place in line for a suspend.
    async fn refreeze(
        &self,
        l: &Live,
        park: &mut Option<super::Park>,
        owner: Option<super::Park>,
    ) -> bool {
        let Some(owner) = owner else { return false };
        if let Err(e) = l.runtime.freeze(&l.worker).await {
            tracing::warn!(agent = %l.name, error = %e, "freeze after a snapshot failed; suspending");
            // After the snapshot, which holds the start gate a suspend takes.
            if let Some(me) = self.me.upgrade() {
                let uid = l.uid.clone();
                tokio::spawn(async move { me.suspend(&uid, "suspended by owner").await });
            }
            return false;
        }
        *park = Some(owner);
        true
    }

    /// A running agent on a runtime that checkpoints and keeps the sandbox: paused while its
    /// memory is saved and its files are packed, then it runs on with every session but pipe
    /// attaches and tunnels, which reach out of the sandbox. `Unsupported` hands `record` back.
    async fn capture_kept(
        &self,
        l: &Arc<Live>,
        record: Vec<u8>,
        out: &Path,
        seal: Option<(basera_snapshot::Keyring, String)>,
        dir: &Path,
    ) -> Kept {
        l.end_streams("agent checkpointed for a snapshot").await;
        // Recorded for the image but not parked: their sessions carry on, so one that ends
        // meanwhile is still seen to end.
        let parked = super::saved_procs(l);
        match l.runtime.checkpoint_paused(&l.worker, dir).await {
            Ok(()) => {}
            Err(basera_platform::PlatformError::Unsupported { .. }) => {
                return Kept::Unsupported(record);
            }
            // The sandbox runs on (or its watcher sees it gone): the old way may still work,
            // with a runsc too old to keep it, say.
            Err(e) => {
                tracing::info!(agent = %l.name, error = %e, "checkpoint keeping the sandbox failed; restoring it in place instead");
                return Kept::Unsupported(record);
            }
        }
        let saved = super::write_parked(dir, &parked)
            .and_then(|()| super::write_names(dir, l._gateway.as_ref()))
            .and_then(|()| super::write_hostname(dir, &l.uid, &l.sandbox))
            .map_err(super::driver_err);
        let packed: Result<u64, ApiErr> = match &saved {
            Ok(()) => match pack_with_record(
                record,
                l.workspace.clone(),
                Some(dir.to_path_buf()),
                self.layer_dir(&l.tenant, &l.uid),
                out.to_path_buf(),
                seal,
            )
            .await
            {
                Ok(r) => r.map_err(io_err),
                Err(e) => Err(ApiErr::internal(e)),
            },
            Err(e) => Err(ApiErr::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "snapshot_failed",
                format!("checkpoint failed: {e}"),
            )),
        };
        if let Err(e) = l.runtime.resume_checkpointed(&l.worker).await {
            // Its control channel ended, which its watcher takes for a death.
            tracing::warn!(agent = %l.name, error = %e, "the agent did not run on after a snapshot");
        }
        Kept::Done(packed.map(|n| (n, true)))
    }

    /// The sandbox is gone after a checkpoint: the agent is suspended with that checkpoint, so
    /// its next call restores it again.
    async fn suspend_with_checkpoint(&self, l: &Arc<Live>, checkpoint: &Path) {
        self.forget(&l.uid);
        self.release_devices(&l.uid);
        // Status is written by name: never onto an agent recreated under it meanwhile.
        if self
            .agent_named(&l.tenant, &l.name)
            .await
            .map_or(true, |(_, uid)| uid != l.uid)
        {
            return;
        }
        let ckpt = self.checkpoint_dir(&l.tenant, &l.uid);
        let _ = std::fs::remove_dir_all(&ckpt);
        let kept = ckpt
            .parent()
            .map(std::fs::create_dir_all)
            .transpose()
            .and_then(|_| std::fs::rename(checkpoint, &ckpt))
            .is_ok();
        let message = "restore after a snapshot failed";
        self.set_phase(
            &l.tenant,
            &l.name,
            Phase::Suspending,
            None,
            Some(message.into()),
        )
        .await;
        let status = AgentStatus {
            phase: Phase::Suspended,
            resources: None,
            image: None,
            accelerators: None,
            worker: None,
            snapshot: kept.then(|| ckpt.to_string_lossy().into_owned()),
            message: Some(message.into()),
        };
        self.journal.status(&l.tenant, &l.name, status, true).await;
        self.journal(
            l,
            "lifecycle",
            CONTROLLER,
            json!({"phase": "Suspended", "reason": message, "kept": if kept { "memory" } else { "files" }}),
        )
        .await;
        self.after_offline_change(&l.tenant, &l.name, &l.uid).await;
    }

    /// Rolls agent `name` back to its snapshot `snapshot`.
    #[tracing::instrument(name = "agent_rollback", skip(self))]
    pub async fn rollback(
        &self,
        tenant: &str,
        name: &str,
        snapshot: &str,
        principal: &str,
    ) -> Result<Value, ApiErr> {
        let store = self.named_store()?;
        let (_, uid) = self.agent_named(tenant, name).await?;
        let _claim = self.named.claim(&uid)?;
        let meta = self
            .meta(tenant, &uid, snapshot)
            .await?
            .ok_or_else(|| snapshot_not_found(name, snapshot))?;
        let r = SnapshotRef(meta.spec["ref"].as_str().unwrap_or_default().to_owned());
        let tar = self.scratch("imports", &format!("{uid}-rollback"))?;
        store.get(&r, &tar.0).await.map_err(store_err)?;
        self.roll_back_to(tenant, name, &uid, snapshot, &tar.0, principal)
            .await
    }

    /// Replaces the agent's workspace and checkpoint with the snapshot tar `tar`. A running agent
    /// is stopped first and started again from it, memory included when the snapshot has some.
    async fn roll_back_to(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        snapshot: &str,
        tar: &Path,
        principal: &str,
    ) -> Result<Value, ApiErr> {
        let gate = self.gate(uid)?;
        let held = gate.lock().await;
        let (agent, now) = self.agent_named(tenant, name).await?;
        if now != uid {
            return Err(ApiErr::not_found(format!("agent {name} was replaced")));
        }
        let current = self.get_live(uid);
        let parked = match &current {
            Some(l) => Some(l.park.lock().await),
            None => None,
        };
        let was_live = match self.forget(uid) {
            Some(l) => {
                self.set_phase(
                    tenant,
                    name,
                    Phase::Suspending,
                    None,
                    Some("rolling back".into()),
                )
                .await;
                for p in l.procs.all() {
                    p.finish(super::procs::State::Killed, None);
                }
                if let Err(e) = self.stop_live(&l).await {
                    tracing::warn!(agent = %name, error = %e, "stop failed");
                }
                true
            }
            None => false,
        };
        drop(parked);
        let unpacked = self.scratch("imports", &format!("{uid}-rollback-unpacked"))?;
        let bound_to = self.snapshot_binding(tenant, &agent);
        let installed = self.install(tenant, uid, tar, &unpacked.0, &bound_to).await;
        if installed.is_err() && !was_live {
            // Unpacking failed before anything was replaced: the agent stays as it was.
            return installed.map(|_| Value::Null);
        }
        let ckpt = self.checkpoint_dir(tenant, uid);
        let memory = ckpt.is_dir();
        let before: Phase =
            serde_json::from_value(agent.status["phase"].clone()).unwrap_or(Phase::Created);
        // Failed has no edge to Suspended; it resumes from the snapshot all the same.
        let phase = match before {
            Phase::Failed if !was_live => Phase::Failed,
            _ => Phase::Suspended,
        };
        let message = match &installed {
            Ok(()) => format!("rolled back to snapshot {snapshot}"),
            Err(e) => format!("rollback to snapshot {snapshot} failed: {}", e.1.message),
        };
        let status = AgentStatus {
            phase,
            worker: None,
            snapshot: memory.then(|| ckpt.to_string_lossy().into_owned()),
            message: Some(message),
            resources: None,
            image: None,
            accelerators: None,
        };
        self.journal.status(tenant, name, status, true).await;
        installed?;
        self.journal
            .append(
                tenant,
                name,
                uid,
                "rolled_back",
                principal,
                json!({"snapshot": snapshot, "memory": memory}),
            )
            .await;
        drop(held);
        let spec: Option<AgentSpec> = serde_json::from_value(agent.spec).ok();
        let wanted = spec.is_some_and(|s| s.state == DesiredState::Running);
        if was_live && wanted {
            self.live(tenant, name).await?;
        } else {
            // Its durable copies must hold the rolled-back files, not the ones before.
            self.after_offline_change(tenant, name, uid).await;
        }
        Ok(json!({
            "rolledBack": snapshot,
            "memory": memory,
            "phase": if was_live && wanted { "Running" } else { "Suspended" },
        }))
    }

    /// A not-running agent's files changed: a cluster's or a single daemon's copy is redone.
    async fn after_offline_change(&self, tenant: &str, name: &str, uid: &str) {
        if let Some(sink) = &self.cfg.snapshot_sink {
            let checkpoint = self.checkpoint_dir(tenant, uid);
            let (epoch, cluster_uid) = self.placement_of(tenant, name).await;
            sink.suspended(SuspendedAgent {
                epoch,
                cluster_uid,
                workspace: self.workspace_dir(tenant, uid),
                checkpoint: checkpoint.exists().then_some(checkpoint),
                layer: Some(self.layer_dir(tenant, uid)).filter(|l| l.is_dir()),
                tenant: tenant.to_owned(),
                name: name.to_owned(),
                uid: uid.to_owned(),
            });
        }
        self.save_snapshot(tenant, name, uid);
    }

    /// Before creating agent `new` with `spec.from`: the source's snapshot, fetched into a local
    /// tar (taking one first when `from` names none). Runs to its end even if the caller hangs
    /// up, so a snapshot taken for the fork is always deleted.
    pub async fn fetch_fork_source(
        self: &Arc<Self>,
        tenant: &str,
        new: &str,
        from: &ForkFrom,
    ) -> Result<ForkSource, ApiErr> {
        let (me, tenant, new, from) = (
            self.clone(),
            tenant.to_owned(),
            new.to_owned(),
            from.clone(),
        );
        tokio::spawn(async move { me.fetch_fork_source_now(&tenant, &new, &from).await })
            .await
            .map_err(ApiErr::internal)?
    }

    async fn fetch_fork_source_now(
        &self,
        tenant: &str,
        new: &str,
        from: &ForkFrom,
    ) -> Result<ForkSource, ApiErr> {
        let store = self.named_store()?;
        let (src, src_uid) = self.agent_named(tenant, &from.agent).await.map_err(|_| {
            ApiErr::new(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("spec.from: agent {} not found", from.agent),
            )
        })?;
        let (snapshot, temporary) = match &from.snapshot {
            Some(s) => (s.clone(), false),
            None => {
                let s = fork_snapshot_name(new);
                self.take_snapshot(tenant, &from.agent, &s, false, true)
                    .await?;
                (s, true)
            }
        };
        let meta = self
            .meta(tenant, &src_uid, &snapshot)
            .await?
            .ok_or_else(|| snapshot_not_found(&from.agent, &snapshot))?;
        let r = SnapshotRef(meta.spec["ref"].as_str().unwrap_or_default().to_owned());
        let tar = self.scratch("imports", "fork")?;
        let got = store.get(&r, &tar.0).await.map_err(store_err);
        // A snapshot taken only for this fork has served once it is downloaded.
        if temporary {
            let _ = self
                .delete_snapshot(tenant, &from.agent, &snapshot, CONTROLLER)
                .await;
        }
        got?;
        Ok(ForkSource {
            agent: from.agent.clone(),
            snapshot,
            bound_to: self.snapshot_binding(tenant, &src),
            tar: Arc::new(tar),
        })
    }

    /// A uid for an agent about to be forked, with its start gate held: an agent created
    /// Running can't be started before its snapshot is in place.
    pub async fn reserve_fork(&self) -> Result<(String, tokio::sync::OwnedMutexGuard<()>), ApiErr> {
        let uid = uuid::Uuid::now_v7().to_string();
        let held = self.gate(&uid)?.lock_owned().await;
        Ok((uid, held))
    }

    /// Drops the gate of a reserved uid no agent took.
    pub fn unreserve_fork(&self, uid: &str, held: tokio::sync::OwnedMutexGuard<()>) {
        drop(held);
        if let Ok(mut s) = self.starting.lock() {
            s.remove(uid);
        }
    }

    /// The just-created agent `name` gets its source's files and memory, and begins Suspended so
    /// its first call resumes from them. `_held` is its start gate, from [`Self::reserve_fork`].
    pub async fn start_fork(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        src: ForkSource,
        principal: &str,
        _held: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<(), ApiErr> {
        if self.get_live(uid).is_some() {
            return Err(ApiErr::new(
                StatusCode::CONFLICT,
                "agent_running",
                format!("agent {name} was started before its snapshot was in place"),
            ));
        }
        let unpacked = self.scratch("imports", &format!("{uid}-fork"))?;
        self.install(tenant, uid, &src.tar.0, &unpacked.0, &src.bound_to)
            .await?;
        self.forked(tenant, name, uid, &src.agent, &src.snapshot, principal)
            .await;
        Ok(())
    }

    async fn forked(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        agent: &str,
        snapshot: &str,
        principal: &str,
    ) {
        let ckpt = self.checkpoint_dir(tenant, uid);
        let memory = ckpt.is_dir();
        let status = AgentStatus {
            phase: Phase::Suspended,
            resources: None,
            image: None,
            accelerators: None,
            worker: None,
            snapshot: memory.then(|| ckpt.to_string_lossy().into_owned()),
            message: Some(format!("{FORKED_FROM}{agent}/{snapshot}")),
        };
        self.journal.status(tenant, name, status, true).await;
        self.journal
            .append(
                tenant,
                name,
                uid,
                "forked",
                principal,
                json!({"agent": agent, "snapshot": snapshot, "memory": memory}),
            )
            .await;
    }

    /// A cluster chunk's half of a named snapshot: capture agent `name` and upload it to `url`,
    /// presigned by its router for exactly that snapshot. Returns what the router records.
    pub async fn snapshot_to(
        &self,
        tenant: &str,
        name: &str,
        url: &str,
        memory: bool,
        grant: Option<&str>,
    ) -> Result<Value, ApiErr> {
        let url = self.router_url(url)?;
        let parts = grant.zip(self.cfg.router.as_deref()).map(|(g, base)| {
            basera_snapshot::presigned::Parts {
                base: base.to_owned(),
                grant: g.to_owned(),
            }
        });
        let (agent, uid) = self.agent_named(tenant, name).await?;
        let _claim = self.named.claim(&uid)?;
        let tar = self.scratch("exports", &format!("{uid}-named"))?;
        let bound_to = self.snapshot_binding(tenant, &agent);
        let sealed = self.cfg.snapshot_keys.is_some();
        let (size, memory) = self
            .capture(tenant, name, &uid, &tar.0, bound_to, memory)
            .await?;
        basera_snapshot::presigned::put_file_or_parts(
            &basera_snapshot::presigned::transfer_client(),
            &url,
            &tar.0,
            parts.as_ref(),
        )
        .await
        .map_err(|e| match e {
            SnapshotError::Refused(m) if m.contains("413") || m.contains("507") => {
                ApiErr::new(StatusCode::INSUFFICIENT_STORAGE, "insufficient_storage", m)
            }
            other => store_err(other),
        })?;
        // The router sends a fork of a sealed snapshot its source's uid, which only it can open.
        Ok(json!({"size": size, "memory": memory, "sealed": sealed}))
    }

    /// A cluster chunk's half of a rollback: the snapshot comes from `url`.
    pub async fn rollback_from(
        &self,
        tenant: &str,
        name: &str,
        snapshot: &str,
        url: &str,
        principal: &str,
    ) -> Result<Value, ApiErr> {
        let url = self.router_url(url)?;
        let (_, uid) = self.agent_named(tenant, name).await?;
        let _claim = self.named.claim(&uid)?;
        let tar = self.scratch("imports", &format!("{uid}-rollback"))?;
        basera_snapshot::presigned::get_file(&basera_snapshot::presigned::client(), &url, &tar.0)
            .await
            .map_err(store_err)?;
        self.roll_back_to(tenant, name, &uid, snapshot, &tar.0, principal)
            .await
    }

    /// Records that agent `name` starts from a warm slot restored from `from` (`agent/snapshot`):
    /// the journal says it was forked, its status stays as created, so the slot is claimed.
    pub async fn note_warm_fork(&self, tenant: &str, name: &str, from: &str, principal: &str) {
        let Ok((_, uid)) = self.agent_named(tenant, name).await else {
            return;
        };
        let (agent, snapshot) = from.split_once('/').unwrap_or((from, ""));
        self.journal
            .append(
                tenant,
                name,
                &uid,
                "forked",
                principal,
                json!({"agent": agent, "snapshot": snapshot, "warm": true}),
            )
            .await;
    }

    /// Records a fork's origin after a cluster restore gave it the snapshot.
    pub async fn note_fork(&self, tenant: &str, name: &str, from: &str, principal: &str) {
        let Ok((_, uid)) = self.agent_named(tenant, name).await else {
            return;
        };
        let (agent, snapshot) = from.split_once('/').unwrap_or((from, ""));
        self.forked(tenant, name, &uid, agent, snapshot, principal)
            .await;
    }

    /// `url` made absolute against this chunk's router.
    fn router_url(&self, url: &str) -> Result<String, ApiErr> {
        match &self.cfg.router {
            Some(base) => Ok(basera_snapshot::presigned::resolve(base, url)),
            None if url.starts_with('/') => Err(ApiErr::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "no_router",
                "this node has no router to reach the snapshot through",
            )),
            None => Ok(url.to_owned()),
        }
    }
}

/// Where a class's warm slots come from now: the snapshot's reference, which tells a slot from
/// an older one, and how to fetch it.
pub(super) struct WarmSource {
    /// Which save of the snapshot: its reference and when it was saved.
    pub sref: String,
    agent: String,
    snapshot: String,
    fetch: WarmFetch,
}

enum WarmFetch {
    /// This daemon's own store; the snapshot opens as its source agent.
    Store { r: SnapshotRef, bound_to: String },
    /// A router's download; a sealed snapshot opens as its source agent's uid.
    Url {
        url: String,
        sealed_for: Option<String>,
    },
}

impl AgentManager {
    /// Class `class`'s warm source, `from`: through the routers on a cluster chunk, which holds
    /// no store credentials, else from this daemon's store.
    pub(super) async fn warm_source(
        &self,
        tenant: &str,
        class: &str,
        from: &ForkFrom,
    ) -> Result<WarmSource, ApiErr> {
        let snapshot = from
            .snapshot
            .clone()
            .ok_or_else(|| ApiErr::invalid("warmFrom names a snapshot", vec![]))?;
        if self.cfg.router.is_some() {
            let sink = self.cfg.snapshot_sink.clone().ok_or_else(no_store)?;
            let w = sink.warm_source(tenant, class).await.map_err(|e| {
                ApiErr::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "warm_source_unavailable",
                    e,
                )
            })?;
            let w =
                w.ok_or_else(|| ApiErr::not_found(format!("class {class} names no warm source")))?;
            return Ok(WarmSource {
                sref: w.snapshot,
                agent: from.agent.clone(),
                snapshot,
                fetch: WarmFetch::Url {
                    url: self.router_url(&w.url)?,
                    sealed_for: w.sealed_for,
                },
            });
        }
        let (src, src_uid) = self
            .agent_named(tenant, &from.agent)
            .await
            .map_err(|_| ApiErr::not_found(format!("warmFrom: agent {} not found", from.agent)))?;
        let meta = self
            .meta(tenant, &src_uid, &snapshot)
            .await?
            .ok_or_else(|| snapshot_not_found(&from.agent, &snapshot))?;
        let sref = meta.spec["ref"].as_str().unwrap_or_default().to_owned();
        // A save under the same name reuses the reference: the time tells the saves apart.
        let saved = meta
            .metadata
            .created_at
            .map(|t| t.to_rfc3339())
            .unwrap_or_default();
        Ok(WarmSource {
            sref: format!("{sref}@{saved}"),
            agent: from.agent.clone(),
            snapshot,
            fetch: WarmFetch::Store {
                r: SnapshotRef(sref),
                bound_to: self.snapshot_binding(tenant, &src),
            },
        })
    }

    /// Fetches `w` for a slot of `class`, or a create that found none, to install under `uid`:
    /// downloaded once per save and shared by the class's slots.
    pub(super) async fn fetch_warm(
        &self,
        tenant: &str,
        class: &str,
        uid: &str,
        w: &WarmSource,
    ) -> Result<ForkSource, ApiErr> {
        let bound_to = match &w.fetch {
            WarmFetch::Store { bound_to, .. } => bound_to.clone(),
            WarmFetch::Url { sealed_for, .. } => {
                super::housekeeping::sealed_for(tenant, sealed_for.as_deref().unwrap_or(uid))
            }
        };
        // Held through the download, so slots booting together wait for one.
        let entry = self.named.warm_entry(tenant, class)?;
        let mut cached = entry.lock().await;
        let tar = match cached
            .as_ref()
            .filter(|c| c.sref == w.sref && c.bound_to == bound_to)
        {
            Some(c) => c.tar.clone(),
            None => {
                let tar = self.scratch("imports", "warm")?;
                match &w.fetch {
                    WarmFetch::Store { r, .. } => self
                        .named_store()?
                        .get(r, &tar.0)
                        .await
                        .map_err(store_err)?,
                    WarmFetch::Url { url, .. } => basera_snapshot::presigned::get_file(
                        &basera_snapshot::presigned::client(),
                        url,
                        &tar.0,
                    )
                    .await
                    .map_err(store_err)?,
                }
                crate::metrics::get().warm_source_downloads.inc();
                let tar = Arc::new(tar);
                *cached = Some(CachedWarm {
                    sref: w.sref.clone(),
                    bound_to: bound_to.clone(),
                    tar: tar.clone(),
                });
                tar
            }
        };
        Ok(ForkSource {
            agent: w.agent.clone(),
            snapshot: w.snapshot.clone(),
            bound_to,
            tar,
        })
    }

    /// Puts `src` in place as `uid`'s files and checkpoint, for a warm slot about to restore.
    pub(super) async fn install_warm(
        &self,
        tenant: &str,
        uid: &str,
        src: &ForkSource,
    ) -> Result<(), ApiErr> {
        let unpacked = self.scratch("imports", &format!("{uid}-warm"))?;
        self.install(tenant, uid, &src.tar.0, &unpacked.0, &src.bound_to)
            .await
    }

    /// For a new agent whose `from` is its class's `warmFrom` and that found no warm slot: the
    /// same snapshot, fetched as a slot's is (through the routers on a cluster chunk). `None`
    /// for any other agent.
    pub async fn warm_fork(
        &self,
        tenant: &str,
        spec: &Value,
    ) -> Result<Option<ForkSource>, ApiErr> {
        let Ok(spec) = serde_json::from_value::<AgentSpec>(spec.clone()) else {
            return Ok(None);
        };
        let Some(from) = spec.from.as_ref() else {
            return Ok(None);
        };
        let class = match self.get(tenant, "AgentClass", &spec.class).await? {
            Some(c) => serde_json::from_value::<basera_api::AgentClassSpec>(c.spec)
                .map_err(ApiErr::internal)?,
            None => return Ok(None),
        };
        if class.warm_from.as_ref() != Some(from) {
            return Ok(None);
        }
        let w = self.warm_source(tenant, &spec.class, from).await?;
        self.fetch_warm(tenant, &spec.class, "", &w).await.map(Some)
    }
}

/// A fork's source snapshot, downloaded and waiting for the new agent.
pub struct ForkSource {
    agent: String,
    snapshot: String,
    /// The source agent, which its snapshot is encrypted for.
    bound_to: String,
    tar: Arc<Scratch>,
}

impl std::fmt::Debug for ForkSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForkSource")
            .field("agent", &self.agent)
            .field("snapshot", &self.snapshot)
            .finish()
    }
}

/// A snapshot taken with the sandbox kept, or the record back for one taken the old way.
enum Kept {
    Done(Result<(u64, bool), ApiErr>),
    Unsupported(Vec<u8>),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_snapshot_or_rollback_per_agent_at_a_time() {
        let n = Named::default();
        let held = n.claim("u1").unwrap();
        let again = n.claim("u1").err().unwrap();
        assert_eq!(again.0, StatusCode::CONFLICT);
        assert_eq!(again.1.code, "snapshot_in_progress");
        assert!(n.claim("u2").is_ok(), "other agents are not held up");
        drop(held);
        assert!(n.claim("u1").is_ok());
    }

    #[test]
    fn a_full_disk_is_507() {
        let e = io_err(std::io::Error::from(std::io::ErrorKind::StorageFull));
        assert_eq!(e.0, StatusCode::INSUFFICIENT_STORAGE);
        assert_eq!(
            io_err(std::io::Error::other("x")).0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }
}
