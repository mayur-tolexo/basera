//! A chunk's side of RFC-0009: the local copies the cluster no longer assigns here, deleted or
//! rescued as its routers decide, and backups of running agents' files.

use super::{
    AGENT, AgentManager, BackupOutcome, CONTROLLER, EPOCH_LABEL, Live, SuspendedAgent, UID_LABEL,
};
use crate::error::ApiErr;
use basera_api::{AgentClassSpec, GROUP};
use basera_store::Key;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How often running agents are checked for a backup that is due.
pub(super) const BACKUP_TICK: Duration = Duration::from_secs(10);

/// A local copy of an agent a router placed here that the cluster no longer assigns to this
/// chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unassigned {
    pub tenant: String,
    pub name: String,
    /// Its cluster uid.
    pub uid: String,
    /// The placement epoch it was made at.
    pub epoch: i64,
}

/// Backup bookkeeping per agent uid, for this process's lifetime.
#[derive(Default)]
pub(super) struct Backups {
    by_uid: Mutex<HashMap<String, BackupState>>,
}

struct BackupState {
    /// The files as of the last backup recorded or found unchanged.
    fingerprint: Option<u64>,
    /// When the durable copy was last known to hold the agent's files.
    confirmed: Instant,
    last_try: Option<Instant>,
    busy: bool,
}

/// What a tree looks like without reading any file: each entry's path, size, mode, inode and
/// change times. Equal fingerprints mean nothing under `roots` changed. Each level is opened
/// relative to its parent without following symlinks, as the packer does: the agent controls
/// these trees.
pub(super) fn fingerprint(roots: &[PathBuf]) -> u64 {
    use cap_fs_ext::DirExt;
    use std::hash::{Hash, Hasher};
    let mut sum: u64 = 0;
    let mut count: u64 = 0;
    let mut dirs: Vec<(PathBuf, cap_std::fs::Dir)> = roots
        .iter()
        .filter_map(|r| {
            let d = cap_std::fs::Dir::open_ambient_dir(r, cap_std::ambient_authority()).ok()?;
            Some((r.clone(), d))
        })
        .collect();
    while let Some((at, dir)) = dirs.pop() {
        let Ok(entries) = dir.entries() else {
            continue;
        };
        for e in entries.flatten() {
            let name = e.file_name();
            let Ok(m) = dir.symlink_metadata(&name) else {
                continue;
            };
            let mut h = std::collections::hash_map::DefaultHasher::new();
            at.join(&name).hash(&mut h);
            m.len().hash(&mut h);
            m.modified().ok().map(|t| t.into_std()).hash(&mut h);
            // A tool can set mtime back; the change time it can't.
            #[cfg(unix)]
            {
                use cap_fs_ext::OsMetadataExt;
                (m.mode(), m.ino(), m.ctime(), m.ctime_nsec()).hash(&mut h);
            }
            // Entries are summed, so the order directories list them in doesn't matter.
            sum = sum.wrapping_add(h.finish());
            count += 1;
            if m.is_dir()
                && let Ok(sub) = dir.open_dir_nofollow(&name)
            {
                dirs.push((at.join(&name), sub));
            }
        }
    }
    sum ^ count.rotate_left(32)
}

/// Up to a tenth of `every`, fixed per agent: agents first seen together don't stay in step.
fn jitter(uid: &str, every: Duration) -> Duration {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    uid.hash(&mut h);
    let span = (every.as_millis() / 10).max(1) as u64;
    Duration::from_millis(h.finish() % span)
}

impl AgentManager {
    /// Local copies of agents a router placed here that the cluster no longer assigns to this
    /// chunk, given as (tenant, name, cluster uid). Agents younger than `grace` are left out: a
    /// create's cluster row exists before its copy here. `None` when the store can't be read:
    /// an empty list would say every copy is gone.
    pub async fn unassigned(
        &self,
        assigned: &[(String, String, String)],
        grace: Duration,
    ) -> Option<Vec<Unassigned>> {
        let store = self.store.clone();
        let Ok(Ok(agents)) =
            tokio::task::spawn_blocking(move || store.list_kind(GROUP, AGENT)).await
        else {
            return None;
        };
        let now = chrono::Utc::now();
        let mut out = Vec::new();
        for a in agents {
            let labels = &a.metadata.labels;
            let (Some(epoch), Some(uid)) = (
                labels.get(EPOCH_LABEL).and_then(|e| e.parse().ok()),
                labels.get(UID_LABEL).cloned(),
            ) else {
                continue;
            };
            let tenant = a.metadata.tenant.clone().unwrap_or_default();
            let name = a.metadata.name.clone();
            if assigned
                .iter()
                .any(|(t, n, u)| *t == tenant && *n == name && *u == uid)
            {
                continue;
            }
            let young = a
                .metadata
                .created_at
                .is_some_and(|c| (now - c).to_std().unwrap_or_default() < grace);
            if !young {
                out.push(Unassigned {
                    tenant,
                    name,
                    uid,
                    epoch,
                });
            }
        }
        Some(out)
    }

    /// The local object of `copy`, if it is still that copy: same cluster uid and epoch. The
    /// agent may have been placed here again at a newer epoch since the router judged it.
    async fn still(&self, copy: &Unassigned) -> Option<basera_api::Object> {
        let obj = self
            .get(&copy.tenant, AGENT, &copy.name)
            .await
            .ok()
            .flatten()?;
        let l = &obj.metadata.labels;
        let same = l.get(UID_LABEL) == Some(&copy.uid)
            && l.get(EPOCH_LABEL).and_then(|e| e.parse::<i64>().ok()) == Some(copy.epoch);
        same.then_some(obj)
    }

    /// Deletes `copy`, whose cluster row says it is no longer needed, only if it is still that
    /// copy: the check and the delete are one store transaction.
    pub async fn drop_local(&self, copy: &Unassigned) -> bool {
        let Some(rv) = self.still(copy).await.and_then(|o| o.resource_version()) else {
            return false;
        };
        let store = self.store.clone();
        let (t, n) = (copy.tenant.clone(), copy.name.clone());
        let deleted = tokio::task::spawn_blocking(move || {
            store.delete(
                Key {
                    tenant: &t,
                    group: GROUP,
                    kind: AGENT,
                    name: &n,
                },
                Some(rv),
                CONTROLLER,
            )
        })
        .await;
        matches!(deleted, Ok(Ok(_)))
    }

    /// Uploads `copy` to `url`, presigned for a named snapshot, after stopping it if it still
    /// runs here: the cluster unlinked its agent while this chunk was cut off. Returns what the
    /// router records.
    pub async fn rescue_to(
        &self,
        copy: &Unassigned,
        url: &str,
        grant: Option<&str>,
    ) -> Result<Value, ApiErr> {
        let obj = self.still(copy).await.ok_or_else(|| {
            ApiErr::new(
                axum::http::StatusCode::CONFLICT,
                "fenced",
                format!("agent {} is no longer that copy", copy.name),
            )
        })?;
        let uid = obj.metadata.uid.unwrap_or_default();
        if self.get_live(&uid).is_some() {
            self.suspend(&uid, "running elsewhere").await;
        }
        self.snapshot_to(&copy.tenant, &copy.name, url, true, grant)
            .await
    }

    /// Suspends every running agent but those in `keep` (tenant, name): this chunk has been cut
    /// off long enough for the cluster to wake them elsewhere, and two copies must not both run.
    /// Their files stay, and memory too where the runtime checkpoints it. Returns the agents
    /// it suspended.
    pub async fn suspend_except(
        &self,
        reason: &str,
        keep: &[(String, String)],
    ) -> Vec<(String, String)> {
        let lives: Vec<Arc<Live>> = self
            .live
            .lock()
            .map(|l| {
                l.values()
                    .filter(|a| !keep.iter().any(|(t, n)| *t == a.tenant && *n == a.name))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        futures_util::future::join_all(lives.iter().map(|l| self.suspend(&l.uid, reason))).await;
        lives
            .iter()
            .map(|l| (l.tenant.clone(), l.name.clone()))
            .collect()
    }

    /// Starts agent `name` again after a cut-off suspended it, if it still wants to run.
    pub async fn resume_local(&self, tenant: &str, name: &str) {
        if let Err(e) = self.live(tenant, name).await {
            tracing::warn!(agent = %name, error = %e.1.message, "could not resume an agent after the cut-off");
        }
    }

    /// Records in the agent's journal that it woke from a lost chunk's backup taken at
    /// `taken_ms` (Unix milliseconds).
    pub async fn note_backup_restore(
        &self,
        tenant: &str,
        name: &str,
        snapshot: &str,
        taken_ms: i64,
    ) {
        let Ok((_, uid)) = self.agent_named(tenant, name).await else {
            return;
        };
        let taken = chrono::DateTime::from_timestamp_millis(taken_ms);
        let age = taken.map(|t| (chrono::Utc::now() - t).num_seconds().max(0));
        self.journal
            .append(
                tenant,
                name,
                &uid,
                "restored_from_backup",
                CONTROLLER,
                json!({"snapshot": snapshot, "taken_at": taken, "age_seconds": age}),
            )
            .await;
    }

    /// How often agent `l`'s files are backed up: its class's `durability.backupEvery`, else the
    /// daemon's default. `None`: never.
    async fn backup_every(&self, l: &Live) -> Option<Duration> {
        let class = match self.get(&l.tenant, AGENT, &l.name).await {
            Ok(Some(a)) => a.spec["class"].as_str().unwrap_or("default").to_owned(),
            _ => return None,
        };
        let spec = self
            .get(&l.tenant, "AgentClass", &class)
            .await
            .ok()
            .flatten()
            .and_then(|c| serde_json::from_value::<AgentClassSpec>(c.spec).ok());
        let every = match spec.and_then(|s| s.durability).and_then(|d| d.backup_every) {
            Some(s) => super::parse_duration(&s),
            None => self.cfg.default_backup_every,
        };
        every.filter(|d| !d.is_zero() && *d != Duration::MAX)
    }

    /// One round of backups: every running agent whose interval has passed is scanned, and its
    /// files uploaded if they changed since its last backup. No agent is paused, so a backup is
    /// a fuzzy copy: files read one after another while the agent runs, not a point in time.
    pub async fn backup_pass(&self) {
        let Some(sink) = self.cfg.snapshot_sink.clone() else {
            return;
        };
        let lives: Vec<Arc<Live>> = self
            .live
            .lock()
            .map(|l| l.values().cloned().collect())
            .unwrap_or_default();
        let now = Instant::now();
        let mut due = Vec::new();
        let mut oldest = Duration::ZERO;
        for l in &lives {
            let Some(every) = self.backup_every(l).await else {
                continue;
            };
            let Ok(mut all) = self.backups.by_uid.lock() else {
                return;
            };
            let st = all.entry(l.uid.clone()).or_insert(BackupState {
                fingerprint: None,
                confirmed: now,
                last_try: None,
                busy: false,
            });
            oldest = oldest.max(now - st.confirmed);
            let wait = every + jitter(&l.uid, every);
            if st.busy || st.last_try.is_some_and(|t| now - t < wait) {
                continue;
            }
            st.busy = true;
            st.last_try = Some(now);
            due.push(l.clone());
        }
        if let Ok(mut all) = self.backups.by_uid.lock() {
            all.retain(|uid, _| lives.iter().any(|l| l.uid == *uid));
        }
        crate::metrics::get().backup_age.set(oldest.as_secs_f64());
        futures_util::future::join_all(due.iter().map(|l| self.back_up(l, sink.as_ref()))).await;
    }

    async fn back_up(&self, l: &Live, sink: &dyn super::SnapshotSink) {
        // Its sequence is fixed before anything is read, so a suspend after this always ranks
        // above it.
        let taken_ms = chrono::Utc::now().timestamp_millis();
        let (epoch, cluster_uid) = self.placement_of(&l.tenant, &l.name).await;
        let workspace = self.workspace_dir(&l.tenant, &l.uid);
        let layer = Some(self.layer_dir(&l.tenant, &l.uid)).filter(|p| p.is_dir());
        let roots: Vec<PathBuf> = std::iter::once(workspace.clone())
            .chain(layer.clone())
            .collect();
        // Taken before packing: a file changed while it is read shows at the next round.
        let print = tokio::task::spawn_blocking(move || fingerprint(&roots))
            .await
            .ok();
        let last = self
            .backups
            .by_uid
            .lock()
            .ok()
            .and_then(|a| a.get(&l.uid).and_then(|s| s.fingerprint));
        let result = if print.is_some() && print == last {
            "unchanged"
        } else if self.get_live(&l.uid).is_none() {
            // Suspended meanwhile: its suspend snapshot is the copy.
            "skipped"
        } else {
            let outcome = sink
                .backup(
                    SuspendedAgent {
                        tenant: l.tenant.clone(),
                        name: l.name.clone(),
                        uid: l.uid.clone(),
                        epoch,
                        cluster_uid,
                        workspace,
                        checkpoint: None,
                        layer,
                    },
                    taken_ms,
                )
                .await;
            match outcome {
                BackupOutcome::Recorded => "uploaded",
                BackupOutcome::Skipped => "skipped",
                BackupOutcome::Failed(e) => {
                    tracing::warn!(agent = %l.name, error = %e, "backup failed");
                    "failed"
                }
            }
        };
        if let Ok(mut all) = self.backups.by_uid.lock()
            && let Some(st) = all.get_mut(&l.uid)
        {
            st.busy = false;
            if matches!(result, "uploaded" | "unchanged") {
                st.fingerprint = print;
                st.confirmed = Instant::now();
            }
        }
        crate::metrics::get()
            .backups
            .get_or_create(&crate::metrics::ResultLabel {
                result: result.into(),
            })
            .inc();
    }
}

// Change times are what catch a rewrite of the same size; Windows has none.
#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn a_fingerprint_changes_with_any_file_and_only_then() {
        let dir = tempfile::tempdir().unwrap();
        let root = vec![dir.path().to_path_buf()];
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("sub/a"), "one").unwrap();
        let first = fingerprint(&root);
        assert_eq!(first, fingerprint(&root), "nothing changed");
        std::fs::write(dir.path().join("sub/a"), "two").unwrap();
        let rewritten = fingerprint(&root);
        assert_ne!(first, rewritten, "same size, rewritten");
        std::fs::write(dir.path().join("b"), "").unwrap();
        assert_ne!(rewritten, fingerprint(&root), "a new empty file");
        std::fs::remove_file(dir.path().join("b")).unwrap();
        std::fs::remove_dir_all(dir.path().join("sub")).unwrap();
        assert_ne!(rewritten, fingerprint(&root), "removed");
    }
}
