//! A single daemon's storage housekeeping: a durable snapshot of every suspended agent in a
//! snapshot store, restored when its local files are gone, and a janitor that reclaims what
//! crashes, deletes and old images leave on disk.

use super::{AGENT, AgentManager, CONTROLLER};
use crate::error::ApiErr;
use axum::http::StatusCode;
use basera_api::GROUP;
use basera_core::Phase;
use basera_snapshot::{Keyring, SnapshotError, SnapshotKey, SnapshotRef, SnapshotStore};
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

/// Attempts at one upload before it is given up; the delay doubles from `UPLOAD_BACKOFF`.
const UPLOAD_ATTEMPTS: u32 = 6;
const UPLOAD_BACKOFF: Duration = Duration::from_secs(1);

/// The one object holding an agent's snapshot: overwritten whole on every suspend, so the store
/// only ever has the latest.
pub fn snapshot_key(tenant: &str, uid: &str) -> SnapshotKey {
    SnapshotKey {
        tenant: tenant.to_owned(),
        name: uid.to_owned(),
        epoch: 0,
        seq: 0,
        named: None,
    }
}

/// The part of a snapshot that holds its record, and the record's file in it.
const RECORD_PART: &str = "basera";
const MANIFEST_FILE: &str = "manifest.json";
/// A record is a few objects; anything bigger is not one we wrote.
const MANIFEST_MAX: u64 = 4 << 20;

/// What a snapshot carries besides files, so a daemon that lost its database can recreate the
/// agent: the Agent object (uid included), its class and its tenant's policy as they were.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct Record {
    /// 1 kept env values in `agent`; from 2 they are only ever in `env_sealed`.
    pub version: u32,
    pub agent: basera_api::Object,
    pub class: Option<basera_api::Object>,
    pub policy: Option<basera_api::Object>,
    /// The agent's env values by name, sealed with `[snapshots] secret_key_file`; absent
    /// without a key, so the store never holds them in the clear.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_sealed: Option<String>,
}

/// What a sealed record is bound to: its agent.
pub(super) fn sealed_for(tenant: &str, uid: &str) -> String {
    format!("{tenant}/{uid}")
}

/// Upload bookkeeping, per agent uid.
#[derive(Default)]
pub(super) struct Snapshots {
    /// Bumped whenever the agent starts: a pack taken while it ran is torn and is dropped.
    runs: Mutex<HashMap<String, u64>>,
    /// One upload per agent at a time, oldest first.
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// The newest suspend's ticket: an older upload still queued is skipped.
    latest: Mutex<HashMap<String, u64>>,
    /// Deleted agents: an upload that finishes after the delete removes its object again.
    deleted: Mutex<HashSet<String>>,
    tickets: AtomicU64,
}

impl Snapshots {
    fn runs(&self, uid: &str) -> u64 {
        self.runs
            .lock()
            .map(|r| r.get(uid).copied().unwrap_or(0))
            .unwrap_or(0)
    }

    fn is_latest(&self, uid: &str, ticket: u64) -> bool {
        self.latest
            .lock()
            .map(|l| l.get(uid) == Some(&ticket))
            .unwrap_or(false)
    }

    fn in_flight(&self, uid: &str) -> bool {
        self.latest
            .lock()
            .map(|l| l.contains_key(uid))
            .unwrap_or(true)
    }

    fn deleted(&self, uid: &str) -> bool {
        self.deleted.lock().map(|d| d.contains(uid)).unwrap_or(true)
    }
}

/// What a snapshot fetch on start found.
pub(super) enum Fetched {
    /// The workspace (and checkpoint, if the snapshot had one) are back.
    Restored,
    /// The store has no snapshot for the agent.
    Missing,
}

/// One janitor pass's limits.
#[derive(Debug, Clone)]
pub struct JanitorConfig {
    /// The image cache is trimmed to this, least recently used first.
    pub image_cache_max_bytes: u64,
    /// Images used, and checkpoints written, more recently than this are left alone.
    pub grace: Duration,
    /// Also delete snapshots in the store whose agent no longer exists.
    pub prune_snapshots: bool,
    /// Report what would go and remove nothing.
    pub dry_run: bool,
}

/// What a pass removed (or, in a dry run, would have), by kind: `orphan`, `checkpoint`,
/// `image`, `snapshot`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JanitorReport {
    pub by_kind: BTreeMap<&'static str, (u64, u64)>,
}

impl JanitorReport {
    fn add(&mut self, kind: &'static str, items: u64, bytes: u64) {
        let e = self.by_kind.entry(kind).or_default();
        e.0 += items;
        e.1 += bytes;
    }

    pub fn removed(&self, kind: &str) -> u64 {
        self.by_kind.get(kind).map_or(0, |e| e.0)
    }

    pub fn bytes(&self, kind: &str) -> u64 {
        self.by_kind.get(kind).map_or(0, |e| e.1)
    }
}

/// What the janitor needs to know about an agent.
struct Known {
    phase: Phase,
    image: Option<String>,
}

pub(super) fn size_of(path: &Path) -> u64 {
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => basera_image::tree_bytes(path),
        Ok(m) => m.len(),
        Err(_) => 0,
    }
}

fn remove(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => basera_image::remove_tree(path),
        Ok(_) => std::fs::remove_file(path),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// `<root>/<tenant>/<uid>` directories, as (uid, path).
fn per_tenant(root: &Path) -> Vec<(String, PathBuf)> {
    let mut out = Vec::new();
    let Ok(tenants) = std::fs::read_dir(root) else {
        return out;
    };
    for t in tenants.flatten() {
        let Ok(agents) = std::fs::read_dir(t.path()) else {
            continue;
        };
        for a in agents.flatten() {
            out.push((a.file_name().to_string_lossy().into_owned(), a.path()));
        }
    }
    out
}

/// Packs `record`, the workspace, a checkpoint and a root agent's layer into the snapshot tar
/// `out`, encrypted when `seal` gives keys and the agent it is for; returns its size.
pub(super) async fn pack_with_record(
    record: Vec<u8>,
    workspace: PathBuf,
    checkpoint: Option<PathBuf>,
    layer: PathBuf,
    out: PathBuf,
    seal: Option<(Keyring, String)>,
) -> Result<std::io::Result<u64>, tokio::task::JoinError> {
    let record_dir = out.with_extension("record");
    let rec_dir = record_dir.clone();
    let packed = tokio::task::spawn_blocking(move || {
        if let Some(parent) = out.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::create_dir_all(&rec_dir)?;
        std::fs::write(rec_dir.join(MANIFEST_FILE), record)?;
        // The record first, so a reader stops at the front of the tar.
        let mut parts = vec![
            (RECORD_PART, rec_dir.as_path()),
            ("workspace", workspace.as_path()),
        ];
        if let Some(c) = &checkpoint {
            parts.push(("checkpoint", c.as_path()));
        }
        // Absent for agents without root: the packer skips a missing part.
        parts.push((basera_snapshot::LAYER, layer.as_path()));
        // An I/O error keeps its kind, so a full disk can be told apart.
        let seal = seal.as_ref().map(|(k, b)| (k, b.as_str()));
        let packed = basera_snapshot::pack_sealed(&parts, &out, seal).map_err(|e| match e {
            SnapshotError::Io(io) => io,
            other => std::io::Error::other(other),
        });
        let _ = std::fs::remove_dir_all(&rec_dir);
        packed
    })
    .await;
    let _ = std::fs::remove_dir_all(&record_dir);
    packed
}

fn older_than(path: &Path, grace: Duration) -> bool {
    std::fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| SystemTime::now().duration_since(t).ok())
        .is_some_and(|age| age >= grace)
}

impl AgentManager {
    fn snapshot_store(&self) -> Option<Arc<dyn SnapshotStore>> {
        self.cfg.snapshots.clone()
    }

    /// The agent a snapshot of `agent` is encrypted for: on a chunk its cluster uid, the same on
    /// every chunk it moves to; elsewhere its own uid, as its labels are the tenant's to set.
    pub(super) fn snapshot_binding(&self, tenant: &str, agent: &basera_api::Object) -> String {
        let own = agent.metadata.uid.as_deref().unwrap_or_default();
        let uid = match &self.cfg.router {
            Some(_) => agent
                .metadata
                .labels
                .get(super::UID_LABEL)
                .map_or(own, String::as_str),
            None => own,
        };
        sealed_for(tenant, uid)
    }

    /// What `pack_with_record` encrypts with, for agent `bound_to`.
    pub(super) fn seal_for(&self, bound_to: String) -> Option<(Keyring, String)> {
        self.cfg.snapshot_keys.clone().map(|k| (k, bound_to))
    }

    /// Called as an agent starts, before its sandbox runs.
    pub(super) fn note_start(&self, uid: &str) {
        if let Ok(mut r) = self.snaps.runs.lock() {
            *r.entry(uid.to_owned()).or_default() += 1;
        }
    }

    /// Keeps a durable copy of a just-suspended agent, in the background.
    pub(super) fn save_snapshot(&self, tenant: &str, name: &str, uid: &str) {
        let (Some(store), Some(me)) = (self.snapshot_store(), self.me.upgrade()) else {
            return;
        };
        let ticket = self.snaps.tickets.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut l) = self.snaps.latest.lock() {
            l.insert(uid.to_owned(), ticket);
        }
        let (tenant, name, uid) = (tenant.to_owned(), name.to_owned(), uid.to_owned());
        tokio::spawn(async move {
            me.upload(store, &tenant, &name, &uid, ticket).await;
            if let Ok(mut l) = me.snaps.latest.lock()
                && l.get(&uid) == Some(&ticket)
            {
                l.remove(&uid);
            }
        });
    }

    /// The record of agent `name`, as JSON; an error when the agent is gone or was replaced.
    pub(super) async fn record(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
    ) -> Result<Vec<u8>, ApiErr> {
        let mut agent = self
            .get(tenant, AGENT, name)
            .await?
            .filter(|a| a.metadata.uid.as_deref() == Some(uid))
            .ok_or_else(|| ApiErr::not_found(format!("agent {name}")))?;
        let class_name = agent.spec["class"].as_str().unwrap_or("default").to_owned();
        let values: BTreeMap<&str, &str> = agent.spec["env"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|e| Some((e["name"].as_str()?, e["value"].as_str()?)))
            .collect();
        let env_sealed = match &self.cfg.snapshot_secret {
            Some(key) if !values.is_empty() => Some(
                key.seal(
                    &serde_json::to_vec(&values).map_err(ApiErr::internal)?,
                    &sealed_for(tenant, uid),
                )
                .map_err(ApiErr::internal)?,
            ),
            _ => None,
        };
        basera_api::secrets::redact_spec(AGENT, &mut agent.spec);
        let record = Record {
            version: 2,
            class: self.get(tenant, "AgentClass", &class_name).await?,
            policy: self.get(tenant, "Policy", "default").await?,
            agent,
            env_sealed,
        };
        serde_json::to_vec_pretty(&record).map_err(ApiErr::internal)
    }

    async fn upload(
        &self,
        store: Arc<dyn SnapshotStore>,
        tenant: &str,
        name: &str,
        uid: &str,
        ticket: u64,
    ) {
        let lock = match self.snaps.locks.lock() {
            Ok(mut l) => l.entry(uid.to_owned()).or_default().clone(),
            Err(_) => return,
        };
        let _held = lock.lock().await;
        let skipped = || {
            crate::metrics::get()
                .snapshot_uploads
                .get_or_create(&crate::metrics::OutcomeLabel {
                    outcome: "skipped".into(),
                })
                .inc();
        };
        // A newer suspend uploads its own; a running or deleted agent needs none.
        if !self.snaps.is_latest(uid, ticket)
            || self.snaps.deleted(uid)
            || self.get_live(uid).is_some()
        {
            return skipped();
        }
        let runs = self.snaps.runs(uid);
        let tar = self
            .cfg
            .state_dir
            .join("exports")
            .join(format!("{uid}-{ticket}.tar"));
        let workspace = self.workspace_dir(tenant, uid);
        let checkpoint = self.checkpoint_dir(tenant, uid);
        let record = match self.record(tenant, name, uid).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(agent = %name, error = %e.1.message, "could not read the agent's record; its snapshot waits for the next suspend");
                return skipped();
            }
        };
        let checkpoint = checkpoint.is_dir().then_some(checkpoint);
        let layer = self.layer_dir(tenant, uid);
        let seal = self.seal_for(sealed_for(tenant, uid));
        let packed =
            pack_with_record(record, workspace, checkpoint, layer, tar.clone(), seal).await;
        let result = match packed {
            Ok(Ok(_)) if self.snaps.runs(uid) != runs || self.get_live(uid).is_some() => {
                // It ran while being packed: the copy may be torn. Its next suspend saves again.
                let _ = std::fs::remove_file(&tar);
                return skipped();
            }
            Ok(Ok(bytes)) => self
                .put_with_retries(store.as_ref(), tenant, uid, &tar)
                .await
                .map(|r| (r, bytes)),
            Ok(Err(e)) => Err(format!("could not pack: {e}")),
            Err(e) => Err(format!("could not pack: {e}")),
        };
        let _ = std::fs::remove_file(&tar);
        let outcome = match result {
            Ok((r, bytes)) => {
                if self.snaps.deleted(uid) {
                    let _ = store.delete(&r).await;
                    return skipped();
                }
                self.journal
                    .append(
                        tenant,
                        name,
                        uid,
                        "snapshot_saved",
                        CONTROLLER,
                        json!({"ref": r.0, "bytes": bytes}),
                    )
                    .await;
                "saved"
            }
            Err(e) => {
                tracing::warn!(agent = %name, error = %e, "could not save the snapshot");
                self.journal
                    .append(
                        tenant,
                        name,
                        uid,
                        "snapshot_failed",
                        CONTROLLER,
                        json!({"error": e}),
                    )
                    .await;
                "failed"
            }
        };
        crate::metrics::get()
            .snapshot_uploads
            .get_or_create(&crate::metrics::OutcomeLabel {
                outcome: outcome.into(),
            })
            .inc();
    }

    async fn put_with_retries(
        &self,
        store: &dyn SnapshotStore,
        tenant: &str,
        uid: &str,
        tar: &Path,
    ) -> Result<SnapshotRef, String> {
        let key = snapshot_key(tenant, uid);
        let mut delay = UPLOAD_BACKOFF;
        let mut attempt = 1;
        loop {
            match store.put(&key, tar).await {
                Ok(r) => return Ok(r),
                Err(SnapshotError::Refused(why)) => return Err(why),
                Err(e) if attempt >= UPLOAD_ATTEMPTS => return Err(e.to_string()),
                Err(e) => {
                    tracing::warn!(error = %e, retry_in = ?delay, "snapshot upload failed");
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(60));
                    attempt += 1;
                }
            }
        }
    }

    /// Brings a suspended agent's files back from the store when they are gone from this node.
    pub(super) async fn fetch_snapshot(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
    ) -> Result<Fetched, ApiErr> {
        let Some(store) = self.snapshot_store() else {
            return Ok(Fetched::Missing);
        };
        let imports = self.cfg.state_dir.join("imports");
        std::fs::create_dir_all(&imports).map_err(ApiErr::internal)?;
        let tar = imports.join(format!("{uid}.tar"));
        let unpacked = imports.join(uid);
        let got = store
            .get(&store.ref_for(&snapshot_key(tenant, uid)), &tar)
            .await;
        let result = match got {
            Ok(()) => {
                self.install(tenant, uid, &tar, &unpacked, &sealed_for(tenant, uid))
                    .await
            }
            Err(SnapshotError::NotFound(_)) => {
                self.journal
                    .append(
                        tenant,
                        name,
                        uid,
                        "snapshot_missing",
                        CONTROLLER,
                        json!({"message": "its files were gone and the store had no snapshot; starting fresh"}),
                    )
                    .await;
                return Ok(Fetched::Missing);
            }
            Err(e) => Err(ApiErr::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "snapshot_unavailable",
                format!("the agent's files are gone and its snapshot could not be read: {e}"),
            )),
        };
        let _ = std::fs::remove_file(&tar);
        let _ = std::fs::remove_dir_all(&unpacked);
        result?;
        self.journal
            .append(
                tenant,
                name,
                uid,
                "snapshot_restored",
                CONTROLLER,
                json!({"from": store.ref_for(&snapshot_key(tenant, uid)).0}),
            )
            .await;
        Ok(Fetched::Restored)
    }

    /// The agent was deleted: its snapshot goes too.
    pub(super) fn forget_snapshot(&self, tenant: &str, uid: &str) {
        let Some(store) = self.snapshot_store() else {
            return;
        };
        if let Ok(mut d) = self.snaps.deleted.lock() {
            d.insert(uid.to_owned());
        }
        let r = store.ref_for(&snapshot_key(tenant, uid));
        tokio::spawn(async move {
            if let Err(e) = store.delete(&r).await {
                tracing::warn!(snapshot = %r.0, error = %e, "could not delete a deleted agent's snapshot; the janitor's prune will retry");
            }
        });
    }

    async fn known_agents(&self) -> Option<(HashMap<String, Known>, Vec<String>)> {
        let store = self.store.clone();
        let (agents, classes) = tokio::task::spawn_blocking(move || {
            Ok::<_, basera_store::StoreError>((
                store.list_kind(GROUP, AGENT)?,
                store.list_kind(GROUP, "AgentClass")?,
            ))
        })
        .await
        .ok()?
        .ok()?;
        let mut known = HashMap::new();
        for a in agents {
            let Some(uid) = a.metadata.uid.clone() else {
                continue;
            };
            known.insert(
                uid,
                Known {
                    phase: serde_json::from_value(a.status["phase"].clone())
                        .unwrap_or(Phase::Created),
                    image: a.spec["image"].as_str().map(str::to_owned),
                },
            );
        }
        let class_images = classes
            .iter()
            .filter_map(|c| c.spec["image"].as_str().map(str::to_owned))
            .collect();
        Some((known, class_images))
    }

    /// One janitor pass. Every removal re-checks, against a fresh read of the agents, that the
    /// files belong to no agent (or to a running one that no longer needs them).
    pub async fn janitor_pass(&self, cfg: &JanitorConfig) -> JanitorReport {
        let mut report = JanitorReport::default();
        let Some((known, class_images)) = self.known_agents().await else {
            tracing::warn!("janitor: could not read the agents; skipping this pass");
            return report;
        };
        let root = &self.cfg.state_dir;
        // Files of agents that no longer exist. Disk images first: a workspace is only removed
        // once nothing is mounted on it.
        let mut orphans: Vec<(String, PathBuf)> = per_tenant(&root.join("disks"))
            .into_iter()
            .filter_map(|(file, path)| {
                // `<uid>.ext4` and a root agent's `<uid>.root.ext4`, with `.mnt` beside either
                // where a crash interrupted moving files in.
                let stem = file
                    .strip_suffix(".ext4")
                    .or_else(|| file.strip_suffix(".mnt"))?;
                let uid = stem.strip_suffix(".root").unwrap_or(stem);
                (!known.contains_key(uid) && !self.warm.holds(uid)).then(|| (uid.to_owned(), path))
            })
            .collect();
        for dir in ["workspaces", "checkpoints", "overlays"] {
            orphans.extend(
                per_tenant(&root.join(dir))
                    .into_iter()
                    .filter(|(uid, _)| !known.contains_key(uid) && !self.warm.holds(uid)),
            );
        }
        if let Ok(socks) = std::fs::read_dir(root.join("egress")) {
            for s in socks.flatten() {
                let path = s.path();
                if let Some(uid) = path
                    .extension()
                    .filter(|x| *x == "sock")
                    .and(path.file_stem())
                    .map(|u| u.to_string_lossy().into_owned())
                    && !known.contains_key(&uid)
                    && !self.warm.holds(&uid)
                {
                    orphans.push((uid, path));
                }
            }
        }
        // Checkpoints a running agent no longer needs: restore removes its own, so these are
        // leftovers. The grace keeps one a suspend is writing right now.
        let stale: Vec<(String, PathBuf)> = per_tenant(&root.join("checkpoints"))
            .into_iter()
            .filter(|(uid, path)| {
                known
                    .get(uid)
                    .is_some_and(|k| matches!(k.phase, Phase::Running | Phase::Frozen))
                    && self.get_live(uid).is_some()
                    && older_than(path, cfg.grace)
            })
            .collect();
        if !orphans.is_empty() || !stale.is_empty() {
            // Read again: nothing created meanwhile may go.
            let Some((fresh, _)) = self.known_agents().await else {
                return report;
            };
            for (uid, path) in orphans {
                if fresh.contains_key(&uid)
                    || self.get_live(&uid).is_some()
                    || self.warm.holds(&uid)
                {
                    continue;
                }
                #[cfg(target_os = "linux")]
                if !cfg.dry_run {
                    self.unmount_disk(&uid, &path);
                }
                self.reclaim(&mut report, "orphan", &path, cfg.dry_run);
            }
            for (uid, path) in stale {
                let running = fresh
                    .get(&uid)
                    .is_some_and(|k| matches!(k.phase, Phase::Running | Phase::Frozen));
                if running && self.get_live(&uid).is_some() && older_than(&path, cfg.grace) {
                    self.reclaim(&mut report, "checkpoint", &path, cfg.dry_run);
                }
            }
        }
        // The image cache, sparing images any agent or class names, the root image and prefetched ones.
        let prefetched = self
            .prefetched
            .lock()
            .map(|p| p.clone())
            .unwrap_or_default();
        let keep: HashSet<String> = known
            .values()
            .filter_map(|k| k.image.as_deref())
            .chain(class_images.iter().map(String::as_str))
            .chain(self.cfg.root_image.as_deref())
            .chain(prefetched.iter().map(String::as_str))
            .filter_map(|r| self.images.digest_of(r))
            .collect();
        if let Some(me) = self.me.upgrade() {
            let (max, grace, dry) = (cfg.image_cache_max_bytes, cfg.grace, cfg.dry_run);
            match tokio::task::spawn_blocking(move || me.images.evict(max, &keep, grace, dry)).await
            {
                Ok(Ok(e)) => report.add("image", e.images as u64, e.bytes),
                Ok(Err(e)) => tracing::warn!(error = %e, "janitor: could not trim the image cache"),
                Err(e) => tracing::warn!(error = %e, "janitor: image trim panicked"),
            }
        }
        if cfg.prune_snapshots {
            self.prune_snapshots(&mut report, cfg.dry_run).await;
        }
        // Recorded frames whose day has passed; agents deleted since keep theirs until then.
        if !cfg.dry_run {
            let recordings = root.join("recordings");
            let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
            if let Ok((days, bytes)) =
                tokio::task::spawn_blocking(move || super::recording::expire(&recordings, &today))
                    .await
            {
                report.add("recording", days, bytes);
            }
        }
        let m = crate::metrics::get();
        for (kind, (items, bytes)) in &report.by_kind {
            if cfg.dry_run || *items == 0 {
                continue;
            }
            let l = crate::metrics::KindLabel {
                kind: (*kind).into(),
            };
            m.janitor_removed.get_or_create(&l).inc_by(*items);
            m.janitor_bytes.get_or_create(&l).inc_by(*bytes);
        }
        if report.by_kind.values().any(|(n, _)| *n > 0) {
            tracing::info!(dry_run = cfg.dry_run, report = ?report.by_kind, "janitor pass");
        }
        report
    }

    /// Detaches a gone agent's disk before its files go: whatever is mounted on `path` (a
    /// workspace, or an interrupted move), and for its image, the workspace it backs.
    #[cfg(target_os = "linux")]
    fn unmount_disk(&self, uid: &str, path: &Path) {
        super::disk::unmount(path);
        if path.extension().is_some_and(|x| x == "ext4")
            && let Some(tenant) = path.parent().and_then(Path::file_name)
        {
            let tenant = tenant.to_string_lossy();
            if path.to_string_lossy().ends_with(super::ROOT_IMAGE_SUFFIX) {
                super::disk::unmount(&self.overlay_dir(&tenant, uid));
            } else {
                super::disk::unmount(&self.workspace_dir(&tenant, uid));
            }
        }
    }

    fn reclaim(&self, report: &mut JanitorReport, kind: &'static str, path: &Path, dry_run: bool) {
        let bytes = size_of(path);
        if !dry_run && let Err(e) = remove(path) {
            tracing::warn!(path = %path.display(), error = %e, "janitor: could not remove");
            return;
        }
        tracing::debug!(path = %path.display(), kind, dry_run, "janitor");
        report.add(kind, 1, bytes);
    }

    async fn prune_snapshots(&self, report: &mut JanitorReport, dry_run: bool) {
        let Some(store) = self.snapshot_store() else {
            return;
        };
        let mut refs = Vec::new();
        for prefix in ["tenants/", basera_snapshot::NAMED_PREFIX] {
            match store.list(prefix).await {
                Ok(Some(r)) => refs.extend(r),
                Ok(None) => {
                    tracing::info!(
                        "janitor: this snapshot store can't list; not pruning snapshots"
                    );
                    return;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "janitor: could not list snapshots");
                    return;
                }
            }
        }
        let Some((known, _)) = self.known_agents().await else {
            return;
        };
        for r in refs {
            // `.../tenants/<tenant>/<uid>/0-0.tar` or `.../named/<tenant>/<uid>/<name>.tar`: the
            // uid is the second to last segment.
            let mut parts = r.0.rsplit('/');
            let (Some(_file), Some(uid)) = (parts.next(), parts.next()) else {
                continue;
            };
            if known.contains_key(uid) || self.snaps.in_flight(uid) {
                continue;
            }
            if !dry_run && let Err(e) = store.delete(&r).await {
                tracing::warn!(snapshot = %r.0, error = %e, "janitor: could not delete a snapshot");
                continue;
            }
            report.add("snapshot", 1, 0);
        }
    }
}

/// Which agents to recreate from the store, and whether only to report.
#[derive(Debug, Default, serde::Deserialize)]
pub struct RestoreRequest {
    #[serde(default)]
    pub all: bool,
    /// `NAME` (the caller's tenant) or `TENANT/NAME`.
    #[serde(default)]
    pub agents: Vec<String>,
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Debug, Default, serde::Serialize)]
pub struct RestoreReport {
    pub dry_run: bool,
    /// `TENANT/NAME` of each agent recreated (or that would be, on a dry run).
    pub restored: Vec<String>,
    /// Classes and policies recreated for them, as `TENANT/Kind/NAME`.
    pub objects: Vec<String>,
    pub skipped: Vec<Skipped>,
    /// Agents restored without something, such as env values the record could not supply.
    pub warnings: Vec<Warning>,
}

#[derive(Debug, serde::Serialize)]
pub struct Warning {
    pub agent: String,
    pub message: String,
}

#[derive(Debug, serde::Serialize)]
pub struct Skipped {
    pub agent: String,
    pub reason: String,
}

/// `(tenant, uid)` of a single daemon's snapshot object, from its ref.
fn tenant_and_uid(r: &SnapshotRef) -> Option<(String, String)> {
    let mut back = r.0.rsplit('/');
    let file = back.next()?;
    let uid = back.next()?;
    let tenant = back.next()?;
    (file == "0-0.tar" && back.next()?.ends_with("tenants"))
        .then(|| (tenant.to_owned(), uid.to_owned()))
}

impl AgentManager {
    /// Recreates agents from their snapshots' records, as Suspended, so each wakes from its
    /// snapshot on its next call. An agent that exists is never touched; nor is a class or policy.
    pub async fn restore_from_snapshots(
        &self,
        req: RestoreRequest,
        caller: Option<&str>,
        principal: &str,
    ) -> Result<RestoreReport, ApiErr> {
        let store = self.snapshot_store().ok_or_else(|| {
            ApiErr::new(
                StatusCode::CONFLICT,
                "no_snapshots",
                "this daemon keeps no snapshots ([snapshots] is not configured)",
            )
        })?;
        if !req.all && req.agents.is_empty() {
            return Err(ApiErr::invalid("name agents, or ask for all", vec![]));
        }
        let mut wanted: Vec<(String, String)> = Vec::new();
        for a in &req.agents {
            match a.split_once('/') {
                Some((t, n)) => wanted.push((t.to_owned(), n.to_owned())),
                None => match caller {
                    Some(t) => wanted.push((t.to_owned(), a.clone())),
                    None => {
                        return Err(ApiErr::invalid(
                            format!("{a}: name it as TENANT/NAME"),
                            vec![],
                        ));
                    }
                },
            }
        }
        let refs = store
            .list("tenants/")
            .await
            .map_err(snap_err)?
            .ok_or_else(|| {
                ApiErr::new(
                    StatusCode::CONFLICT,
                    "cannot_list",
                    "this snapshot store can't list its snapshots",
                )
            })?;
        let imports = self.cfg.state_dir.join("imports");
        std::fs::create_dir_all(&imports).map_err(ApiErr::internal)?;
        let mut report = RestoreReport {
            dry_run: req.dry_run,
            ..Default::default()
        };
        let mut found: HashSet<(String, String)> = HashSet::new();
        for r in refs {
            let Some((tenant, uid)) = tenant_and_uid(&r) else {
                continue;
            };
            if !req.all && !wanted.iter().any(|(t, _)| *t == tenant) {
                continue;
            }
            let tar = imports.join(format!("restore-{uid}.tar"));
            let record = match store.get(&r, &tar).await {
                Ok(()) => {
                    let t = tar.clone();
                    let (keys, bound_to) =
                        (self.cfg.snapshot_keys.clone(), sealed_for(&tenant, &uid));
                    blocking_io(move || {
                        basera_snapshot::read_file_sealed(
                            &t,
                            &format!("{RECORD_PART}/{MANIFEST_FILE}"),
                            MANIFEST_MAX,
                            keys.as_ref().map(|k| (k, bound_to.as_str())),
                        )
                    })
                    .await
                }
                Err(e) => Err(e.to_string()),
            };
            let _ = std::fs::remove_file(&tar);
            let record: Record = match record {
                Ok(Some(bytes)) => match serde_json::from_slice(&bytes) {
                    Ok(rec) => rec,
                    Err(e) => {
                        report
                            .skipped
                            .push(skip(&tenant, &uid, format!("unreadable record: {e}")));
                        continue;
                    }
                },
                Ok(None) => {
                    report.skipped.push(skip(
                        &tenant,
                        &uid,
                        "its snapshot carries no record (saved before records were kept)".into(),
                    ));
                    continue;
                }
                Err(e) => {
                    report
                        .skipped
                        .push(skip(&tenant, &uid, format!("could not read it: {e}")));
                    continue;
                }
            };
            let name = record.agent.metadata.name.clone();
            if record.agent.metadata.uid.as_deref() != Some(uid.as_str())
                || record.agent.metadata.tenant.as_deref().unwrap_or("") != tenant
            {
                report
                    .skipped
                    .push(skip(&tenant, &uid, "its record names another agent".into()));
                continue;
            }
            if !req.all && !wanted.iter().any(|(t, n)| *t == tenant && *n == name) {
                continue;
            }
            found.insert((tenant.clone(), name.clone()));
            let label = format!("{tenant}/{name}");
            if self.get(&tenant, AGENT, &name).await?.is_some() {
                report.skipped.push(Skipped {
                    agent: label,
                    reason: "an agent by that name already exists; left as it is".into(),
                });
                continue;
            }
            let mut agent = record.agent;
            if let Some(message) =
                self.unseal_env(&mut agent, record.env_sealed.as_deref(), &tenant, &uid)
            {
                report.warnings.push(Warning {
                    agent: label.clone(),
                    message,
                });
            }
            if req.dry_run {
                report.restored.push(label);
                continue;
            }
            for obj in [&record.class, &record.policy].into_iter().flatten() {
                if self.recreate(&tenant, obj, principal).await? {
                    report
                        .objects
                        .push(format!("{tenant}/{}/{}", obj.kind, obj.metadata.name));
                }
            }
            let ckpt = self.checkpoint_dir(&tenant, &uid);
            agent.status = json!({
                "phase": Phase::Suspended,
                "snapshot": ckpt.exists().then(|| ckpt.to_string_lossy().into_owned()),
                "message": "recreated from its snapshot",
            });
            if !self.recreate(&tenant, &agent, principal).await? {
                report.skipped.push(Skipped {
                    agent: label,
                    reason: "an agent by that name was created meanwhile; left as it is".into(),
                });
                continue;
            }
            self.journal
                .append(
                    &tenant,
                    &name,
                    &uid,
                    "restored_from_snapshot",
                    CONTROLLER,
                    json!({"from": r.0}),
                )
                .await;
            report.restored.push(label);
        }
        for (t, n) in wanted {
            if !found.contains(&(t.clone(), n.clone())) {
                report.skipped.push(Skipped {
                    agent: format!("{t}/{n}"),
                    reason: "no snapshot of it in the store".into(),
                });
            }
        }
        report.restored.sort();
        Ok(report)
    }

    /// Puts the sealed env values back into `agent`; says why when some can't come back. The
    /// agent is restored either way: a start runs without the variables that have no value.
    fn unseal_env(
        &self,
        agent: &mut basera_api::Object,
        sealed: Option<&str>,
        tenant: &str,
        uid: &str,
    ) -> Option<String> {
        let env = agent.spec.get_mut("env").and_then(|e| e.as_array_mut())?;
        if env.iter().all(|e| e.get("value").is_some()) {
            return None;
        }
        let Some(sealed) = sealed else {
            return Some("env values not stored; re-apply them".into());
        };
        let Some(key) = &self.cfg.snapshot_secret else {
            return Some(
                "env values are encrypted and this daemon has no [snapshots] secret_key_file; \
                 set it to the key they were saved with, or re-apply them"
                    .into(),
            );
        };
        let values: BTreeMap<String, String> = match key
            .open(sealed, &sealed_for(tenant, uid))
            .and_then(|p| serde_json::from_slice(&p).map_err(|e| e.to_string()))
        {
            Ok(v) => v,
            Err(e) => {
                return Some(format!(
                    "env values could not be decrypted ({e}); re-apply them"
                ));
            }
        };
        let mut missing = Vec::new();
        for e in env.iter_mut() {
            let Some(o) = e.as_object_mut() else { continue };
            if o.contains_key("value") {
                continue;
            }
            let name = o.get("name").and_then(|n| n.as_str()).unwrap_or_default();
            match values.get(name) {
                Some(v) => {
                    o.insert("value".into(), json!(v));
                }
                None => missing.push(name.to_owned()),
            }
        }
        (!missing.is_empty()).then(|| {
            format!(
                "env values not stored for {}; re-apply them",
                missing.join(", ")
            )
        })
    }

    /// Writes `obj` under `tenant` exactly as recorded, unless something has its key.
    async fn recreate(
        &self,
        tenant: &str,
        obj: &basera_api::Object,
        principal: &str,
    ) -> Result<bool, ApiErr> {
        let (store, t, o, p) = (
            self.store.clone(),
            tenant.to_owned(),
            obj.clone(),
            principal.to_owned(),
        );
        tokio::task::spawn_blocking(move || {
            store.restore(
                basera_store::Key {
                    tenant: &t,
                    group: GROUP,
                    kind: &o.kind,
                    name: &o.metadata.name,
                },
                &o,
                &p,
            )
        })
        .await
        .map_err(ApiErr::internal)?
        .map_err(ApiErr::from)
    }
}

fn skip(tenant: &str, uid: &str, reason: String) -> Skipped {
    Skipped {
        agent: format!("{tenant}/(uid {uid})"),
        reason,
    }
}

fn snap_err(e: SnapshotError) -> ApiErr {
    ApiErr::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "snapshot_store_unavailable",
        e.to_string(),
    )
}

async fn blocking_io<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, SnapshotError> + Send + 'static,
) -> Result<T, String> {
    match tokio::task::spawn_blocking(f).await {
        Ok(r) => r.map_err(|e| e.to_string()),
        Err(e) => Err(e.to_string()),
    }
}
