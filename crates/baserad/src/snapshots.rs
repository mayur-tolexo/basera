//! A chunk's snapshot uploader: after every suspend, the agent's workspace and checkpoint go to
//! object storage through a URL its router presigns for exactly that snapshot, and the router
//! records it if it still counts. The suspend never waits for any of it. Backups of running
//! agents' files (RFC-0009) go the same way and are recorded as not current.

use basera_cluster::{RouterClient, SnapshotFence};
use basera_server::agents::{BackupOutcome, SnapshotSink, SuspendedAgent};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Uploads at once: packing and uploading are disk and network heavy.
const PARALLEL: usize = 2;
/// Attempts before an upload is given up (about half an hour with the backoff).
const ATTEMPTS: u32 = 40;
/// A backup is retried briefly: the next round takes a fresh one anyway.
const BACKUP_ATTEMPTS: u32 = 3;
/// Backups pack and upload one at a time, on permits of their own, so they never delay a
/// suspend's upload.
const BACKUP_PARALLEL: usize = 1;

/// Uploads not yet finished, in this process: a stopping chunk waits for them.
static IN_FLIGHT: AtomicUsize = AtomicUsize::new(0);

/// Waits up to `timeout` for every started upload to finish, so the snapshots a stopping chunk
/// just took reach object storage before it exits.
pub async fn drain(timeout: Duration) {
    let started = Instant::now();
    while IN_FLIGHT.load(Ordering::SeqCst) > 0 {
        if started.elapsed() >= timeout {
            tracing::warn!(
                uploads = IN_FLIGHT.load(Ordering::SeqCst),
                "stopping with snapshot uploads unfinished"
            );
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Counts an upload in flight while it lives.
struct Flight;

impl Flight {
    fn start() -> Self {
        IN_FLIGHT.fetch_add(1, Ordering::SeqCst);
        Flight
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        IN_FLIGHT.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone)]
pub struct Uploader(Arc<Inner>);

/// Told (tenant, name) whenever an agent's snapshot or backup is recorded.
pub type OnRecorded = Arc<dyn Fn(&str, &str) + Send + Sync>;

#[derive(Default)]
struct Hook(Mutex<Option<OnRecorded>>);

impl std::fmt::Debug for Hook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hook")
    }
}

#[derive(Debug)]
struct Inner {
    router: RouterClient,
    http: reqwest::Client,
    exports: PathBuf,
    /// Encrypts each snapshot for its agent before it leaves the node.
    keys: Option<basera_snapshot::Keyring>,
    backoff: Duration,
    permits: tokio::sync::Semaphore,
    backup_permits: tokio::sync::Semaphore,
    /// The newest snapshot sequence per agent: an older upload stops retrying.
    latest: Mutex<HashMap<(String, String), i64>>,
    recorded: Hook,
}

/// A suspend's snapshot, which a move waits for, or a running agent's backup, which nothing
/// waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Suspend,
    Backup,
}

/// How an attempt ended.
enum Done {
    Recorded,
    /// The cluster no longer gives this agent to this chunk, or a newer snapshot won.
    Dropped,
}

/// Why an attempt failed.
enum Failed {
    /// May pass on a retry: the router or object storage is briefly unreachable.
    Retry(String),
    /// Never will: no snapshot store, or a snapshot object storage refuses.
    Permanent(String),
}

fn store_failure(e: basera_cluster::StoreError) -> Failed {
    match e {
        basera_cluster::StoreError::Other(m) => Failed::Permanent(m),
        e => Failed::Retry(e.to_string()),
    }
}

impl Uploader {
    /// Leftovers in `exports` from before a restart are never uploaded: they are removed.
    /// Snapshots are encrypted with `keys`; `None` uploads them in the clear.
    pub fn new(
        router: RouterClient,
        exports: PathBuf,
        keys: Option<basera_snapshot::Keyring>,
    ) -> Self {
        let _ = std::fs::remove_dir_all(&exports);
        Self(Arc::new(Inner {
            router,
            http: basera_snapshot::presigned::client(),
            exports,
            keys,
            backoff: Duration::from_secs(1),
            permits: tokio::sync::Semaphore::new(PARALLEL),
            backup_permits: tokio::sync::Semaphore::new(BACKUP_PARALLEL),
            latest: Mutex::default(),
            recorded: Hook::default(),
        }))
    }

    /// Calls `on` with each agent whose snapshot or backup is recorded from now on.
    pub fn on_recorded(&self, on: OnRecorded) {
        if let Ok(mut h) = self.0.recorded.0.lock() {
            *h = Some(on);
        }
    }

    /// The first retry delay; it doubles up to a minute.
    pub fn with_backoff(self, backoff: Duration) -> Self {
        match Arc::try_unwrap(self.0) {
            Ok(mut inner) => {
                inner.backoff = backoff;
                Self(Arc::new(inner))
            }
            Err(shared) => Self(shared),
        }
    }

    fn is_latest(&self, key: &(String, String), seq: i64) -> bool {
        self.0
            .latest
            .lock()
            .map(|m| m.get(key) == Some(&seq))
            .unwrap_or(false)
    }

    /// A sequence newer than any before for this agent, even if the clock steps back.
    fn next_seq(&self, key: &(String, String)) -> i64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or_default();
        let Ok(mut m) = self.0.latest.lock() else {
            return now;
        };
        let seq = m.get(key).map_or(now, |last| now.max(last + 1));
        m.insert(key.clone(), seq);
        seq
    }
}

impl SnapshotSink for Uploader {
    fn suspended(&self, a: SuspendedAgent) {
        let Some((fence, key)) = self.fence(&a, None) else {
            return;
        };
        let up = self.clone();
        let flight = Flight::start();
        tokio::spawn(async move {
            up.upload(a, fence, key, Kind::Suspend).await;
            drop(flight);
        });
    }

    fn warm_source(
        &self,
        tenant: &str,
        class: &str,
    ) -> futures_util::future::BoxFuture<
        'static,
        Result<Option<basera_server::agents::WarmUrl>, String>,
    > {
        let (up, tenant, class) = (self.clone(), tenant.to_owned(), class.to_owned());
        Box::pin(async move {
            let w =
                up.0.router
                    .warm_url(&tenant, &class)
                    .await
                    .map_err(|e| e.to_string())?;
            Ok(w.map(|w| basera_server::agents::WarmUrl {
                url: w.url,
                snapshot: w.snapshot,
                sealed_for: w.sealed_for,
            }))
        })
    }

    fn upload_frames(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        epoch: i64,
        frames: Vec<(String, std::path::PathBuf)>,
    ) -> futures_util::future::BoxFuture<'static, Result<(), String>> {
        let up = self.clone();
        let (tenant, name, uid) = (tenant.to_owned(), name.to_owned(), uid.to_owned());
        Box::pin(async move {
            let ids: Vec<String> = frames.iter().map(|(id, _)| id.clone()).collect();
            let Some(urls) =
                up.0.router
                    .recording_urls(&tenant, &name, &uid, epoch, &ids)
                    .await
                    .map_err(|e| e.to_string())?
            else {
                return Err("the router no longer places this agent here".into());
            };
            for (id, file) in frames {
                let Some(url) = urls.get(&id) else {
                    continue;
                };
                let url = basera_snapshot::presigned::resolve(up.0.router.base(), url);
                basera_snapshot::presigned::put_file(&up.0.http, &url, &file)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            Ok(())
        })
    }

    fn backup(
        &self,
        a: SuspendedAgent,
        taken_ms: i64,
    ) -> futures_util::future::BoxFuture<'static, BackupOutcome> {
        let up = self.clone();
        Box::pin(async move {
            let Some((fence, key)) = up.fence(&a, Some(taken_ms)) else {
                return BackupOutcome::Skipped;
            };
            let _flight = Flight::start();
            up.upload(a, fence, key, Kind::Backup).await
        })
    }
}

impl Uploader {
    /// The fence for a new snapshot of `a`; `None` for an agent no router placed, which has no
    /// cluster to keep its snapshots. A backup is ranked at `taken_ms`, and none is taken while
    /// a snapshot from then or later is still uploading: that one holds more.
    fn fence(
        &self,
        a: &SuspendedAgent,
        taken_ms: Option<i64>,
    ) -> Option<(SnapshotFence, (String, String))> {
        let (epoch, uid) = (a.epoch?, a.cluster_uid.clone()?);
        let key = (a.tenant.clone(), a.name.clone());
        let seq = match taken_ms {
            Some(t) => {
                let mut m = self.0.latest.lock().ok()?;
                if m.get(&key).is_some_and(|last| *last >= t) {
                    return None;
                }
                m.insert(key.clone(), t);
                t
            }
            None => self.next_seq(&key),
        };
        let fence = SnapshotFence {
            tenant: a.tenant.clone(),
            name: a.name.clone(),
            uid,
            epoch,
            seq,
        };
        Some((fence, key))
    }

    async fn upload(
        &self,
        a: SuspendedAgent,
        f: SnapshotFence,
        key: (String, String),
        kind: Kind,
    ) -> BackupOutcome {
        let permits = match kind {
            Kind::Suspend => &self.0.permits,
            Kind::Backup => &self.0.backup_permits,
        };
        // Claim the snapshot before packing: from now on a move waits for it.
        let claimed = match kind {
            Kind::Suspend => self.0.router.upload_url(&f).await,
            Kind::Backup => self.0.router.backup_url(&f).await,
        };
        match claimed {
            Ok(Some(_)) => {}
            Ok(None) => {
                self.forget(&key, f.seq);
                return BackupOutcome::Skipped;
            }
            Err(e) => match store_failure(e) {
                Failed::Permanent(why) => {
                    tracing::info!(agent = %a.name, reason = %why, "snapshot not kept");
                    self.forget(&key, f.seq);
                    // Routers without a snapshot store keep no copies at all: nothing failed.
                    if why.contains("no_snapshot_store") {
                        return BackupOutcome::Skipped;
                    }
                    return BackupOutcome::Failed(why);
                }
                // Claimed again by the first attempt that reaches the router.
                Failed::Retry(_) => {}
            },
        }
        let tar = self.0.exports.join(format!("{}-{}.tar", a.uid, f.seq));
        let packed = {
            let Ok(_permit) = permits.acquire().await else {
                return BackupOutcome::Failed("uploader closed".into());
            };
            let (ws, ck, layer, out) = (
                a.workspace.clone(),
                a.checkpoint.clone(),
                a.layer.clone(),
                tar.clone(),
            );
            // Bound to the cluster uid, which every chunk the agent moves to opens it as.
            let (keys, bound_to) = (self.0.keys.clone(), format!("{}/{}", f.tenant, f.uid));
            tokio::task::spawn_blocking(move || {
                if let Some(parent) = out.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let mut parts = vec![("workspace", ws.as_path())];
                if let Some(ck) = &ck {
                    parts.push(("checkpoint", ck.as_path()));
                }
                if let Some(l) = &layer {
                    parts.push((basera_snapshot::LAYER, l.as_path()));
                }
                let seal = keys.as_ref().map(|k| (k, bound_to.as_str()));
                // A running agent's files change as they are read: one that shrinks fails this
                // backup, and the next round tries again.
                match kind {
                    Kind::Suspend => basera_snapshot::pack_sealed(&parts, &out, seal),
                    Kind::Backup => basera_snapshot::pack_sealed_live(&parts, &out, seal),
                }
                .map_err(std::io::Error::other)
            })
            .await
        };
        let mut give_up = None;
        let mut outcome = BackupOutcome::Skipped;
        if !matches!(packed, Ok(Ok(_))) {
            give_up = Some(format!("could not pack: {packed:?}"));
        } else {
            let mut delay = self.0.backoff;
            let mut attempt = 0;
            let attempts = match kind {
                Kind::Suspend => ATTEMPTS,
                Kind::Backup => BACKUP_ATTEMPTS,
            };
            while self.is_latest(&key, f.seq) {
                attempt += 1;
                // The permit is held for one attempt only, so a stuck upload never blocks others.
                let result = match permits.acquire().await {
                    Ok(_permit) => self.try_once(&f, &tar, kind).await,
                    Err(_) => return BackupOutcome::Failed("uploader closed".into()),
                };
                match result {
                    Ok(Done::Recorded) => {
                        outcome = BackupOutcome::Recorded;
                        let on = self.0.recorded.0.lock().ok().and_then(|h| h.clone());
                        if let Some(on) = on {
                            on(&f.tenant, &f.name);
                        }
                        break;
                    }
                    Ok(Done::Dropped) => {
                        tracing::info!(agent = %a.name, "snapshot no longer needed");
                        break;
                    }
                    Err(Failed::Permanent(why)) => {
                        give_up = Some(why);
                        break;
                    }
                    Err(Failed::Retry(why)) if attempt >= attempts => {
                        give_up = Some(why);
                        break;
                    }
                    Err(Failed::Retry(why)) => {
                        tracing::warn!(agent = %a.name, error = %why, retry_in = ?delay, "snapshot upload failed");
                        tokio::time::sleep(delay).await;
                        delay = (delay * 2).min(Duration::from_secs(60));
                    }
                }
            }
        }
        let _ = std::fs::remove_file(&tar);
        if let Some(why) = give_up {
            // Stop the cluster waiting for it, or the agent could never move again. A backup
            // claimed nothing.
            if kind == Kind::Suspend {
                tracing::error!(agent = %a.name, error = %why, "gave up on a snapshot; the agent can move only with an older one");
                if let Err(e) = self.0.router.abandon(&f).await {
                    tracing::warn!(agent = %a.name, error = %e, "could not give the snapshot up");
                }
            }
            outcome = BackupOutcome::Failed(why);
        }
        self.forget(&key, f.seq);
        outcome
    }

    fn forget(&self, key: &(String, String), seq: i64) {
        if let Ok(mut m) = self.0.latest.lock()
            && m.get(key) == Some(&seq)
        {
            m.remove(key);
        }
    }

    async fn try_once(&self, f: &SnapshotFence, tar: &Path, kind: Kind) -> Result<Done, Failed> {
        let up = match kind {
            Kind::Suspend => self.0.router.upload_url(f).await,
            Kind::Backup => self.0.router.backup_url(f).await,
        };
        let Some(up) = up.map_err(store_failure)? else {
            return Ok(Done::Dropped);
        };
        let url = basera_snapshot::presigned::resolve(self.0.router.base(), &up.url);
        match basera_snapshot::presigned::put_file(&self.0.http, &url, tar).await {
            Ok(()) => {}
            Err(basera_snapshot::SnapshotError::Refused(why)) => {
                return Err(Failed::Permanent(why));
            }
            Err(e) => return Err(Failed::Retry(e.to_string())),
        }
        let recorded = match kind {
            Kind::Suspend => self.0.router.record(f).await,
            Kind::Backup => self.0.router.record_backup(f).await,
        };
        match recorded.map_err(store_failure)? {
            true => Ok(Done::Recorded),
            false => Ok(Done::Dropped),
        }
    }
}
