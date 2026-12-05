//! A chunk's snapshot uploader: after every suspend, the agent's workspace and checkpoint go to
//! object storage through a URL its router presigns for exactly that snapshot, and the router
//! records it if it still counts. The suspend never waits for any of it.

use basera_cluster::{RouterClient, SnapshotFence};
use basera_server::agents::{SnapshotSink, SuspendedAgent};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Uploads at once: packing and uploading are disk and network heavy.
const PARALLEL: usize = 2;
/// Attempts before an upload is given up (about half an hour with the backoff).
const ATTEMPTS: u32 = 40;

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

#[derive(Debug)]
struct Inner {
    router: RouterClient,
    http: reqwest::Client,
    exports: PathBuf,
    /// Encrypts each snapshot for its agent before it leaves the node.
    keys: Option<basera_snapshot::Keyring>,
    backoff: Duration,
    permits: tokio::sync::Semaphore,
    /// The newest snapshot sequence per agent: an older upload stops retrying.
    latest: Mutex<HashMap<(String, String), i64>>,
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
            latest: Mutex::default(),
        }))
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
        // Only agents a router placed have a cluster to keep their snapshots.
        let (Some(epoch), Some(uid)) = (a.epoch, a.cluster_uid.clone()) else {
            return;
        };
        let key = (a.tenant.clone(), a.name.clone());
        let seq = self.next_seq(&key);
        let fence = SnapshotFence {
            tenant: a.tenant.clone(),
            name: a.name.clone(),
            uid,
            epoch,
            seq,
        };
        let up = self.clone();
        let flight = Flight::start();
        tokio::spawn(async move {
            up.upload(a, fence, key).await;
            drop(flight);
        });
    }
}

impl Uploader {
    async fn upload(&self, a: SuspendedAgent, f: SnapshotFence, key: (String, String)) {
        // Claim the snapshot before packing: from now on a move waits for it.
        match self.0.router.upload_url(&f).await {
            Ok(Some(_)) => {}
            Ok(None) => return self.forget(&key, f.seq),
            Err(e) => match store_failure(e) {
                Failed::Permanent(why) => {
                    tracing::info!(agent = %a.name, reason = %why, "snapshot not kept");
                    return self.forget(&key, f.seq);
                }
                // Claimed again by the first attempt that reaches the router.
                Failed::Retry(_) => {}
            },
        }
        let tar = self.0.exports.join(format!("{}-{}.tar", a.uid, f.seq));
        let packed = {
            let Ok(_permit) = self.0.permits.acquire().await else {
                return;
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
                basera_snapshot::pack_sealed(&parts, &out, seal).map_err(std::io::Error::other)
            })
            .await
        };
        let mut give_up = None;
        if !matches!(packed, Ok(Ok(_))) {
            give_up = Some(format!("could not pack: {packed:?}"));
        } else {
            let mut delay = self.0.backoff;
            let mut attempt = 0;
            while self.is_latest(&key, f.seq) {
                attempt += 1;
                // The permit is held for one attempt only, so a stuck upload never blocks others.
                let result = match self.0.permits.acquire().await {
                    Ok(_permit) => self.try_once(&f, &tar).await,
                    Err(_) => return,
                };
                match result {
                    Ok(Done::Recorded) => break,
                    Ok(Done::Dropped) => {
                        tracing::info!(agent = %a.name, "snapshot no longer needed");
                        break;
                    }
                    Err(Failed::Permanent(why)) => {
                        give_up = Some(why);
                        break;
                    }
                    Err(Failed::Retry(why)) if attempt >= ATTEMPTS => {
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
            tracing::error!(agent = %a.name, error = %why, "gave up on a snapshot; the agent can move only with an older one");
            // Stop the cluster waiting for it, or the agent could never move again.
            if let Err(e) = self.0.router.abandon(&f).await {
                tracing::warn!(agent = %a.name, error = %e, "could not give the snapshot up");
            }
        }
        self.forget(&key, f.seq);
    }

    fn forget(&self, key: &(String, String), seq: i64) {
        if let Ok(mut m) = self.0.latest.lock()
            && m.get(key) == Some(&seq)
        {
            m.remove(key);
        }
    }

    async fn try_once(&self, f: &SnapshotFence, tar: &Path) -> Result<Done, Failed> {
        let Some(up) = self.0.router.upload_url(f).await.map_err(store_failure)? else {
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
        match self.0.router.record(f).await.map_err(store_failure)? {
            true => Ok(Done::Recorded),
            false => Ok(Done::Dropped),
        }
    }
}
