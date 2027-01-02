//! A chunk's client for its router's chunk-facing API: leases and snapshot records, as its
//! pool. It is all a chunk holds of the cluster: no database or object-storage credentials.

use crate::{
    Assignment, ChunkRegistration, LocalCopy, Renew, RescueClaim, SnapshotFence, StoreError,
    Verdict,
};
use basera_core::cluster;
use serde_json::{Value, json};
use std::time::Duration;

#[derive(Clone)]
pub struct RouterClient {
    base: String,
    pool: String,
    secret: String,
    http: reqwest::Client,
    /// From the last lease answer: when this chunk's agents may be woken elsewhere.
    give_up: std::sync::Arc<std::sync::Mutex<Option<Duration>>>,
    /// From the last lease answer: this chunk's share of each class's warm slots.
    warm_shares: std::sync::Arc<std::sync::Mutex<Option<serde_json::Value>>>,
}

impl std::fmt::Debug for RouterClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RouterClient")
            .field("base", &self.base)
            .field("pool", &self.pool)
            .finish_non_exhaustive()
    }
}

/// Where to upload one snapshot, and the reference it will have.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadUrl {
    pub url: String,
    pub snapshot: String,
    /// A grant to upload in parts instead; routers before it, and some stores, give none.
    pub multipart: Option<String>,
}

/// Where a class's warm slots are restored from: a download URL, which save of the snapshot it
/// is, and the source agent's uid when the snapshot is sealed for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WarmUrl {
    pub url: String,
    pub snapshot: String,
    pub sealed_for: Option<String>,
}

impl RouterClient {
    /// `base` like `http://basera-router:7878`.
    pub fn new(base: &str, pool: &str, secret: &str) -> Result<Self, StoreError> {
        // ring has no post-quantum key exchange yet; moving providers is a change of its own.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(10))
            .tcp_keepalive(Duration::from_secs(5))
            .build()
            .map_err(|e| StoreError::Other(e.to_string()))?;
        Ok(Self {
            base: base.trim_end_matches('/').to_owned(),
            pool: pool.to_owned(),
            secret: secret.trim().to_owned(),
            http,
            give_up: Default::default(),
            warm_shares: Default::default(),
        })
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    async fn post(&self, path: &str, body: Value) -> Result<Value, StoreError> {
        let resp = self
            .http
            .post(format!("{}{path}", self.base))
            .header(cluster::POOL, &self.pool)
            .header(cluster::SECRET, &self.secret)
            .json(&body)
            .send()
            .await
            .map_err(|e| StoreError::Unavailable(format!("router: {e}")))?;
        let status = resp.status();
        let v: Value = resp.json().await.unwrap_or_default();
        let code = v["code"].as_str().unwrap_or("").to_owned();
        let msg = || {
            format!(
                "router {path}: {status} {code}: {}",
                v["message"].as_str().unwrap_or("")
            )
        };
        match status.as_u16() {
            200..=299 => Ok(v),
            409 => Err(StoreError::Conflict(msg())),
            // The routers keep no snapshots: retrying won't change that.
            503 if code == "no_snapshot_store" => Err(StoreError::Other(msg())),
            400..=499 => Err(StoreError::Other(msg())),
            _ => Err(StoreError::Unavailable(msg())),
        }
    }

    /// A URL for uploading snapshot `f`; `None` when the cluster no longer gives this agent, at
    /// this uid and epoch, to this pool.
    pub async fn upload_url(&self, f: &SnapshotFence) -> Result<Option<UploadUrl>, StoreError> {
        match self.post("/cluster/v1/snapshots/upload", json!(f)).await {
            Ok(v) => Ok(Some(UploadUrl {
                url: v["url"].as_str().unwrap_or_default().to_owned(),
                snapshot: v["ref"].as_str().unwrap_or_default().to_owned(),
                multipart: v["multipart"].as_str().map(str::to_owned),
            })),
            Err(StoreError::Conflict(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Upload URLs for recorded frames of agent `name`, by frame id; `None` when this pool no
    /// longer holds it at that uid and epoch.
    pub async fn recording_urls(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        epoch: i64,
        frames: &[String],
    ) -> Result<Option<std::collections::BTreeMap<String, String>>, StoreError> {
        let body =
            json!({"tenant": tenant, "name": name, "uid": uid, "epoch": epoch, "frames": frames});
        match self.post("/cluster/v1/recordings/upload", body).await {
            Ok(v) => Ok(Some(
                v["urls"]
                    .as_object()
                    .map(|m| {
                        m.iter()
                            .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned())))
                            .collect()
                    })
                    .unwrap_or_default(),
            )),
            Err(StoreError::Conflict(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// A download of the snapshot class `class` in `tenant` keeps its warm slots from; `None`
    /// when the class names none.
    pub async fn warm_url(&self, tenant: &str, class: &str) -> Result<Option<WarmUrl>, StoreError> {
        let v = self
            .post(
                "/cluster/v1/snapshots/warm",
                json!({"tenant": tenant, "class": class}),
            )
            .await?;
        if v["url"].is_null() {
            return Ok(None);
        }
        Ok(Some(WarmUrl {
            url: v["url"].as_str().unwrap_or_default().to_owned(),
            snapshot: v["version"].as_str().unwrap_or_default().to_owned(),
            sealed_for: v["sealed_for"].as_str().map(str::to_owned),
        }))
    }

    /// Stopping, hands the agent on to wake elsewhere from snapshot `f`; false when the cluster
    /// doesn't take `f` as its final state here.
    pub async fn release(&self, f: &SnapshotFence) -> Result<bool, StoreError> {
        let v = self.post("/cluster/v1/snapshots/release", json!(f)).await?;
        Ok(v["released"].as_bool().unwrap_or(false))
    }

    /// Gives up on upload `f`, so the agent stops waiting for it.
    pub async fn abandon(&self, f: &SnapshotFence) -> Result<bool, StoreError> {
        let v = self.post("/cluster/v1/snapshots/abandon", json!(f)).await?;
        Ok(v["abandoned"].as_bool().unwrap_or(false))
    }

    /// Records uploaded snapshot `f`, saying whether the agent is `asleep` since; false when it
    /// no longer counts (and the router deleted it).
    pub async fn record(&self, f: &SnapshotFence, asleep: bool) -> Result<bool, StoreError> {
        let mut body = json!(f);
        body["asleep"] = json!(asleep);
        let v = self.post("/cluster/v1/snapshots/record", body).await?;
        Ok(v["recorded"].as_bool().unwrap_or(false))
    }

    /// A URL for backup `f` of a running agent, claiming nothing; `None` when the cluster no
    /// longer gives this agent, at this uid and epoch, to this pool.
    pub async fn backup_url(&self, f: &SnapshotFence) -> Result<Option<UploadUrl>, StoreError> {
        match self.post("/cluster/v1/backups/upload", json!(f)).await {
            Ok(v) => Ok(Some(UploadUrl {
                url: v["url"].as_str().unwrap_or_default().to_owned(),
                snapshot: v["ref"].as_str().unwrap_or_default().to_owned(),
                multipart: v["multipart"].as_str().map(str::to_owned),
            })),
            Err(StoreError::Conflict(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Records uploaded backup `f` of a running agent: its durable copy, not its latest state.
    /// False when it no longer counts. A router older than backups refuses it (`Other`).
    pub async fn record_backup(&self, f: &SnapshotFence) -> Result<bool, StoreError> {
        let v = self.post("/cluster/v1/backups/record", json!(f)).await?;
        Ok(v["recorded"].as_bool().unwrap_or(false))
    }

    /// What chunk `chunk` does with copies the cluster no longer assigns to it, in order;
    /// `copies` is all of them. A router older than RFC-0009 answers `Other`: keep them all.
    pub async fn verdicts(
        &self,
        chunk: &str,
        copies: &[LocalCopy],
    ) -> Result<Vec<Verdict>, StoreError> {
        let v = self
            .post(
                "/cluster/v1/placements",
                json!({"chunk": chunk, "agents": copies, "complete": true}),
            )
            .await?;
        let got: Vec<Verdict> = serde_json::from_value(v["verdicts"].clone())
            .map_err(|e| StoreError::Other(format!("router verdicts: {e}")))?;
        if got.len() != copies.len() {
            return Err(StoreError::Other("router verdicts: wrong count".into()));
        }
        Ok(got)
    }

    /// Claims a named snapshot for chunk `chunk`'s copy of an agent restored elsewhere; `None`
    /// when it is no longer wanted.
    pub async fn rescue(
        &self,
        chunk: &str,
        copy: &LocalCopy,
    ) -> Result<Option<RescueClaim>, StoreError> {
        let mut body = json!(copy);
        body["chunk"] = json!(chunk);
        match self.post("/cluster/v1/snapshots/rescue", body).await {
            Ok(v) => serde_json::from_value(v)
                .map(Some)
                .map_err(|e| StoreError::Other(format!("router rescue: {e}"))),
            Err(StoreError::Conflict(m)) if m.contains("fenced") => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Records the rescue `claim` as uploaded; false when it no longer counts.
    #[allow(clippy::too_many_arguments)]
    pub async fn rescued(
        &self,
        chunk: &str,
        copy: &LocalCopy,
        claim: &RescueClaim,
        size: i64,
        memory: bool,
        sealed: bool,
    ) -> Result<bool, StoreError> {
        let mut body = json!(copy);
        body["chunk"] = json!(chunk);
        body["snapshot"] = json!(claim.snapshot);
        body["claim"] = json!(claim.claim);
        body["size"] = json!(size);
        body["memory"] = json!(memory);
        body["sealed"] = json!(sealed);
        let v = self.post("/cluster/v1/snapshots/rescued", body).await?;
        Ok(v["recorded"].as_bool().unwrap_or(false))
    }

    /// Ships journal entries for the cluster to keep. `Ok(false)`: the routers don't keep
    /// journals, so there is nothing to ship for now.
    pub async fn ship_journal(&self, entries: &[crate::JournalEntry]) -> Result<bool, StoreError> {
        match self
            .post("/cluster/v1/audit/ship", json!({ "entries": entries }))
            .await
        {
            Ok(_) => Ok(true),
            Err(StoreError::Other(m)) if m.contains("audit_off") => Ok(false),
            Err(e) => Err(e),
        }
    }
}

#[async_trait::async_trait]
impl Renew for RouterClient {
    async fn renew(
        &self,
        reg: &ChunkRegistration,
        ttl: Duration,
    ) -> Result<Vec<Assignment>, StoreError> {
        let v = self
            .post(
                "/cluster/v1/lease",
                json!({"id": reg.id, "endpoint": reg.endpoint, "labels": reg.labels,
                       "capacity": reg.capacity, "warm": reg.warm, "warmWanted": reg.warm_wanted, "ttlSeconds": ttl.as_secs().max(1),
                       "stopping": reg.stopping}),
            )
            .await?;
        // Routers older than RFC-0009 don't say; the chunk then never stops its agents.
        if let (Some(s), Ok(mut g)) = (v["giveUpAfterSeconds"].as_u64(), self.give_up.lock()) {
            *g = Some(Duration::from_secs(s));
        }
        // Older routers never send one, so keeping the last split leaves their chunks whole.
        if let (Some(s), Ok(mut w)) = (
            v.get("warmShares").filter(|s| s.is_object()),
            self.warm_shares.lock(),
        ) {
            *w = Some(s.clone());
        }
        Ok(v["assignments"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|x| {
                        Some(Assignment {
                            tenant: x["tenant"].as_str()?.to_owned(),
                            name: x["name"].as_str()?.to_owned(),
                            uid: x["uid"].as_str().unwrap_or_default().to_owned(),
                            epoch: x["epoch"].as_i64()?,
                            durable: x["durable"].as_bool().unwrap_or(false),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    fn give_up_after(&self) -> Option<Duration> {
        self.give_up.lock().ok().and_then(|g| *g)
    }

    fn warm_shares(&self) -> Option<serde_json::Value> {
        self.warm_shares.lock().ok().and_then(|w| w.clone())
    }
}
