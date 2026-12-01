//! A chunk's client for its router's chunk-facing API: leases and snapshot records, as its
//! pool. It is all a chunk holds of the cluster: no database or object-storage credentials.

use crate::{Assignment, ChunkRegistration, Renew, SnapshotFence, StoreError};
use basera_core::cluster;
use serde_json::{Value, json};
use std::time::Duration;

#[derive(Clone)]
pub struct RouterClient {
    base: String,
    pool: String,
    secret: String,
    http: reqwest::Client,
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
}

impl RouterClient {
    /// `base` like `http://basera-router:7878`.
    pub fn new(base: &str, pool: &str, secret: &str) -> Result<Self, StoreError> {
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
            })),
            Err(StoreError::Conflict(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Gives up on upload `f`, so the agent stops waiting for it.
    pub async fn abandon(&self, f: &SnapshotFence) -> Result<bool, StoreError> {
        let v = self.post("/cluster/v1/snapshots/abandon", json!(f)).await?;
        Ok(v["abandoned"].as_bool().unwrap_or(false))
    }

    /// Records uploaded snapshot `f`; false when it no longer counts (and the router deleted it).
    pub async fn record(&self, f: &SnapshotFence) -> Result<bool, StoreError> {
        let v = self.post("/cluster/v1/snapshots/record", json!(f)).await?;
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
                       "capacity": reg.capacity, "warm": reg.warm, "ttlSeconds": ttl.as_secs().max(1)}),
            )
            .await?;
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
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }
}
