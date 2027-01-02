//! Pool sizing: the controller keeps each scaled pool at `headroom` spare chunks, between its
//! min and max, by asking a scaler for a number of chunks. It removes only chunks with no agents
//! or (with a snapshot store) whose agents all sleep with a current snapshot, which it releases to
//! wake elsewhere; empty ones go first, each drained so nothing lands on it while it goes.

use crate::state::{ChunkView, Router};
use basera_cluster::{PoolScaling, Scaler};
use serde_json::json;
use std::time::Duration;

/// A drain the scaler didn't carry out this long ago is undone.
const UNDRAIN_AFTER: Duration = Duration::from_secs(300);
/// How long a chunk may wait for a node with room before its pool gives it up: longer than a node
/// drain or reboot, or an autoscaler bringing up a node, usually takes.
const UNPLACED_AFTER: Duration = Duration::from_secs(30 * 60);
/// How long a pool that gave chunks up asks for no more than it could place.
const CAPPED_FOR: Duration = Duration::from_secs(3600);

/// A pool's cap after it gave chunks up, and whether a failed pod list was reported. Only the
/// cap is lost with the controller: each pod's wait is read from the pod itself.
#[derive(Debug, Default, Clone)]
pub(crate) struct Unplaced {
    cap: Option<(i32, std::time::Instant)>,
    warned: bool,
}

/// For a pool now at `active` registered chunks, `min` at least, with `unplaceable` pods that
/// waited past [`UNPLACED_AFTER`]: how many to give up now, and the cap on its size. A Pending
/// chunk that never finds a node would otherwise stay, and stall every rollout of the pool.
fn give_up(
    u: &mut Unplaced,
    now: std::time::Instant,
    unplaceable: i32,
    active: i32,
    min: i32,
) -> (i32, Option<i32>) {
    if u.cap.is_some_and(|(_, until)| now >= until) {
        u.cap = None;
    }
    // Below min the pool would only ask for them again.
    if unplaceable <= 0 || active < min {
        return (0, u.cap.map(|c| c.0));
    }
    u.cap = Some((active, now + CAPPED_FOR));
    (unplaceable, Some(active))
}

/// Pods no node took for `after`: Pending, refused by the scheduler since longer ago. None while
/// any pod is leaving, or pods of two ReplicaSets are there: in a rollout a new chunk waits,
/// unschedulable, for the node an old one drains.
fn unplaceable(
    pods: &serde_json::Value,
    now: chrono::DateTime<chrono::Utc>,
    after: Duration,
) -> i32 {
    let Some(items) = pods["items"].as_array() else {
        return 0;
    };
    if items
        .iter()
        .any(|p| !p["metadata"]["deletionTimestamp"].is_null())
    {
        return 0;
    }
    let sets: std::collections::HashSet<&str> = items
        .iter()
        .filter_map(|p| p["metadata"]["labels"]["pod-template-hash"].as_str())
        .collect();
    if sets.len() > 1 {
        return 0;
    }
    let after = chrono::Duration::from_std(after).unwrap_or(chrono::Duration::MAX);
    items
        .iter()
        .filter(|p| p["status"]["phase"] == "Pending")
        .filter(|p| {
            p["status"]["conditions"].as_array().is_some_and(|cs| {
                cs.iter().any(|c| {
                    c["type"] == "PodScheduled"
                        && c["status"] == "False"
                        && c["reason"] == "Unschedulable"
                        && c["lastTransitionTime"]
                            .as_str()
                            .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
                            .is_some_and(|t| now.signed_duration_since(t) >= after)
                })
            })
        })
        .count() as i32
}

/// What a pool should become: this many active chunks, losing these empty ones.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub replicas: i32,
    pub remove: Vec<String>,
}

/// The plan for a pool with `active` live chunks, of which `empty` hold no agents. `None` when
/// it is the right size.
pub fn desired(s: &PoolScaling, active: usize, empty: &[String]) -> Option<Plan> {
    let active = active as i32;
    let spare = empty.len() as i32;
    let target = (active + s.headroom - spare).clamp(s.min_chunks, s.max_chunks);
    if target == active {
        return None;
    }
    let remove = if target < active {
        empty
            .iter()
            .take((active - target).min(spare) as usize)
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    let replicas = if target < active {
        active - remove.len() as i32
    } else {
        target
    };
    (replicas != active).then_some(Plan { replicas, remove })
}

/// A pool's chunks that hold nothing, and those plus chunks whose agents all sleep with a
/// current snapshot (fewest agents first): its headroom, and what a scale-down may remove. A
/// chunk whose disk can't take an agent of `need` is neither, so a pool of such chunks grows.
pub(crate) fn spare_chunks(
    chunks: &[ChunkView],
    held: &std::collections::HashMap<String, i64>,
    releasable: &std::collections::HashMap<String, i64>,
    need: &basera_cluster::Need,
) -> (Vec<String>, Vec<String>) {
    let idle = |c: &&ChunkView| {
        c.reserved.memory_bytes + c.pending.memory_bytes == 0 && crate::place::disk_fits(c, need)
    };
    let mut empty: Vec<String> = chunks
        .iter()
        .filter(|c| held.get(&c.id).copied().unwrap_or(0) == 0)
        .filter(idle)
        .map(|c| c.id.clone())
        .collect();
    empty.sort();
    let mut asleep: Vec<(i64, String)> = chunks
        .iter()
        .filter(idle)
        .filter_map(|c| releasable.get(&c.id).map(|n| (*n, c.id.clone())))
        .collect();
    asleep.sort();
    let spare = empty
        .iter()
        .cloned()
        .chain(asleep.into_iter().map(|(_, id)| id))
        .collect();
    (empty, spare)
}

/// The Deployment's next size: down by the pods removed, or up to `target`. Pods that exist but
/// haven't registered (Pending for want of room) count towards it, so a pool that can't place a
/// chunk doesn't ask for another every pass.
fn next_replicas(current: i32, target: i32, removed: usize) -> i32 {
    if removed > 0 {
        return (current - removed as i32).max(0);
    }
    current.max(target)
}

/// `s` for a query string: a label selector holds `=`, `,` and `!`.
fn query_escape(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn dns_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 253
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
        && !s.starts_with(['-', '.'])
}

/// The Kubernetes API, as the router's service account.
pub struct KubeApi {
    base: String,
    token: Token,
    http: reqwest::Client,
}

/// A fixed token, or the projected one a pod is given, read again on every call because it
/// rotates.
enum Token {
    Fixed(String),
    File(std::path::PathBuf),
}

impl Token {
    fn get(&self) -> Result<String, String> {
        match self {
            Token::Fixed(t) => Ok(t.clone()),
            Token::File(p) => std::fs::read_to_string(p)
                .map(|t| t.trim().to_owned())
                .map_err(|e| format!("service account token: {e}")),
        }
    }
}

impl std::fmt::Debug for KubeApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KubeApi")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

const SA: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

impl KubeApi {
    /// The API server, token and CA a pod is given; `None` outside Kubernetes or without a
    /// mounted service account token.
    pub fn in_cluster() -> Result<Option<Self>, String> {
        let (Ok(host), Ok(port)) = (
            std::env::var("KUBERNETES_SERVICE_HOST"),
            std::env::var("KUBERNETES_SERVICE_PORT"),
        ) else {
            return Ok(None);
        };
        let token = std::path::PathBuf::from(format!("{SA}/token"));
        let Ok(ca) = std::fs::read(format!("{SA}/ca.crt")) else {
            return Ok(None);
        };
        if !token.exists() {
            return Ok(None);
        }
        let host = if host.contains(':') {
            format!("[{host}]")
        } else {
            host
        };
        let mut k = Self::new(&format!("https://{host}:{port}"), "", Some(&ca))?;
        k.token = Token::File(token);
        Ok(Some(k))
    }

    pub fn new(base: &str, token: &str, ca_pem: Option<&[u8]>) -> Result<Self, String> {
        // ring has no post-quantum key exchange yet; moving providers is a change of its own.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut b = reqwest::Client::builder().timeout(Duration::from_secs(10));
        if let Some(pem) = ca_pem {
            b = b.add_root_certificate(
                reqwest::Certificate::from_pem(pem).map_err(|e| e.to_string())?,
            );
        }
        Ok(Self {
            base: base.trim_end_matches('/').to_owned(),
            token: Token::Fixed(token.to_owned()),
            http: b.build().map_err(|e| e.to_string())?,
        })
    }

    async fn get(&self, path: &str) -> Result<serde_json::Value, String> {
        let resp = self
            .http
            .get(format!("{}{path}", self.base))
            .bearer_auth(self.token.get()?)
            .send()
            .await
            .map_err(|e| e.without_url().to_string())?;
        if !resp.status().is_success() {
            return Err(format!("GET {path}: {}", resp.status()));
        }
        resp.json().await.map_err(|e| e.without_url().to_string())
    }

    async fn replicas(&self, path: &str) -> Result<i32, String> {
        self.get(path).await?["spec"]["replicas"]
            .as_i64()
            .map(|n| n as i32)
            .ok_or_else(|| format!("GET {path}: no spec.replicas"))
    }

    /// The Deployment's pods no node has had room for since [`UNPLACED_AFTER`].
    pub async fn unplaceable(&self, namespace: &str, deployment: &str) -> Result<i32, String> {
        if !dns_name(namespace) || !dns_name(deployment) {
            return Err("namespace and deployment must be DNS names".into());
        }
        let scale = self
            .get(&format!(
                "/apis/apps/v1/namespaces/{namespace}/deployments/{deployment}/scale"
            ))
            .await?;
        let Some(selector) = scale["status"]["selector"]
            .as_str()
            .filter(|s| !s.is_empty())
        else {
            return Ok(0);
        };
        let pods = self
            .get(&format!(
                "/api/v1/namespaces/{namespace}/pods?labelSelector={}",
                query_escape(selector)
            ))
            .await?;
        Ok(unplaceable(&pods, chrono::Utc::now(), UNPLACED_AFTER))
    }

    /// Takes `by` pods off the Deployment. Called only outside a rollout, with one ReplicaSet,
    /// which removes unscheduled pods first.
    pub async fn shrink(&self, namespace: &str, deployment: &str, by: i32) -> Result<(), String> {
        if !dns_name(namespace) || !dns_name(deployment) {
            return Err("namespace and deployment must be DNS names".into());
        }
        let path = format!("/apis/apps/v1/namespaces/{namespace}/deployments/{deployment}/scale");
        let current = self.replicas(&path).await?;
        self.patch(&path, json!({"spec": {"replicas": (current - by).max(0)}}))
            .await
    }

    async fn patch(&self, path: &str, body: serde_json::Value) -> Result<(), String> {
        let resp = self
            .http
            .patch(format!("{}{path}", self.base))
            .bearer_auth(self.token.get()?)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/merge-patch+json",
            )
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| e.without_url().to_string())?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(format!("PATCH {path}: {}", resp.status()))
        }
    }

    /// Grows the Deployment to `target` pods, or shrinks it by the `remove` pods, marked cheapest
    /// to delete first so the ReplicaSet takes those (it still takes unready pods before them).
    /// The count is read from the Deployment, not the store, so pods the store doesn't count (not
    /// yet registered, lost but running) are never mistaken for spare. Nothing is scaled if a
    /// pod can't be marked.
    pub async fn scale(
        &self,
        namespace: &str,
        deployment: &str,
        target: i32,
        remove: &[String],
    ) -> Result<(), String> {
        if !dns_name(namespace) || !dns_name(deployment) || !remove.iter().all(|p| dns_name(p)) {
            return Err("namespace, deployment and pod names must be DNS names".into());
        }
        let path = format!("/apis/apps/v1/namespaces/{namespace}/deployments/{deployment}/scale");
        let current = self.replicas(&path).await?;
        for pod in remove {
            self.patch(
                &format!("/api/v1/namespaces/{namespace}/pods/{pod}"),
                json!({"metadata": {"annotations": {"controller.kubernetes.io/pod-deletion-cost": "-1000"}}}),
            )
            .await?;
        }
        self.patch(
            &path,
            json!({"spec": {"replicas": next_replicas(current, target, remove.len())}}),
        )
        .await
    }
}

impl Router {
    /// Carries out `plan` for a pool now at `active` chunks.
    async fn apply(&self, s: &PoolScaling, plan: &Plan, active: i32) -> Result<(), String> {
        let add = (plan.replicas - active).max(0);
        match &s.scaler {
            Scaler::Kubernetes {
                namespace,
                deployment,
            } => {
                let kube = self
                    .config()
                    .kube
                    .as_ref()
                    .ok_or("the router has no Kubernetes service account")?;
                kube.scale(namespace, deployment, plan.replicas, &plan.remove)
                    .await
            }
            Scaler::Webhook { url } => {
                let body = json!({"apiVersion": crate::plugins::PROTOCOL, "kind": "ScaleRequest",
                    "pool": s.pool, "replicas": plan.replicas, "add": add, "remove": plan.remove});
                let bytes = serde_json::to_vec(&body).map_err(|e| e.to_string())?;
                // Signed like event webhooks: a scale request names chunks to delete.
                let id = format!("scale-{}", uuid::Uuid::now_v7());
                let send = crate::events::post_signed(
                    self.http(),
                    url,
                    self.config().scale_secret.as_deref(),
                    &id,
                    "application/json",
                    bytes,
                );
                tokio::time::timeout(Duration::from_secs(10), send)
                    .await
                    .map_err(|_| "scale webhook: timed out".to_owned())?
                    .map_err(|e| format!("scale webhook: {e}"))
            }
        }
    }

    /// Gives up a Kubernetes pool's chunks that found no node for [`UNPLACED_AFTER`]; answers
    /// the cap on its size while one holds.
    async fn unplaced(&self, s: &PoolScaling, active: i32) -> Option<i32> {
        static UNPLACED: std::sync::OnceLock<
            std::sync::Mutex<std::collections::HashMap<String, Unplaced>>,
        > = std::sync::OnceLock::new();
        let Scaler::Kubernetes {
            namespace,
            deployment,
        } = &s.scaler
        else {
            return None;
        };
        let kube = self.config().kube.as_ref()?;
        let listed = kube.unplaceable(namespace, deployment).await;
        let (drop, cap) = {
            let mut all = UNPLACED.get_or_init(Default::default).lock().ok()?;
            let u = all.entry(s.pool.clone()).or_default();
            let n = match listed {
                Ok(n) => {
                    u.warned = false;
                    n
                }
                Err(e) => {
                    // Once: a pool's Role from an older chart can't list pods.
                    if !u.warned {
                        tracing::warn!(pool = %s.pool, error = %e, "can't list the pool's pods: chunks no node can place are kept");
                        u.warned = true;
                    }
                    0
                }
            };
            give_up(u, std::time::Instant::now(), n, active, s.min_chunks)
        };
        if drop > 0 {
            match kube.shrink(namespace, deployment, drop).await {
                Ok(()) => {
                    tracing::warn!(pool = %s.pool, given_up = drop, cap = active, "chunks found no node with room: given up, and the pool stays at what it could place for an hour")
                }
                Err(e) => {
                    tracing::warn!(pool = %s.pool, error = %e, "could not give up chunks that found no node")
                }
            }
        }
        cap
    }

    /// One pass over the scaled pools, by the controller.
    pub(crate) async fn scale_pools(&self) -> Result<(), String> {
        let store = self.store();
        let _ = store.undrain_stale(UNDRAIN_AFTER).await;
        let scalings = store.scalings().await.map_err(|e| e.to_string())?;
        if scalings.is_empty() {
            return Ok(());
        }
        // Fresh: decisions to remove a chunk rest on what it holds now.
        self.refresh_chunks().await.map_err(|e| e.to_string())?;
        let held = store
            .chunk_agent_counts()
            .await
            .map_err(|e| e.to_string())?;
        // Released agents wake from their snapshot: without a store there is none to wake from.
        let releasable = if self.config().snapshots.is_some() {
            store.releasable_chunks().await.map_err(|e| e.to_string())?
        } else {
            Default::default()
        };
        let now = chrono::Utc::now();
        for s in scalings {
            let chunks: Vec<_> = self
                .chunks()
                .into_iter()
                .filter(|c| c.pool == s.pool && c.live(now))
                .collect();
            let (empty, spare) =
                spare_chunks(&chunks, &held, &releasable, &self.config().default_need);
            let mut s = s;
            if let Some(cap) = self.unplaced(&s, chunks.len() as i32).await {
                s.max_chunks = s.max_chunks.min(cap.max(s.min_chunks));
            }
            let Some(mut plan) = desired(&s, chunks.len(), &spare) else {
                continue;
            };
            // Only chunks still empty (or still releasable) under the drain's lock go.
            let mut drained = Vec::new();
            for id in &plan.remove {
                let drain = if empty.contains(id) {
                    store.drain_chunk(id).await
                } else {
                    store.drain_chunk_releasing(id).await
                };
                match drain {
                    Ok(true) => drained.push(id.clone()),
                    Ok(false) => {}
                    Err(e) => tracing::warn!(chunk = %id, error = %e, "could not drain"),
                }
            }
            if !plan.remove.is_empty() {
                plan.replicas = chunks.len() as i32 - drained.len() as i32;
                plan.remove = drained;
                if plan.remove.is_empty() {
                    continue;
                }
            }
            match self.apply(&s, &plan, chunks.len() as i32).await {
                Ok(()) => {
                    tracing::info!(pool = %s.pool, replicas = plan.replicas, removed = plan.remove.len(), "pool scaled")
                }
                Err(e) => {
                    tracing::warn!(pool = %s.pool, error = %e, "could not scale the pool");
                    // Nothing was removed: the drained chunks serve again now.
                    for id in &plan.remove {
                        let _ = store.undrain(id).await;
                    }
                }
            }
            let _ = self.refresh_chunks().await;
        }
        Ok(())
    }
}

/// Parses `--pool-scale <pool>=kubernetes:<namespace>/<deployment>,min=1,max=10,headroom=1` or
/// `<pool>=webhook:<url>,min=..,max=..,headroom=..`.
pub fn parse_scale_flag(s: &str) -> Result<PoolScaling, String> {
    let bad = || {
        format!(
            "--pool-scale {s:?}: use <pool>=kubernetes:<ns>/<deployment>,min=N,max=N,headroom=N"
        )
    };
    let (pool, rest) = s.split_once('=').ok_or_else(bad)?;
    let mut parts = rest.split(',');
    let target = parts.next().ok_or_else(bad)?;
    let scaler = if let Some(t) = target.strip_prefix("kubernetes:") {
        let (namespace, deployment) = t.split_once('/').ok_or_else(bad)?;
        Scaler::Kubernetes {
            namespace: namespace.into(),
            deployment: deployment.into(),
        }
    } else if let Some(u) = target.strip_prefix("webhook:") {
        Scaler::Webhook { url: u.into() }
    } else {
        return Err(bad());
    };
    let (mut min, mut max, mut headroom) = (0, None, 0);
    for kv in parts {
        let (k, v) = kv.split_once('=').ok_or_else(bad)?;
        let n: i32 = v.parse().map_err(|_| bad())?;
        match k {
            "min" => min = n,
            "max" => max = Some(n),
            "headroom" => headroom = n,
            _ => return Err(bad()),
        }
    }
    let max = max.ok_or_else(|| format!("--pool-scale {s:?}: name max"))?;
    let p = PoolScaling {
        pool: pool.into(),
        min_chunks: min,
        max_chunks: max,
        headroom,
        scaler,
    };
    p.validate()
        .map_err(|e| format!("--pool-scale {s:?}: {e}"))?;
    Ok(p)
}

/// `GET /metrics` on the metrics listener: per-pool capacity, for an HPA or KEDA to scale on
/// instead of the controller.
pub fn metrics(r: Router) -> axum::Router {
    axum::Router::new().route(
        "/metrics",
        axum::routing::get(move || {
            let r = r.clone();
            async move { r.render_metrics().await }
        }),
    )
}

/// A label value as the text format quotes it.
fn escape(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

impl Router {
    async fn render_metrics(&self) -> String {
        use std::collections::BTreeMap;
        use std::fmt::Write;
        let held = self.store().chunk_agent_counts().await.unwrap_or_default();
        let lost = self.store().lost_agents().await.unwrap_or_default();
        let now = chrono::Utc::now();
        #[derive(Default)]
        struct P {
            chunks: i64,
            empty: i64,
            free_cpu: i64,
            free_mem: i64,
        }
        let mut pools: BTreeMap<String, P> = BTreeMap::new();
        for c in self.chunks().into_iter().filter(|c| c.live(now)) {
            let p = pools.entry(c.pool.clone()).or_default();
            p.chunks += 1;
            if held.get(&c.id).copied().unwrap_or(0) == 0
                && c.reserved.memory_bytes + c.pending.memory_bytes == 0
            {
                p.empty += 1;
            }
            let cpu_cap =
                (c.capacity.cpu_millis as f64 * c.capacity.cpu_overcommit.max(1.0)) as i64;
            p.free_cpu += (cpu_cap - c.reserved.cpu_millis - c.pending.cpu_millis).max(0);
            p.free_mem +=
                (c.capacity.memory_bytes - c.reserved.memory_bytes - c.pending.memory_bytes).max(0);
        }
        let mut out = String::new();
        let series = [
            ("basera_cluster_chunks", "Live chunks taking placements.", 0),
            (
                "basera_cluster_empty_chunks",
                "Live chunks holding no agent.",
                1,
            ),
            (
                "basera_cluster_free_cpu_millis",
                "CPU still placeable, in millicores.",
                2,
            ),
            (
                "basera_cluster_free_memory_bytes",
                "Memory still placeable.",
                3,
            ),
        ];
        for (name, help, i) in series {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} gauge");
            for (pool, p) in &pools {
                let v = [p.chunks, p.empty, p.free_cpu, p.free_mem][i];
                let _ = writeln!(out, "{name}{{pool=\"{}\"}} {v}", escape(pool));
            }
        }
        let _ = writeln!(
            out,
            "# HELP basera_cluster_agents_lost Agents waiting for a lost chunk.\n# TYPE basera_cluster_agents_lost gauge"
        );
        let lost: BTreeMap<String, i64> = lost.into_iter().collect();
        for (pool, n) in &lost {
            let _ = writeln!(
                out,
                "basera_cluster_agents_lost{{pool=\"{}\"}} {n}",
                escape(pool)
            );
        }
        let _ = writeln!(
            out,
            "# HELP basera_cluster_leader 1 on the router acting as controller.\n# TYPE basera_cluster_leader gauge\nbasera_cluster_leader {}",
            u8::from(self.leading())
        );
        let (reached, gave_up, stale) = self.resilience_counts();
        let _ = writeln!(
            out,
            "# HELP basera_cluster_chunk_retries_total Calls whose chunk refused the connection and that were tried again until it answered (reached) or the retry window or its lease ran out (gave_up).\n# TYPE basera_cluster_chunk_retries_total counter\nbasera_cluster_chunk_retries_total{{outcome=\"reached\"}} {reached}\nbasera_cluster_chunk_retries_total{{outcome=\"gave_up\"}} {gave_up}"
        );
        let _ = writeln!(
            out,
            "# HELP basera_cluster_stale_agent_reads_total Agent reads answered from the cluster store because the agent's chunk did not answer.\n# TYPE basera_cluster_stale_agent_reads_total counter\nbasera_cluster_stale_agent_reads_total {stale}"
        );
        out.push_str(&crate::metrics::encode());
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(min: i32, max: i32, headroom: i32) -> PoolScaling {
        PoolScaling {
            pool: "p".into(),
            min_chunks: min,
            max_chunks: max,
            headroom,
            scaler: Scaler::Webhook { url: "x".into() },
        }
    }

    fn ids(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("c{i}")).collect()
    }

    #[test]
    fn chunks_that_cannot_be_placed_count_towards_the_target() {
        // Room for one chunk: the second stays Pending and never registers.
        assert_eq!(next_replicas(1, 2, 0), 2, "grows to the target");
        assert_eq!(next_replicas(2, 2, 0), 2, "a Pending chunk already counts");
        assert_eq!(
            next_replicas(5, 2, 0),
            5,
            "never shrinks without naming the pods"
        );
        assert_eq!(next_replicas(3, 0, 1), 2, "shrinks by the pods removed");
        assert_eq!(next_replicas(0, 0, 1), 0);
    }

    #[test]
    fn chunks_past_the_wait_are_given_up_and_the_pool_capped_for_a_while() {
        let t0 = std::time::Instant::now();
        let mut u = Unplaced::default();
        assert_eq!(
            give_up(&mut u, t0, 0, 2, 0),
            (0, None),
            "nothing waited long"
        );
        assert_eq!(
            give_up(&mut u, t0, 1, 2, 0),
            (1, Some(2)),
            "given up, capped at 2"
        );
        assert_eq!(give_up(&mut u, t0, 0, 2, 0), (0, Some(2)), "the cap holds");
        assert_eq!(
            give_up(&mut u, t0 + CAPPED_FOR, 0, 2, 0),
            (0, None),
            "and lapses"
        );
        let mut v = Unplaced::default();
        assert_eq!(
            give_up(&mut v, t0, 1, 2, 3),
            (0, None),
            "below min the pool would only ask for it again"
        );
    }

    #[test]
    fn only_pods_the_scheduler_refused_for_the_whole_wait_count() {
        let now = chrono::DateTime::parse_from_rfc3339("2027-01-01T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let after = Duration::from_secs(600);
        let pod = |phase: &str, reason: &str, since: &str, set: &str, deleting: bool| {
            json!({"metadata": {"labels": {"pod-template-hash": set},
                                "deletionTimestamp": if deleting { json!("2027-01-01T11:59:00Z") } else { json!(null) }},
                   "status": {"phase": phase, "conditions": [{"type": "PodScheduled",
                       "status": if reason.is_empty() { "True" } else { "False" },
                       "reason": reason, "lastTransitionTime": since}]}})
        };
        let old = "2027-01-01T11:00:00Z";
        let fresh = "2027-01-01T11:58:00Z";
        let list = json!({"items": [
            pod("Pending", "Unschedulable", old, "a", false),
            pod("Pending", "Unschedulable", fresh, "a", false),
            pod("Pending", "", old, "a", false),
            pod("Running", "", old, "a", false),
            pod("Pending", "SchedulerError", old, "a", false),
        ]});
        assert_eq!(
            unplaceable(&list, now, after),
            1,
            "only the one refused since long ago"
        );
        let leaving = json!({"items": [
            pod("Pending", "Unschedulable", old, "a", false),
            pod("Running", "", old, "a", true),
        ]});
        assert_eq!(
            unplaceable(&leaving, now, after),
            0,
            "a new chunk waiting for the node an old one drains isn't unplaceable"
        );
        let rolling = json!({"items": [
            pod("Pending", "Unschedulable", old, "b", false),
            pod("Running", "", old, "a", false),
        ]});
        assert_eq!(
            unplaceable(&rolling, now, after),
            0,
            "two ReplicaSets: a rollout"
        );
        assert_eq!(unplaceable(&json!({}), now, after), 0);
        assert_eq!(
            query_escape("app.kubernetes.io/component=chunk,tier!=x"),
            "app.kubernetes.io%2Fcomponent%3Dchunk%2Ctier%21%3Dx"
        );
    }

    #[test]
    fn scale_flags_parse_or_explain() {
        let k =
            parse_scale_flag("org-a=kubernetes:org-a/org-a-basera-chunk,min=1,max=10,headroom=2")
                .unwrap();
        assert_eq!((k.min_chunks, k.max_chunks, k.headroom), (1, 10, 2));
        assert_eq!(
            k.scaler,
            Scaler::Kubernetes {
                namespace: "org-a".into(),
                deployment: "org-a-basera-chunk".into()
            }
        );
        let w =
            parse_scale_flag("shared=webhook:https://scale.example/x,max=3,headroom=1").unwrap();
        assert!(
            parse_scale_flag("p=webhook:x,min=1,headroom=1").is_err(),
            "max is required"
        );
        assert_eq!(
            w.scaler,
            Scaler::Webhook {
                url: "https://scale.example/x".into()
            }
        );
        assert!(parse_scale_flag("p=kubernetes:no-slash,max=1").is_err());
        assert!(parse_scale_flag("p=webhook:x,min=3,max=1").is_err());
        assert!(parse_scale_flag("p=ftp:x").is_err());
        assert!(parse_scale_flag("p=webhook:x,size=1").is_err());
    }

    #[test]
    fn desired_sizes() {
        // Right size: one empty for headroom one.
        assert_eq!(desired(&s(1, 5, 1), 3, &ids(1)), None);
        // Too many empty: remove the surplus.
        assert_eq!(
            desired(&s(1, 5, 1), 3, &ids(3)),
            Some(Plan {
                replicas: 1,
                remove: ids(2)
            })
        );
        // Never below min.
        assert_eq!(
            desired(&s(2, 5, 0), 3, &ids(3)),
            Some(Plan {
                replicas: 2,
                remove: ids(1)
            })
        );
        // Not enough empty: grow, within max.
        assert_eq!(
            desired(&s(1, 4, 2), 3, &[]),
            Some(Plan {
                replicas: 4,
                remove: vec![]
            })
        );
        // Below min with nothing to spare: grow to min.
        assert_eq!(
            desired(&s(3, 5, 0), 1, &[]),
            Some(Plan {
                replicas: 3,
                remove: vec![]
            })
        );
        // Over max but every chunk busy: nothing can go.
        assert_eq!(desired(&s(1, 2, 0), 4, &[]), None);
    }

    fn view(id: &str, free_gib: i64) -> ChunkView {
        ChunkView {
            id: id.into(),
            pool: "p".into(),
            endpoint: format!("{id}:1"),
            labels: serde_json::json!({}),
            capacity: basera_cluster::ChunkCapacity {
                cpu_millis: 4000,
                memory_bytes: 16 << 30,
                cpu_overcommit: 1.0,
                devices: Default::default(),
                disk: Some(basera_cluster::ChunkDisk {
                    free_bytes: free_gib << 30,
                    total_bytes: 1000 << 30,
                    promised_bytes: 0,
                    checkpoint_reserve_bytes: 0,
                    floor_bytes: 50 << 30,
                    overcommit: 3.0,
                    reserve_checkpoints: true,
                }),
            },
            reserved: Default::default(),
            pending: Default::default(),
            lease_until: chrono::Utc::now() + chrono::Duration::seconds(10),
            warm: Default::default(),
            warm_wanted: Default::default(),
            stopping: false,
        }
    }

    #[test]
    fn an_empty_chunk_out_of_disk_is_no_headroom_so_the_pool_grows() {
        let need = basera_cluster::Need {
            cpu_millis: 250,
            memory_bytes: 256 << 20,
            ..Default::default()
        };
        let none = Default::default();
        let (empty, spare) =
            spare_chunks(&[view("full", 50), view("ok", 500)], &none, &none, &need);
        assert_eq!(
            (empty.clone(), spare.clone()),
            (vec!["ok".to_owned()], vec!["ok".to_owned()])
        );
        assert_eq!(
            desired(&s(1, 5, 1), 2, &spare),
            None,
            "one usable empty chunk"
        );
        let (_, spare) = spare_chunks(&[view("full", 50)], &none, &none, &need);
        assert!(spare.is_empty(), "nothing fits on it");
        assert_eq!(
            desired(&s(1, 5, 1), 1, &spare),
            Some(Plan {
                replicas: 2,
                remove: vec![]
            }),
            "placements it refuses wait for a new chunk"
        );
    }
}
