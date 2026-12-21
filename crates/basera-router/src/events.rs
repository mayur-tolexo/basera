//! Lifecycle events and the route feed, both read from the store's outbox. Events reach
//! configured sinks at least once and in order (the controller delivers them), tenants read their
//! own as a stream, and platform edges follow the route feed to send calls for running agents
//! straight to chunks.
// Errors are responses ready to send; boxing them would only add noise.
#![allow(clippy::result_large_err)]

use crate::api::{error, store_error};
use crate::state::{Principal, Router};
use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use basera_cluster::{Event, JournalEntry, settled_frontier};
use serde_json::{Value, json};
use std::time::Duration;

/// A missing event id older than this is a rolled-back transaction, not one still committing.
const SETTLE: Duration = Duration::from_secs(10);
const BATCH: i64 = 500;
const KEEPALIVE: Duration = Duration::from_secs(15);

/// Somewhere lifecycle events go: at least once, in order, a batch at a time. Receivers drop
/// duplicates by event id.
#[async_trait::async_trait]
pub trait EventSink: Send + Sync + std::fmt::Debug {
    /// Names its delivery cursor; stable across restarts.
    fn name(&self) -> &str;
    async fn deliver(&self, events: &[Event]) -> Result<(), String>;
    /// Whether it also takes agent journal entries (with `audit` on).
    fn wants_journal(&self) -> bool {
        false
    }
    /// A batch of journal entries, in order; receivers drop duplicates by `(uid, seq)`.
    async fn deliver_journal(&self, _entries: &[JournalEntry]) -> Result<(), String> {
        Err(format!("{} takes no journal entries", self.name()))
    }
}

/// POSTs `body` signed the Standard Webhooks way when a secret is set (`webhook-id` is `id`, so
/// a retry repeats it). Any 2xx is delivered.
pub async fn post_signed(
    http: &reqwest::Client,
    url: &str,
    secret: Option<&str>,
    id: &str,
    content_type: &str,
    body: Vec<u8>,
) -> Result<(), String> {
    let mut req = http
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, content_type);
    for (k, v) in basera_core::webhooks::headers(secret, id, chrono::Utc::now().timestamp(), &body)
    {
        req = req.header(k, v);
    }
    let resp = req
        .body(body)
        .send()
        .await
        .map_err(|e| e.without_url().to_string())?;
    if resp.status().is_success() {
        Ok(())
    } else {
        Err(resp.status().to_string())
    }
}

/// POSTs batches of CloudEvents (`application/cloudevents-batch+json`) to a URL, signed when a
/// secret is set. Any 2xx is delivered.
pub struct WebhookSink {
    name: String,
    url: String,
    secret: Option<String>,
    journal: bool,
    origin: String,
    http: reqwest::Client,
}

impl std::fmt::Debug for WebhookSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebhookSink")
            .field("name", &self.name)
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl WebhookSink {
    pub fn new(name: &str, url: &str, secret: Option<String>) -> Result<Self, String> {
        // ring has no post-quantum key exchange yet; moving providers is a change of its own.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            name: name.to_owned(),
            url: url.to_owned(),
            secret,
            journal: false,
            origin: "basera".into(),
            http,
        })
    }

    /// Also POST agent journal entries, the audit trail.
    pub fn with_journal(mut self, on: bool) -> Self {
        self.journal = on;
        self
    }

    /// Names the cluster in each event's `source`: `basera://<origin>/<tenant>/<agent>`.
    pub fn with_origin(mut self, origin: &str) -> Self {
        self.origin = origin.to_owned();
        self
    }

    async fn post(&self, id: String, events: Vec<Value>) -> Result<(), String> {
        let body = serde_json::to_vec(&events).map_err(|e| e.to_string())?;
        post_signed(
            &self.http,
            &self.url,
            self.secret.as_deref(),
            &id,
            basera_core::audit::BATCH_CONTENT_TYPE,
            body,
        )
        .await
        .map_err(|e| format!("{}: {e}", self.name))
    }
}

/// A lifecycle event as CloudEvents: `data` carries everything the event knows.
pub fn cloud_event(origin: &str, e: &Event) -> Value {
    basera_core::audit::lifecycle_event(
        origin,
        e.id,
        &e.at,
        &e.tenant,
        &e.name,
        &e.kind,
        serde_json::to_value(e).unwrap_or_default(),
    )
}

#[async_trait::async_trait]
impl EventSink for WebhookSink {
    fn name(&self) -> &str {
        &self.name
    }

    async fn deliver(&self, events: &[Event]) -> Result<(), String> {
        let (first, last) = match (events.first(), events.last()) {
            (Some(f), Some(l)) => (f.id, l.id),
            _ => return Ok(()),
        };
        let batch = events
            .iter()
            .map(|e| cloud_event(&self.origin, e))
            .collect();
        self.post(format!("events-{first}-{last}"), batch).await
    }

    fn wants_journal(&self) -> bool {
        self.journal
    }

    async fn deliver_journal(&self, entries: &[JournalEntry]) -> Result<(), String> {
        let (first, last) = match (entries.first(), entries.last()) {
            (Some(f), Some(l)) => (f.cursor, l.cursor),
            _ => return Ok(()),
        };
        let batch = entries
            .iter()
            .map(|e| e.cloud_event(&self.origin))
            .collect();
        self.post(format!("audit-{first}-{last}"), batch).await
    }
}

impl Router {
    pub(crate) fn spawn_events(&self) {
        // The settled frontier, advanced on a timer.
        let r = self.clone();
        tokio::spawn(async move {
            let mut start = loop {
                let first = match r.store().oldest_event_id().await {
                    Ok(Some(id)) => Ok(id - 1),
                    Ok(None) => r.store().max_event_id().await,
                    Err(e) => Err(e),
                };
                match first {
                    Ok(id) => break id,
                    Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
                }
            };
            r.frontier().send_replace(start);
            loop {
                match r.store().event_ids_after(start, 1000).await {
                    // Ages are judged by the database's clock, which wrote `at`.
                    Ok((ids, now)) => {
                        let grace = chrono::Duration::from_std(SETTLE).unwrap_or_default();
                        let f = settled_frontier(start, &ids, now, grace);
                        if f > start {
                            start = f;
                            r.frontier().send_replace(f);
                            if ids.len() == 1000 {
                                continue;
                            }
                        }
                    }
                    Err(e) => tracing::debug!(error = %e, "event frontier: store unavailable"),
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
        // Pruning, by the controller, whether or not anything is delivered.
        let r = self.clone();
        tokio::spawn(async move {
            loop {
                if r.leading() {
                    let names: Vec<String> = r
                        .config()
                        .event_sinks
                        .iter()
                        .map(|s| s.name().to_owned())
                        .collect();
                    match r
                        .store()
                        .prune_events(r.config().event_retention, &names)
                        .await
                    {
                        Ok(_) => {
                            tokio::time::sleep(Duration::from_secs(3600)).await;
                            continue;
                        }
                        Err(e) => tracing::warn!(error = %e, "could not prune events"),
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        // Delivery, by the controller only, one task per sink so a slow one delays only itself.
        for sink in self.config().event_sinks.clone() {
            let r = self.clone();
            tokio::spawn(async move {
                let mut delay = Duration::from_secs(1);
                loop {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    if !r.leading() {
                        continue;
                    }
                    match r.deliver_once(sink.as_ref()).await {
                        Ok(()) => delay = Duration::from_secs(1),
                        Err(e) => {
                            tracing::warn!(sink = %sink.name(), error = %e, retry_in = ?delay, "event delivery failed");
                            tokio::time::sleep(delay).await;
                            delay = (delay * 2).min(Duration::from_secs(60));
                        }
                    }
                }
            });
        }
    }

    /// Sends the next batch past the sink's cursor, then moves the cursor.
    async fn deliver_once(&self, sink: &dyn EventSink) -> Result<(), String> {
        let frontier = *self.frontier().borrow();
        if frontier < 0 {
            return Ok(());
        }
        let cursor = self
            .store()
            .sink_cursor(sink.name())
            .await
            .map_err(|e| e.to_string())?;
        if cursor >= frontier {
            return Ok(());
        }
        let mut batch = self
            .store()
            .events_after(cursor, None, BATCH)
            .await
            .map_err(|e| e.to_string())?;
        batch.retain(|e| e.id <= frontier);
        let Some(last) = batch.last().map(|e| e.id) else {
            return Ok(());
        };
        sink.deliver(&batch).await?;
        self.store()
            .set_sink_cursor(sink.name(), last)
            .await
            .map_err(|e| e.to_string())
    }

    /// The frontier once known; readers wait a little for the first read of the outbox.
    async fn settled(&self) -> Result<i64, Response> {
        let mut rx = self.frontier().subscribe();
        let wait = async {
            loop {
                let f = *rx.borrow_and_update();
                if f >= 0 || rx.changed().await.is_err() {
                    return f;
                }
            }
        };
        match tokio::time::timeout(Duration::from_secs(5), wait).await {
            Ok(f) if f >= 0 => Ok(f),
            _ => Err(error(
                StatusCode::SERVICE_UNAVAILABLE,
                "store_unavailable",
                "events can't be read right now",
            )),
        }
    }

    /// Whether `after` predates what is kept, so a reader must start over.
    async fn too_old(&self, after: i64) -> Result<bool, Response> {
        let frontier = self.settled().await?;
        let oldest = self.store().oldest_event_id().await.map_err(store_error)?;
        Ok(match oldest {
            Some(o) => after + 1 < o,
            None => after < frontier,
        })
    }
}

fn ndjson(v: &Value) -> bytes::Bytes {
    let mut b = serde_json::to_vec(v).unwrap_or_default();
    b.push(b'\n');
    bytes::Bytes::from(b)
}

#[derive(Debug, serde::Deserialize)]
pub struct EventsQuery {
    #[serde(default)]
    after: i64,
    #[serde(default)]
    watch: bool,
    tenant: Option<String>,
}

/// `GET /cluster/v1/events?after=N[&watch=true][&tenant=t]`: the caller's tenant's events (a
/// platform admin may name a tenant, or see all). `410 resync` when `after` is older than kept.
pub async fn stream(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Query(q): Query<EventsQuery>,
) -> Response {
    let tenant = match (&q.tenant, p.platform_admin) {
        (Some(t), true) => Some(t.clone()),
        (None, true) => None,
        (Some(t), false) if *t != p.tenant => {
            return error(
                StatusCode::FORBIDDEN,
                "forbidden",
                "another tenant's events",
            );
        }
        (_, false) => Some(p.tenant.clone()),
    };
    // `after=0` reads from the oldest event kept.
    match if q.after == 0 {
        Ok(false)
    } else {
        r.too_old(q.after).await
    } {
        Ok(true) => {
            return error(
                StatusCode::GONE,
                "resync",
                "events after that are no longer kept",
            );
        }
        Ok(false) => {}
        Err(e) => return e,
    }
    if !q.watch {
        let frontier = match r.settled().await {
            Ok(f) => f,
            Err(e) => return e,
        };
        return match r
            .store()
            .events_after(q.after, tenant.as_deref(), BATCH)
            .await
        {
            Ok(mut evs) => {
                evs.retain(|e| e.id <= frontier);
                let version = evs.last().map_or(frontier.max(q.after), |e| e.id);
                Json(json!({"events": evs, "version": version})).into_response()
            }
            Err(e) => store_error(e),
        };
    }
    if let Err(e) = r.settled().await {
        return e;
    }
    let mut rx = r.frontier().subscribe();
    let body = async_stream(r.stopping().clone(), move |tx| async move {
        let mut after = q.after;
        loop {
            let frontier = *rx.borrow_and_update();
            while after < frontier {
                let evs = match r
                    .store()
                    .events_after(after, tenant.as_deref(), BATCH)
                    .await
                {
                    Ok(e) => e,
                    Err(_) => break,
                };
                let mut moved = false;
                for e in evs.iter().filter(|e| e.id <= frontier) {
                    if tx.send(ndjson(&json!(e))).await.is_err() {
                        return;
                    }
                    after = e.id;
                    moved = true;
                }
                if !moved {
                    after = frontier;
                }
            }
            match tokio::time::timeout(KEEPALIVE, rx.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return,
                Err(_) => {
                    if tx
                        .send(ndjson(&json!({"type": "keepalive", "version": after})))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        }
    });
    (
        [(axum::http::header::CONTENT_TYPE, "application/x-ndjson")],
        body,
    )
        .into_response()
}

/// A body fed by a task through a channel; the task ends when the client goes, or when the
/// router stops, so the client reconnects to another router where it left off.
fn async_stream<F, Fut>(stop: tokio_util::sync::CancellationToken, f: F) -> Body
where
    F: FnOnce(tokio::sync::mpsc::Sender<bytes::Bytes>) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let (tx, rx) = tokio::sync::mpsc::channel::<bytes::Bytes>(64);
    let feed = f(tx);
    tokio::spawn(async move {
        tokio::select! {
            _ = feed => {}
            _ = stop.cancelled() => {}
        }
    });
    let s = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|b| (Ok::<_, std::io::Error>(b), rx))
    });
    Body::from_stream(s)
}

#[derive(Debug, serde::Deserialize)]
pub struct RoutesQuery {
    since: Option<i64>,
}

impl Router {
    /// A route line for a running agent on a known chunk; `None` means "send it to a router".
    fn route_line(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        epoch: i64,
        chunk: Option<&str>,
        spec: &Value,
    ) -> Option<Value> {
        let c = self.chunk(chunk?)?;
        Some(json!({
            "tenant": tenant, "name": name, "uid": uid, "epoch": epoch,
            "pool": c.pool, "endpoint": c.endpoint,
            "ports": crate::ports::route_ports(name, spec),
            "headers": {
                basera_core::cluster::SECRET: basera_core::cluster::edge_secret(&self.secret_for(&c.pool)),
                basera_core::cluster::TENANT: tenant,
            },
        }))
    }
}

/// A `sync` line: every running agent's route, as of `version`.
async fn sync_line(r: &Router, version: i64) -> Option<Value> {
    let rows = r.store().running_agents().await.ok()?;
    let routes: Vec<Value> = rows
        .iter()
        .filter_map(|a| {
            r.route_line(
                &a.tenant,
                &a.name,
                &a.uid,
                a.epoch,
                a.chunk_id.as_deref(),
                &a.spec,
            )
        })
        .collect();
    Some(json!({"type": "sync", "version": version, "routes": routes}))
}

/// `GET /cluster/v1/routes[?since=N]`, platform admins only: an NDJSON stream of where running
/// agents are. A `sync` line lists them all (unless `since` is recent enough to replay), then
/// `upsert` and `delete` lines follow the outbox. Each route carries the headers its chunk
/// expects: an edge that follows the feed is as trusted as a router.
pub async fn routes(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Query(q): Query<RoutesQuery>,
) -> Response {
    if !p.platform_admin {
        return error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "the route feed is for platform edges",
        );
    }
    let replay = match q.since {
        Some(s) if s > *r.frontier().borrow() => None,
        Some(s) => match r.too_old(s).await {
            Ok(false) => Some(s),
            Ok(true) => None,
            Err(e) => return e,
        },
        None => None,
    };
    if let Err(e) = r.settled().await {
        return e;
    }
    let mut rx = r.frontier().subscribe();
    let mut readdressed = r.chunks_moved().subscribe();
    let body = async_stream(r.stopping().clone(), move |tx| async move {
        let mut after = match replay {
            Some(s) => s,
            None => {
                // Read the version first: changes from then on are replayed over the snapshot.
                let version = *rx.borrow_and_update();
                let Some(sync) = sync_line(&r, version).await else {
                    return;
                };
                if tx.send(ndjson(&sync)).await.is_err() {
                    return;
                }
                version
            }
        };
        loop {
            let frontier = *rx.borrow_and_update();
            while after < frontier {
                let evs = match r.store().events_after(after, None, BATCH).await {
                    Ok(e) => e,
                    Err(_) => break,
                };
                let mut moved = false;
                let mut failed = false;
                for e in evs.iter().filter(|e| e.id <= frontier) {
                    // A `ports` event of a running agent is an upsert too; the ports are read
                    // now, so a later change at worst arrives early.
                    let up = e.kind == "running"
                        || (e.kind == "ports" && e.phase.as_deref() == Some("Running"));
                    let spec = match up {
                        true => match r.store().agent(&e.tenant, &e.name).await {
                            Ok(row) => row.map(|a| a.spec).unwrap_or_default(),
                            Err(_) => {
                                failed = true;
                                break;
                            }
                        },
                        false => Value::Null,
                    };
                    let line = match (
                        up,
                        r.route_line(
                            &e.tenant,
                            &e.name,
                            &e.uid,
                            e.epoch,
                            e.chunk.as_deref(),
                            &spec,
                        ),
                    ) {
                        (true, Some(mut route)) => {
                            route["type"] = json!("upsert");
                            route["version"] = json!(e.id);
                            route
                        }
                        _ => {
                            json!({"type": "delete", "version": e.id, "tenant": e.tenant, "name": e.name})
                        }
                    };
                    if tx.send(ndjson(&line)).await.is_err() {
                        return;
                    }
                    after = e.id;
                    moved = true;
                }
                // The store failed mid-batch: resume from the last line sent, never skip.
                if failed {
                    break;
                }
                if !moved {
                    after = frontier;
                }
            }
            tokio::select! {
                changed = tokio::time::timeout(KEEPALIVE, rx.changed()) => match changed {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => return,
                    Err(_) => {
                        if tx
                            .send(ndjson(&json!({"type": "keepalive", "version": after})))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                },
                // A chunk restarted at a new address, which no agent event says: resend them all.
                changed = readdressed.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    let Some(sync) = sync_line(&r, after).await else {
                        return;
                    };
                    if tx.send(ndjson(&sync)).await.is_err() {
                        return;
                    }
                }
            }
        }
    });
    (
        [(axum::http::header::CONTENT_TYPE, "application/x-ndjson")],
        body,
    )
        .into_response()
}
