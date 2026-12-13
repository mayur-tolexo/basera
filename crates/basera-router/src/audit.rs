//! Agent journals for the whole cluster: chunks ship their entries here (so a lost chunk loses
//! nothing it shipped), platforms read them as a page or a stream, and webhooks that opt in get
//! them at least once, in order, a batch at a time. Off unless `audit` is set.
// Errors are responses ready to send; boxing them would only add noise.
#![allow(clippy::result_large_err)]

use crate::api::{error, store_error};
use crate::chunk_api::ChunkPool;
use crate::events::EventSink;
use crate::state::{Principal, Router};
use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use basera_cluster::{JournalEntry, settled_frontier};
use serde_json::{Value, json};
use std::time::Duration;

const SETTLE: Duration = Duration::from_secs(10);
const BATCH: i64 = 500;
const MAX_SHIP: usize = 1000;
const KEEPALIVE: Duration = Duration::from_secs(15);

/// The cursor a sink's journal deliveries move, apart from its lifecycle events'.
pub fn cursor_name(sink: &str) -> String {
    format!("{sink}/journal")
}

fn off() -> Response {
    error(
        StatusCode::NOT_FOUND,
        "audit_off",
        "the routers don't keep the audit trail (basera router --audit)",
    )
}

#[derive(Debug, serde::Deserialize)]
pub struct Shipped {
    entries: Vec<JournalEntry>,
}

/// `POST /cluster/v1/audit/ship`, by a chunk: keeps its entries. A dedicated pool may only ship
/// its own tenant's.
pub async fn ship(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(b): Json<Shipped>,
) -> Response {
    if !r.config().audit {
        return off();
    }
    if b.entries.len() > MAX_SHIP {
        return error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "too_many_entries",
            format!("at most {MAX_SHIP} entries at a time"),
        );
    }
    if let Some(owner) = r.pool(&pool).and_then(|p| p.tenant.clone())
        && let Some(e) = b.entries.iter().find(|e| e.tenant != owner)
    {
        return error(
            StatusCode::FORBIDDEN,
            "tenant_not_in_pool",
            format!("pool {pool} does not hold tenant {}", e.tenant),
        );
    }
    match r.store().insert_journal(&b.entries, &pool).await {
        Ok(added) => Json(json!({"stored": added})).into_response(),
        Err(e) => store_error(e),
    }
}

impl Router {
    pub(crate) fn spawn_journal(&self) {
        if !self.config().audit {
            return;
        }
        let r = self.clone();
        tokio::spawn(async move {
            let mut start = loop {
                let first = match r.store().oldest_journal_id().await {
                    Ok(Some(id)) => Ok(id - 1),
                    Ok(None) => r.store().max_journal_id().await,
                    Err(e) => Err(e),
                };
                match first {
                    Ok(id) => break id,
                    Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
                }
            };
            r.journal_frontier().send_replace(start);
            loop {
                match r.store().journal_ids_after(start, 1000).await {
                    Ok((ids, now)) => {
                        let grace = chrono::Duration::from_std(SETTLE).unwrap_or_default();
                        let f = settled_frontier(start, &ids, now, grace);
                        if f > start {
                            start = f;
                            r.journal_frontier().send_replace(f);
                            if ids.len() == 1000 {
                                continue;
                            }
                        }
                    }
                    Err(e) => tracing::debug!(error = %e, "journal frontier: store unavailable"),
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
        let r = self.clone();
        tokio::spawn(async move {
            loop {
                if r.leading() {
                    let names: Vec<String> = r
                        .config()
                        .event_sinks
                        .iter()
                        .filter(|s| s.wants_journal())
                        .map(|s| cursor_name(s.name()))
                        .collect();
                    match r
                        .store()
                        .prune_journal(r.config().event_retention, &names)
                        .await
                    {
                        Ok(_) => {
                            tokio::time::sleep(Duration::from_secs(3600)).await;
                            continue;
                        }
                        Err(e) => tracing::warn!(error = %e, "could not prune journals"),
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        for sink in self.config().event_sinks.clone() {
            if !sink.wants_journal() {
                continue;
            }
            let r = self.clone();
            tokio::spawn(async move {
                let mut delay = Duration::from_secs(1);
                loop {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    if !r.leading() {
                        continue;
                    }
                    match r.deliver_journal_once(sink.as_ref()).await {
                        Ok(()) => delay = Duration::from_secs(1),
                        Err(e) => {
                            tracing::warn!(sink = %sink.name(), error = %e, retry_in = ?delay, "journal delivery failed");
                            tokio::time::sleep(delay).await;
                            delay = (delay * 2).min(Duration::from_secs(60));
                        }
                    }
                }
            });
        }
    }

    async fn deliver_journal_once(&self, sink: &dyn EventSink) -> Result<(), String> {
        let frontier = *self.journal_frontier().borrow();
        if frontier < 0 {
            return Ok(());
        }
        let name = cursor_name(sink.name());
        let cursor = self
            .store()
            .sink_cursor(&name)
            .await
            .map_err(|e| e.to_string())?;
        if cursor >= frontier {
            return Ok(());
        }
        let mut batch = self
            .store()
            .journal_after(cursor, None, BATCH)
            .await
            .map_err(|e| e.to_string())?;
        batch.retain(|e| e.cursor <= frontier);
        let Some(last) = batch.last().map(|e| e.cursor) else {
            return Ok(());
        };
        sink.deliver_journal(&batch).await?;
        self.store()
            .set_sink_cursor(&name, last)
            .await
            .map_err(|e| e.to_string())
    }

    async fn journal_settled(&self) -> Result<i64, Response> {
        let mut rx = self.journal_frontier().subscribe();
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
                "journals can't be read right now",
            )),
        }
    }
}

fn ndjson(v: &Value) -> bytes::Bytes {
    let mut b = serde_json::to_vec(v).unwrap_or_default();
    b.push(b'\n');
    bytes::Bytes::from(b)
}

#[derive(Debug, serde::Deserialize)]
pub struct JournalQuery {
    #[serde(default)]
    after: i64,
    #[serde(default)]
    watch: bool,
    tenant: Option<String>,
}

/// `GET /cluster/v1/audit?after=N[&watch=true][&tenant=t]`: the caller's tenant's audit trail
/// as CloudEvents (a platform admin may name a tenant, or read all): one page
/// `{"events": [...], "cursor": N}`, or with `watch` an NDJSON stream. `410 resync` when
/// `after` is older than kept.
pub async fn read(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Query(q): Query<JournalQuery>,
) -> Response {
    if !r.config().audit {
        return off();
    }
    let tenant = match (&q.tenant, p.platform_admin) {
        (Some(t), true) => Some(t.clone()),
        (None, true) => None,
        (Some(t), false) if *t != p.tenant => {
            return error(
                StatusCode::FORBIDDEN,
                "forbidden",
                "another tenant's journal",
            );
        }
        (_, false) => Some(p.tenant.clone()),
    };
    let frontier = match r.journal_settled().await {
        Ok(f) => f,
        Err(e) => return e,
    };
    if q.after > 0 {
        let oldest = match r.store().oldest_journal_id().await {
            Ok(o) => o,
            Err(e) => return store_error(e),
        };
        let gone = match oldest {
            Some(o) => q.after + 1 < o,
            None => q.after < frontier,
        };
        if gone {
            return error(
                StatusCode::GONE,
                "resync",
                "entries after that are no longer kept",
            );
        }
    }
    if !q.watch {
        return match r
            .store()
            .journal_after(q.after, tenant.as_deref(), BATCH)
            .await
        {
            Ok(mut es) => {
                es.retain(|e| e.cursor <= frontier);
                let cursor = es.last().map_or(frontier.max(q.after), |e| e.cursor);
                let origin = &r.config().cluster_name;
                let events: Vec<Value> = es.iter().map(|e| e.cloud_event(origin)).collect();
                Json(json!({"events": events, "cursor": cursor})).into_response()
            }
            Err(e) => store_error(e),
        };
    }
    let mut rx = r.journal_frontier().subscribe();
    let (tx, body_rx) = tokio::sync::mpsc::channel::<bytes::Bytes>(64);
    let stop = r.stopping().clone();
    let feed = async move {
        let mut after = q.after;
        loop {
            let frontier = *rx.borrow_and_update();
            while after < frontier {
                let es = match r
                    .store()
                    .journal_after(after, tenant.as_deref(), BATCH)
                    .await
                {
                    Ok(e) => e,
                    Err(_) => break,
                };
                let mut moved = false;
                for e in es.iter().filter(|e| e.cursor <= frontier) {
                    let ev = e.cloud_event(&r.config().cluster_name);
                    if tx.send(ndjson(&ev)).await.is_err() {
                        return;
                    }
                    after = e.cursor;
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
                        .send(ndjson(&json!({"type": "keepalive", "cursor": after})))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        }
    };
    // A stopping router ends the stream; the client resumes at its cursor on another.
    tokio::spawn(async move {
        tokio::select! {
            _ = feed => {}
            _ = stop.cancelled() => {}
        }
    });
    let s = futures_util::stream::unfold(body_rx, |mut rx| async move {
        rx.recv().await.map(|b| (Ok::<_, std::io::Error>(b), rx))
    });
    (
        [(axum::http::header::CONTENT_TYPE, "application/x-ndjson")],
        Body::from_stream(s),
    )
        .into_response()
}
