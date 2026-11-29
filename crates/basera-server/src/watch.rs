//! Server-sent event streams over the journal. Each stream subscribes to live commits
//! before reading history, so nothing committed in between is missed, and drops events it has
//! already sent by comparing sequence numbers.

use crate::AppState;
use crate::error::ApiErr;
use crate::registry::KindInfo;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use basera_api::{JournalEvent, Object, WatchEvent, WatchEventType};
use basera_store::{EVENT_APPLIED, EVENT_DELETED, EVENT_STATUS, StoredEvent};
use std::convert::Infallible;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;

const BATCH: i64 = 500;

pub fn journal_event(e: StoredEvent) -> JournalEvent {
    JournalEvent {
        seq: e.seq,
        object_seq: e.object_seq,
        uid: e.uid,
        event_type: e.event_type,
        principal: e.principal,
        at: e.at,
        payload: e.payload,
    }
}

/// Resource writes become watch events; other journal entries (tool calls, denials) do not.
fn watch_event(e: &StoredEvent) -> Option<WatchEvent> {
    let kind = match e.event_type.as_str() {
        EVENT_APPLIED if e.object_seq == 1 => WatchEventType::Added,
        EVENT_APPLIED | EVENT_STATUS => WatchEventType::Modified,
        EVENT_DELETED => WatchEventType::Deleted,
        _ => return None,
    };
    let mut object: Object = serde_json::from_value(e.payload.clone()).ok()?;
    object.metadata.resource_version = Some(e.seq.to_string());
    Some(WatchEvent { kind, object })
}

fn sse(rx: mpsc::Receiver<Result<Event, Infallible>>) -> Response {
    Sse::new(ReceiverStream::new(rx))
        .keep_alive(KeepAlive::default())
        .into_response()
}

fn event<T: serde::Serialize>(id: i64, data: &T) -> Option<Result<Event, Infallible>> {
    Event::default()
        .id(id.to_string())
        .json_data(data)
        .ok()
        .map(Ok)
}

pub async fn kind(
    s: AppState,
    info: Arc<KindInfo>,
    tenant: String,
    since: Option<i64>,
) -> Result<Response, ApiErr> {
    let (tx, rx) = mpsc::channel(256);
    let mut live = s.store.subscribe();
    let store = s.store.clone();
    let (group, kind) = (info.group.clone(), info.kind.clone());

    // Without a starting version, send the current objects first, as a list would.
    let mut last = match since {
        Some(rv) => rv,
        None => {
            let (st, t, g, k) = (store.clone(), tenant.clone(), group.clone(), kind.clone());
            let (items, head) = tokio::task::spawn_blocking(move || st.list(&t, &g, &k)).await??;
            for object in items {
                let id = object.resource_version().unwrap_or(0);
                let Some(ev) = event(
                    id,
                    &WatchEvent {
                        kind: WatchEventType::Added,
                        object,
                    },
                ) else {
                    continue;
                };
                if tx.send(ev).await.is_err() {
                    return Ok(sse(rx));
                }
            }
            head
        }
    };

    tokio::spawn(async move {
        let matches = |e: &StoredEvent| e.group == group && e.kind == kind && e.tenant == tenant;
        'outer: loop {
            // Catch up from the journal: at start, and whenever the live channel lagged.
            loop {
                let (st, g, k) = (store.clone(), group.clone(), kind.clone());
                let batch =
                    match tokio::task::spawn_blocking(move || st.events_after(&g, &k, last, BATCH))
                        .await
                    {
                        Ok(Ok(b)) => b,
                        _ => break 'outer,
                    };
                let n = batch.len() as i64;
                for e in batch {
                    last = e.seq;
                    if !matches(&e) {
                        continue;
                    }
                    if let Some(ev) = watch_event(&e).and_then(|w| event(e.seq, &w))
                        && tx.send(ev).await.is_err()
                    {
                        break 'outer;
                    }
                }
                if n < BATCH {
                    break;
                }
            }
            loop {
                match live.recv().await {
                    Ok(e) if e.seq > last => {
                        last = e.seq;
                        if !matches(&e) {
                            continue;
                        }
                        if let Some(ev) = watch_event(&e).and_then(|w| event(e.seq, &w))
                            && tx.send(ev).await.is_err()
                        {
                            break 'outer;
                        }
                    }
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => continue 'outer,
                    Err(broadcast::error::RecvError::Closed) => break 'outer,
                }
            }
        }
    });
    Ok(sse(rx))
}

pub async fn object(s: AppState, uid: String, since_object_seq: i64) -> Response {
    let (tx, rx) = mpsc::channel(256);
    let mut live = s.store.subscribe();
    let store = s.store.clone();
    tokio::spawn(async move {
        let mut last = since_object_seq;
        'outer: loop {
            loop {
                let (st, u) = (store.clone(), uid.clone());
                let batch =
                    match tokio::task::spawn_blocking(move || st.events_for_uid(&u, last, BATCH))
                        .await
                    {
                        Ok(Ok(b)) => b,
                        _ => break 'outer,
                    };
                let n = batch.len() as i64;
                for e in batch {
                    last = e.object_seq;
                    let id = e.object_seq;
                    if let Some(ev) = event(id, &journal_event(e))
                        && tx.send(ev).await.is_err()
                    {
                        break 'outer;
                    }
                }
                if n < BATCH {
                    break;
                }
            }
            loop {
                match live.recv().await {
                    Ok(e) if e.uid == uid && e.object_seq > last => {
                        last = e.object_seq;
                        let id = e.object_seq;
                        if let Some(ev) = event(id, &journal_event(e))
                            && tx.send(ev).await.is_err()
                        {
                            break 'outer;
                        }
                    }
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => continue 'outer,
                    Err(broadcast::error::RecvError::Closed) => break 'outer,
                }
            }
        }
    });
    sse(rx)
}
