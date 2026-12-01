//! The audit trail: every agent's journal entries in order, as CloudEvents, for a platform that
//! must keep its own record of what happened. Read with `GET /audit`, sent to the daemon's
//! audit sinks, or shipped by a chunk to its router (which keeps them for the whole cluster).

use crate::error::ApiErr;
use crate::{AppState, Principal};
use axum::Extension;
use axum::extract::{Query, State};
use axum::response::{IntoResponse, Response};
use basera_core::cluster::UID_LABEL;
use basera_store::{Store, StoredEvent};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

pub use basera_core::audit::Entry;

static ORIGIN: OnceLock<String> = OnceLock::new();

/// Names this daemon in events' `source`; set once at start.
pub fn set_origin(name: &str) {
    let _ = ORIGIN.set(name.to_owned());
}

pub fn origin() -> &'static str {
    ORIGIN.get().map_or("basera", String::as_str)
}

/// Remembers which uid an agent has in its cluster, so entries keep it after the agent is gone.
#[derive(Debug, Default)]
pub struct Uids(HashMap<String, String>);

impl Uids {
    fn learn(&mut self, e: &StoredEvent) {
        if let Some(u) = e.payload["metadata"]["labels"][UID_LABEL].as_str() {
            self.0.insert(e.uid.clone(), u.to_owned());
        }
    }

    fn resolve(&mut self, store: &Store, e: &StoredEvent) -> Option<String> {
        self.learn(e);
        if let Some(u) = self.0.get(&e.uid) {
            return Some(u.clone());
        }
        let key = basera_store::Key {
            tenant: &e.tenant,
            group: &e.group,
            kind: &e.kind,
            name: &e.name,
        };
        let found = store
            .get(key)
            .ok()
            .flatten()
            .filter(|o| o.metadata.uid.as_deref() == Some(e.uid.as_str()))
            .and_then(|o| o.metadata.labels.get(UID_LABEL).cloned())?;
        self.0.insert(e.uid.clone(), found.clone());
        Some(found)
    }
}

/// Up to `limit` agent journal entries after `after`, oldest first.
pub fn read(
    store: &Store,
    uids: &mut Uids,
    after: i64,
    tenant: Option<&str>,
    limit: i64,
) -> Result<Vec<Entry>, basera_store::StoreError> {
    let events = store.events_after_all(basera_api::GROUP, "Agent", after, tenant, limit)?;
    // An applied or deleted entry later in the page names the cluster uid for those before it.
    for e in &events {
        uids.learn(e);
    }
    Ok(events
        .into_iter()
        .map(|e| Entry {
            cluster_uid: uids.resolve(store, &e),
            uid: e.uid,
            tenant: e.tenant,
            agent: e.name,
            seq: e.object_seq,
            at: e.at,
            kind: e.event_type,
            principal: e.principal,
            detail: e.payload,
            cursor: e.seq,
        })
        .collect())
}

#[derive(Debug, Deserialize)]
pub struct JournalQuery {
    #[serde(default)]
    after: i64,
    #[serde(default)]
    watch: bool,
    tenant: Option<String>,
    #[serde(default)]
    limit: Option<i64>,
}

const KEEPALIVE: Duration = Duration::from_secs(15);
const MAX_PAGE: i64 = 1000;

/// `GET /audit?after=N[&watch=true][&tenant=t]`: the caller's tenant's audit trail as
/// CloudEvents (a platform admin may name a tenant, or read all). With `watch`, an NDJSON stream
/// that stays open; otherwise one page, `{"events": [...], "cursor": N}`.
pub async fn audit(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Query(q): Query<JournalQuery>,
) -> Result<Response, ApiErr> {
    let tenant = match (&q.tenant, p.platform_admin, &p.tenant) {
        (Some(t), true, _) => Some(t.clone()),
        (None, true, _) => None,
        (Some(t), false, Some(own)) if t == own.as_str() => Some(t.clone()),
        (None, false, Some(own)) => Some(own.as_str().to_owned()),
        _ => {
            return Err(ApiErr::forbidden(
                "forbidden",
                "only your own tenant's audit trail",
            ));
        }
    };
    let limit = q.limit.unwrap_or(MAX_PAGE).clamp(1, MAX_PAGE);
    if !q.watch {
        let (store, t) = (s.store.clone(), tenant.clone());
        let after = q.after;
        let entries = tokio::task::spawn_blocking(move || {
            read(&store, &mut Uids::default(), after, t.as_deref(), limit)
        })
        .await?
        .map_err(ApiErr::from)?;
        let cursor = entries.last().map_or(q.after, |e| e.cursor);
        let events: Vec<Value> = entries.iter().map(|e| e.cloud_event(origin())).collect();
        return Ok(axum::Json(json!({"events": events, "cursor": cursor})).into_response());
    }
    let store = s.store.clone();
    let mut wake = store.subscribe();
    let (tx, rx) = tokio::sync::mpsc::channel::<axum::body::Bytes>(64);
    tokio::spawn(async move {
        let mut after = q.after;
        let mut uids = Uids::default();
        loop {
            loop {
                let (st, t) = (store.clone(), tenant.clone());
                let mut u = std::mem::take(&mut uids);
                let r = tokio::task::spawn_blocking(move || {
                    let r = read(&st, &mut u, after, t.as_deref(), MAX_PAGE);
                    (r, u)
                })
                .await;
                let Ok((Ok(entries), u)) = r else { return };
                uids = u;
                let full = entries.len() as i64 == MAX_PAGE;
                for e in entries {
                    after = e.cursor;
                    if tx.send(line(&e.cloud_event(origin()))).await.is_err() {
                        return;
                    }
                }
                if !full {
                    break;
                }
            }
            match tokio::time::timeout(KEEPALIVE, wake.recv()).await {
                Ok(Ok(_)) | Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) => {}
                Ok(Err(_)) => return,
                Err(_) => {
                    if tx
                        .send(line(&json!({"type": "keepalive", "cursor": after})))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        }
    });
    let body = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|b| (Ok::<_, std::io::Error>(b), rx))
    });
    Ok((
        [(axum::http::header::CONTENT_TYPE, "application/x-ndjson")],
        axum::body::Body::from_stream(body),
    )
        .into_response())
}

/// Delivers every agent journal entry after the cursor in `cursor_file`, `batch` at a time and in
/// order, moving the cursor only once `deliver` succeeds: at least once, across restarts.
/// `deliver` answers `Ok(false)` when the receiver takes no entries yet; it is asked again later.
pub async fn pump<F, Fut>(store: Arc<Store>, cursor_file: PathBuf, batch: i64, deliver: F)
where
    F: Fn(Vec<Entry>) -> Fut,
    Fut: std::future::Future<Output = Result<bool, String>>,
{
    let mut after = std::fs::read_to_string(&cursor_file)
        .ok()
        .and_then(|c| c.trim().parse().ok())
        .unwrap_or(0);
    let mut wake = store.subscribe();
    let mut uids = Uids::default();
    let mut delay = Duration::from_secs(1);
    loop {
        let (st, mut u) = (store.clone(), std::mem::take(&mut uids));
        let page = tokio::task::spawn_blocking(move || {
            let r = read(&st, &mut u, after, None, batch.clamp(1, MAX_PAGE));
            (r, u)
        })
        .await;
        let entries = match page {
            Ok((Ok(es), u)) => {
                uids = u;
                es
            }
            Ok((Err(e), u)) => {
                uids = u;
                tracing::warn!(error = %e, "journal export: could not read the journal");
                tokio::time::sleep(delay).await;
                continue;
            }
            Err(_) => return,
        };
        let Some(last) = entries.last().map(|e| e.cursor) else {
            // Woken by any write; the timeout only bounds a missed wake-up (a lagged receiver).
            let _ = tokio::time::timeout(KEEPALIVE, wake.recv()).await;
            continue;
        };
        match deliver(entries).await {
            Ok(true) => {
                after = last;
                delay = Duration::from_secs(1);
                if let Err(e) = write_cursor(&cursor_file, after) {
                    tracing::warn!(error = %e, file = %cursor_file.display(), "journal export: cursor not saved; a restart resends");
                }
            }
            Ok(false) => tokio::time::sleep(Duration::from_secs(60)).await,
            Err(e) => {
                tracing::warn!(error = %e, retry_in = ?delay, "journal export failed");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(60));
            }
        }
    }
}

/// Replaces the cursor file whole, so a crash leaves the old cursor or the new one.
fn write_cursor(file: &std::path::Path, cursor: i64) -> std::io::Result<()> {
    let tmp = file.with_extension("tmp");
    std::fs::write(&tmp, cursor.to_string())?;
    std::fs::rename(&tmp, file)
}

fn line(v: &Value) -> axum::body::Bytes {
    let mut b = serde_json::to_vec(v).unwrap_or_default();
    b.push(b'\n');
    axum::body::Bytes::from(b)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use basera_store::{Apply, Key, NewEvent};
    use std::collections::BTreeMap;
    use std::sync::atomic::Ordering;

    fn agent(s: &Store, tenant: &str, name: &str, cluster_uid: Option<&str>) -> String {
        let mut labels = BTreeMap::new();
        if let Some(u) = cluster_uid {
            labels.insert(UID_LABEL.to_owned(), u.to_owned());
        }
        let (o, _) = s
            .apply(Apply {
                key: Key {
                    tenant,
                    group: basera_api::GROUP,
                    kind: "Agent",
                    name,
                },
                api_version: "basera.dev/v1alpha1",
                spec: &json!({"class": "default"}),
                labels: &labels,
                initial_status: json!({"phase": "Created"}),
                expected_rv: None,
                principal: "test",
                uid: None,
            })
            .unwrap();
        o.metadata.uid.unwrap()
    }

    fn note(s: &Store, tenant: &str, name: &str, uid: &str, kind: &str, principal: &str) {
        s.append(NewEvent {
            key: Key {
                tenant,
                group: basera_api::GROUP,
                kind: "Agent",
                name,
            },
            uid,
            event_type: kind,
            principal,
            payload: &json!({"tool": "exec"}),
        })
        .unwrap();
    }

    #[test]
    fn entries_carry_who_what_and_a_gapless_per_agent_seq() {
        let s = Store::open_in_memory().unwrap();
        let a = agent(&s, "acme", "a", None);
        note(&s, "acme", "a", &a, "tool_call", "user:alice");
        let b = agent(&s, "globex", "b", None);
        note(&s, "acme", "a", &a, "tool_result", "user:alice");
        let mut u = Uids::default();
        let all = read(&s, &mut u, 0, None, 100).unwrap();
        assert_eq!(all.len(), 4);
        let a_seqs: Vec<i64> = all.iter().filter(|e| e.uid == a).map(|e| e.seq).collect();
        assert_eq!(a_seqs, [1, 2, 3]);
        let call = &all[1];
        assert_eq!(
            (
                call.kind.as_str(),
                call.principal.as_str(),
                call.agent.as_str()
            ),
            ("tool_call", "user:alice", "a")
        );
        assert_eq!(call.detail["tool"], "exec");
        assert!(all.windows(2).all(|w| w[0].cursor < w[1].cursor));
        let rest = read(&s, &mut u, all[1].cursor, None, 100).unwrap();
        assert_eq!(rest.len(), 2);
        let globex = read(&s, &mut u, 0, Some("globex"), 100).unwrap();
        assert_eq!(globex.len(), 1);
        assert_eq!(globex[0].uid, b);
        let v = serde_json::to_value(call).unwrap();
        for k in [
            "agent",
            "uid",
            "tenant",
            "seq",
            "at",
            "type",
            "principal",
            "detail",
        ] {
            assert!(v.get(k).is_some(), "{k} missing: {v}");
        }
    }

    #[tokio::test]
    async fn the_pump_delivers_in_order_at_least_once_and_resumes_from_its_cursor() {
        let s = Arc::new(Store::open_in_memory().unwrap());
        let a = agent(&s, "acme", "a", None);
        note(&s, "acme", "a", &a, "tool_call", "user:alice");
        note(&s, "acme", "a", &a, "tool_result", "user:alice");
        let dir = tempfile::tempdir().unwrap();
        let cursor = dir.path().join("export.cursor");
        let got = Arc::new(std::sync::Mutex::new(Vec::<Entry>::new()));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let run = |got: Arc<std::sync::Mutex<Vec<Entry>>>, fail_first: bool| {
            let calls = calls.clone();
            tokio::spawn(pump(s.clone(), cursor.clone(), 2, move |es| {
                let (got, calls) = (got.clone(), calls.clone());
                async move {
                    if fail_first && calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Err("receiver down".into());
                    }
                    got.lock().unwrap().extend(es);
                    Ok(true)
                }
            }))
        };
        let wait_for = |got: Arc<std::sync::Mutex<Vec<Entry>>>, n: usize| async move {
            for _ in 0..500 {
                if got.lock().unwrap().len() >= n {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("only {:?}", got.lock().unwrap());
        };
        let task = run(got.clone(), true);
        wait_for(got.clone(), 3).await;
        note(&s, "acme", "a", &a, "tool_call", "user:bob");
        wait_for(got.clone(), 4).await;
        task.abort();
        let seqs: Vec<i64> = got.lock().unwrap().iter().map(|e| e.seq).collect();
        assert_eq!(seqs, [1, 2, 3, 4], "in order, the failed batch retried");
        let last = got.lock().unwrap()[3].cursor;
        assert_eq!(
            std::fs::read_to_string(&cursor).unwrap().trim(),
            last.to_string()
        );

        // A restart starts after what was delivered.
        note(&s, "acme", "a", &a, "tool_result", "user:bob");
        let again = Arc::new(std::sync::Mutex::new(Vec::new()));
        let task = run(again.clone(), false);
        wait_for(again.clone(), 1).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        task.abort();
        let seqs: Vec<i64> = again.lock().unwrap().iter().map(|e| e.seq).collect();
        assert_eq!(seqs, [5]);
    }

    #[test]
    fn a_chunk_exports_the_cluster_uid_even_after_deletion() {
        let s = Store::open_in_memory().unwrap();
        let local = agent(&s, "acme", "c", Some("cluster-uid-1"));
        note(&s, "acme", "c", &local, "tool_call", "router");
        s.delete(
            Key {
                tenant: "acme",
                group: basera_api::GROUP,
                kind: "Agent",
                name: "c",
            },
            None,
            "test",
        )
        .unwrap();
        // A reader that starts after the applied entry, once the agent is gone: the deletion
        // entry still names the cluster uid, for the entries before it too.
        let first = read(&s, &mut Uids::default(), 0, None, 1).unwrap();
        let later = read(&s, &mut Uids::default(), first[0].cursor, None, 100).unwrap();
        assert_eq!(later.len(), 2);
        let cluster = |es: &[Entry]| {
            es.iter()
                .all(|e| e.cluster_uid.as_deref() == Some("cluster-uid-1") && e.uid == local)
        };
        assert!(cluster(&later), "{later:?}");
        let all = read(&s, &mut Uids::default(), 0, None, 100).unwrap();
        assert!(cluster(&all), "{all:?}");

        // The agent moves back here: a new local uid, so its restarted seqs are new keys.
        let again = agent(&s, "acme", "c", Some("cluster-uid-1"));
        note(&s, "acme", "c", &again, "tool_call", "router");
        let all = read(&s, &mut Uids::default(), 0, None, 100).unwrap();
        let keys: std::collections::HashSet<(String, i64)> =
            all.iter().map(|e| (e.uid.clone(), e.seq)).collect();
        assert_eq!(keys.len(), all.len(), "(uid, seq) never repeats: {all:?}");
        assert!(
            all.iter()
                .all(|e| e.cluster_uid.as_deref() == Some("cluster-uid-1"))
        );
        let plain = read(&s, &mut Uids::default(), 0, Some("nobody"), 100).unwrap();
        assert!(plain.is_empty());
    }
}
