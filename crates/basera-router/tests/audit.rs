#![allow(clippy::unwrap_used)]
mod common;
use basera_cluster::{ClusterStore, PoolRow, Tenancy};
use basera_router::events::WebhookSink;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Kept = Arc<Mutex<Vec<([String; 3], Vec<u8>)>>>;

/// A webhook receiver keeping each body with its signature.
async fn receiver() -> (String, Kept) {
    let kept: Kept = Arc::default();
    let keep = kept.clone();
    let app = axum::Router::new().route(
        "/hook",
        axum::routing::post(move |h: axum::http::HeaderMap, b: axum::body::Bytes| {
            let keep = keep.clone();
            async move {
                let get = |k: &str| {
                    h.get(k)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_owned()
                };
                let headers = [
                    get("webhook-id"),
                    get("webhook-timestamp"),
                    get("webhook-signature"),
                ];
                keep.lock().unwrap().push((headers, b.to_vec()));
                axum::http::StatusCode::OK
            }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (url, kept)
}

fn entry(tenant: &str, agent: &str, uid: &str, seq: i64) -> Value {
    json!({"tenant": tenant, "agent": agent, "uid": uid, "seq": seq,
           "at": "2026-12-01T00:00:00Z", "type": "tool_call",
           "principal": r#"{"id":"user:alice","kind":"user","extra":{"team":"red"}}"#,
           "detail": {"tool": "exec"}})
}

async fn ship(h: &common::Harness, pool: &str, entries: Vec<Value>) -> reqwest::Response {
    h.http
        .post(format!("{}/cluster/v1/audit/ship", h.base))
        .header("x-basera-pool", pool)
        .header("x-basera-cluster-secret", common::pool_secret(pool))
        .json(&json!({ "entries": entries }))
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn journals_are_off_unless_the_routers_keep_them() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let r = ship(&h, "default", vec![entry("acme", "a", "u1", 1)]).await;
    assert_eq!(r.status(), 404);
    assert_eq!(r.json::<Value>().await.unwrap()["code"], "audit_off");
    assert_eq!(h.get_path("/cluster/v1/audit").await.status(), 404);
}

#[tokio::test]
async fn shipped_journals_are_kept_once_read_by_tenant_and_delivered_signed() {
    let (url, kept) = receiver().await;
    let sink = WebhookSink::new("audit", &url, Some("hook-secret".into()))
        .unwrap()
        .with_journal(true);
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
        c.audit = true;
        c.event_sinks = vec![Arc::new(sink)];
    })
    .await
    else {
        return;
    };
    let batch = vec![
        entry("acme", "a", "u1", 1),
        entry("acme", "a", "u1", 2),
        entry("globex", "b", "u2", 1),
    ];
    let r = ship(&h, "default", batch.clone()).await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.json::<Value>().await.unwrap()["stored"], 3);
    // A chunk retrying after a lost answer adds nothing.
    let r = ship(&h, "default", batch).await;
    assert_eq!(r.json::<Value>().await.unwrap()["stored"], 0);

    // The settled frontier catches up within a moment.
    let mut page = Value::Null;
    for _ in 0..100 {
        page = h.get_path("/cluster/v1/audit").await.json().await.unwrap();
        if page["events"].as_array().map(Vec::len) == Some(3) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let events = page["events"].as_array().unwrap();
    assert_eq!(events.len(), 3, "{page}");
    assert_eq!(events[0]["id"], "u1:1");
    assert_eq!(events[0]["source"], "basera://basera/acme/a");
    assert_eq!(events[0]["type"], "dev.basera.agent.tool_call");
    assert_eq!(events[0]["data"]["principal"]["id"], "user:alice");
    assert_eq!(events[0]["data"]["principal"]["extra"]["team"], "red");
    let acme: Value = h
        .http
        .get(format!("{}/cluster/v1/audit", h.base))
        .bearer_auth(&h.tokens["acme"])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(acme["events"].as_array().unwrap().len(), 2, "{acme}");
    let other = h
        .http
        .get(format!("{}/cluster/v1/audit?tenant=acme", h.base))
        .bearer_auth(&h.tokens["globex"])
        .send()
        .await
        .unwrap();
    assert_eq!(other.status(), 403);

    let mut got: Vec<Value> = vec![];
    for _ in 0..100 {
        got = kept
            .lock()
            .unwrap()
            .iter()
            .filter(|([id, ..], _)| id.starts_with("audit-"))
            .flat_map(|(_, b)| serde_json::from_slice::<Vec<Value>>(b).unwrap())
            .collect();
        if got.len() == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(got.len(), 3);
    assert!(got.iter().all(|e| e["specversion"] == "1.0"), "{got:?}");
    let ([id, ts, sig], body) = kept
        .lock()
        .unwrap()
        .iter()
        .find(|([id, ..], _)| id.starts_with("audit-"))
        .cloned()
        .unwrap();
    assert_eq!(
        sig,
        basera_core::webhooks::sign("hook-secret", &id, ts.parse().unwrap(), &body)
    );
}

#[tokio::test]
async fn a_dedicated_pool_ships_only_its_tenants_entries() {
    let pools = [PoolRow {
        id: "org-a".into(),
        tenancy: Tenancy::Dedicated,
        tenant: Some("org-a".into()),
        tiers: vec![],
    }];
    let Some(h) = common::harness_full(
        &[("a1", 8, "org-a")],
        &pools,
        Duration::from_secs(30),
        |c| {
            c.audit = true;
        },
    )
    .await
    else {
        return;
    };
    let r = ship(&h, "org-a", vec![entry("acme", "x", "u9", 1)]).await;
    assert_eq!(r.status(), 403);
    let r = ship(&h, "org-a", vec![entry("org-a", "x", "u9", 1)]).await;
    assert_eq!(r.status(), 200);
    assert_eq!(h.store.journal_after(0, None, 10).await.unwrap().len(), 1);
}

#[tokio::test]
async fn stats_come_from_the_chunk_and_never_wake_an_agent() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let stats = |name: &'static str| {
        let h = &h;
        async move {
            h.http
                .get(format!(
                    "{}/apis/basera.dev/v1alpha1/agents/{name}/stats",
                    h.base
                ))
                .bearer_auth(&h.tokens["acme"])
                .send()
                .await
                .unwrap()
        }
    };
    let r = stats("a").await;
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(
        (v["chunk"].as_str(), v["cpu_seconds"].as_f64()),
        (Some("c1"), Some(2.5))
    );
    assert_eq!(stats("nope").await.status(), 404);

    // Its chunk is lost for good: nothing runs it, and stats don't wake it.
    let at = h.where_is("acme", "a").await;
    h.lose(&at).await;
    h.router.refresh_chunks().await.unwrap();
    let v: Value = stats("a").await.json().await.unwrap();
    assert_eq!(v["running"], false, "{v}");
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.chunk_id.as_deref(), Some(at.as_str()), "not woken");
}

#[tokio::test]
async fn an_admin_names_the_principal_and_a_tenant_may_not() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let call = |who: &'static str, named: &'static str| {
        let h = &h;
        async move {
            h.http
                .post(format!(
                    "{}/apis/basera.dev/v1alpha1/agents/a/tools/exec",
                    h.base
                ))
                .bearer_auth(&h.tokens[who])
                .header("x-basera-principal", named)
                .json(&json!({"program": "true"}))
                .send()
                .await
                .unwrap()
        }
    };
    let r = call("admin", "user:alice").await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.json::<Value>().await.unwrap()["principal"], "user:alice");
    // With details: the chunk receives them, ready for its journal.
    let r = call(
        "admin",
        r#"{"id":"u-7","kind":"user","extra":{"team":"red"}}"#,
    )
    .await;
    assert_eq!(r.status(), 200);
    let fwd = r.json::<Value>().await.unwrap()["principal"]
        .as_str()
        .unwrap()
        .to_owned();
    let p = basera_core::audit::Principal::decode(&fwd);
    assert_eq!((p.id.as_str(), p.extra["team"].as_str()), ("u-7", "red"));
    let r = call("admin", r#"{"id":"u-7","extra":{"k":1}}"#).await;
    assert_eq!(r.status(), 400);
    let r = call("acme", "user:alice").await;
    assert_eq!(r.status(), 403);
    assert_eq!(
        r.json::<Value>().await.unwrap()["code"],
        "principal_not_allowed"
    );
}
