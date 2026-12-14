#![allow(clippy::unwrap_used, clippy::panic)]
mod common;
use basera_cluster::ClusterStore;
use basera_router::events::WebhookSink;
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Signature header and body of every request a receiver kept.
type Kept = Arc<Mutex<Vec<([String; 4], Vec<u8>)>>>;

/// A webhook receiver that refuses its first `fail` requests, then keeps every body.
struct Receiver {
    url: String,
    bodies: Kept,
}

async fn receiver(fail: usize) -> Receiver {
    let bodies: Kept = Arc::default();
    let left = Arc::new(AtomicUsize::new(fail));
    let keep = bodies.clone();
    let app = axum::Router::new().route(
        "/hook",
        axum::routing::post(move |h: axum::http::HeaderMap, b: axum::body::Bytes| {
            let (keep, left) = (keep.clone(), left.clone());
            async move {
                if left.load(Ordering::SeqCst) > 0 {
                    left.fetch_sub(1, Ordering::SeqCst);
                    return axum::http::StatusCode::SERVICE_UNAVAILABLE;
                }
                let get = |k: &str| {
                    h.get(k)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_owned()
                };
                let sig = [
                    get("webhook-id"),
                    get("webhook-timestamp"),
                    get("webhook-signature"),
                    get("content-type"),
                ];
                keep.lock().unwrap().push((sig, b.to_vec()));
                axum::http::StatusCode::OK
            }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    Receiver { url, bodies }
}

fn delivered(r: &Receiver) -> Vec<Value> {
    r.bodies
        .lock()
        .unwrap()
        .iter()
        .flat_map(|(_, b)| {
            serde_json::from_slice::<Vec<Value>>(b)
                .unwrap()
                .into_iter()
                .map(|e| {
                    assert_eq!(e["specversion"], "1.0", "{e}");
                    assert_eq!(e["id"], e["data"]["id"].to_string(), "{e}");
                    assert_eq!(
                        e["type"],
                        format!("dev.basera.agent.{}", e["data"]["kind"].as_str().unwrap())
                    );
                    assert_eq!(
                        e["source"],
                        format!(
                            "basera://basera/{}/{}",
                            e["data"]["tenant"].as_str().unwrap(),
                            e["data"]["name"].as_str().unwrap()
                        )
                    );
                    assert_eq!(e["subject"], e["data"]["name"]);
                    e["data"].clone()
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn a_webhook_gets_every_event_in_order_even_after_failures() {
    let hook = receiver(3).await;
    let sink = WebhookSink::new("audit", &hook.url, Some("hook-secret".into())).unwrap();
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
        c.event_sinks = vec![Arc::new(sink)];
    })
    .await
    else {
        return;
    };
    let spec = |s: &str| json!({"spec": {"state": s}});
    assert_eq!(h.put("acme", "a", spec("Running")).await.status(), 201);
    assert_eq!(h.put("acme", "a", spec("Suspended")).await.status(), 200);
    assert_eq!(h.delete("acme", "a").await.status(), 200);
    // The receiver keeps a batch before answering, and the sink moves its cursor only after
    // the answer: wait for both. Three refusals back off 1 + 2 + 4 s first.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let (kinds, ids) = loop {
        let events = delivered(&hook);
        let kinds: Vec<String> = events
            .iter()
            .map(|e| e["kind"].as_str().unwrap().to_owned())
            .collect();
        let ids: Vec<i64> = events.iter().map(|e| e["id"].as_i64().unwrap()).collect();
        let cursor = h.store.sink_cursor("audit").await.unwrap();
        if (kinds.len() >= 4 && ids.last() == Some(&cursor))
            || tokio::time::Instant::now() >= deadline
        {
            break (kinds, ids);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(kinds, vec!["created", "running", "suspended", "deleted"]);
    assert!(
        ids.windows(2).all(|w| w[0] < w[1]),
        "in order, no repeats: {ids:?}"
    );
    // Signed the Standard Webhooks way with the sink's secret, over the exact body.
    let ([id, ts, sig, ctype], body) = hook.bodies.lock().unwrap()[0].clone();
    assert_eq!(
        sig,
        basera_core::webhooks::sign("hook-secret", &id, ts.parse().unwrap(), &body)
    );
    assert!(id.starts_with("events-"), "{id}");
    assert_eq!(ctype, "application/cloudevents-batch+json");
    assert_eq!(
        h.store.sink_cursor("audit").await.unwrap(),
        *ids.last().unwrap()
    );
}

async fn events(h: &common::Harness, who: &str, query: &str) -> reqwest::Response {
    h.http
        .get(format!("{}/cluster/v1/events{query}", h.base))
        .bearer_auth(&h.tokens[who])
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn each_tenant_sees_only_its_own_events() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    assert_eq!(
        h.put("globex", "b", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    let names = |v: Value| -> Vec<String> {
        v["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                format!(
                    "{}/{}",
                    e["tenant"].as_str().unwrap(),
                    e["name"].as_str().unwrap()
                )
            })
            .collect()
    };
    let acme = names(events(&h, "acme", "?after=0").await.json().await.unwrap());
    assert!(
        !acme.is_empty() && acme.iter().all(|n| n == "acme/a"),
        "{acme:?}"
    );
    let globex = names(events(&h, "globex", "?after=0").await.json().await.unwrap());
    assert!(globex.iter().all(|n| n == "globex/b"), "{globex:?}");
    // A tenant can't ask for another's; a platform admin can.
    assert_eq!(events(&h, "acme", "?tenant=globex").await.status(), 403);
    let admin = names(
        events(&h, "admin", "?tenant=globex")
            .await
            .json()
            .await
            .unwrap(),
    );
    assert!(!admin.is_empty() && admin.iter().all(|n| n == "globex/b"));
}

#[tokio::test]
async fn watching_streams_new_events() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let resp = events(&h, "acme", "?after=0&watch=true").await;
    assert_eq!(resp.status(), 200);
    let mut stream = resp.bytes_stream();
    assert_eq!(
        h.put("acme", "w", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let mut buf = String::new();
    let got = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(chunk) = stream.next().await {
            buf.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
            if buf.contains("\"running\"") {
                return true;
            }
        }
        false
    })
    .await;
    assert!(matches!(got, Ok(true)), "{buf}");
    assert!(
        buf.lines()
            .all(|l| serde_json::from_str::<Value>(l).is_ok()),
        "NDJSON: {buf}"
    );
}

#[tokio::test]
async fn an_old_cursor_must_resync() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    for n in ["a", "b"] {
        h.put("acme", n, json!({"spec": {"state": "Running"}}))
            .await;
    }
    let first = h.store.events_after(0, None, 1).await.unwrap()[0].id;
    h.store
        .exec_for_tests("delete from outbox where id <= $1", &[&(first + 1)])
        .await
        .unwrap();
    let r = events(&h, "acme", &format!("?after={first}")).await;
    assert_eq!(r.status(), 410);
    assert_eq!(r.json::<Value>().await.unwrap()["code"], "resync");
}

async fn feed_lines(
    h: &common::Harness,
    who: &str,
    query: &str,
    until: impl Fn(&[Value]) -> bool,
) -> Vec<Value> {
    let resp = h
        .http
        .get(format!("{}/cluster/v1/routes{query}", h.base))
        .bearer_auth(&h.tokens[who])
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let mut stream = resp.bytes_stream();
    let mut buf = String::new();
    let mut lines = vec![];
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(chunk) = stream.next().await {
            buf.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
            while let Some(i) = buf.find('\n') {
                let line: String = buf.drain(..=i).collect();
                let v: Value = serde_json::from_str(line.trim()).unwrap();
                if v["type"] != "keepalive" {
                    lines.push(v);
                }
            }
            if until(&lines) {
                return;
            }
        }
    })
    .await;
    lines
}

#[tokio::test]
async fn the_route_feed_syncs_then_follows_changes() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let forbidden = h
        .http
        .get(format!("{}/cluster/v1/routes", h.base))
        .bearer_auth(&h.tokens["acme"])
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden.status(), 403, "only platform admins get the feed");
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let lines = feed_lines(&h, "admin", "", |l| !l.is_empty()).await;
    let sync = &lines[0];
    assert_eq!(sync["type"], "sync");
    let routes = sync["routes"].as_array().unwrap();
    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0]["name"], "a");
    assert_eq!(routes[0]["endpoint"], h.chunk("c1").endpoint.as_str());
    assert_eq!(
        routes[0]["headers"]["x-basera-cluster-secret"],
        basera_core::cluster::edge_secret(&common::pool_secret("default")).as_str()
    );
    assert_eq!(routes[0]["headers"]["x-basera-tenant"], "acme");
    let version = sync["version"].as_i64().unwrap();
    // Changes since that version: a suspend removes the route, a resume brings it back.
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Suspended"}}))
            .await
            .status(),
        200
    );
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        200
    );
    // Late events can repeat an upsert or a delete; every line is a full state.
    let resumed = |l: &[Value]| {
        let types: Vec<&str> = l.iter().map(|v| v["type"].as_str().unwrap_or("")).collect();
        types.ends_with(&["delete", "upsert"])
    };
    let lines = feed_lines(&h, "admin", &format!("?since={version}"), resumed).await;
    assert!(resumed(&lines), "{lines:?}");
    let mut types: Vec<&str> = lines.iter().map(|l| l["type"].as_str().unwrap()).collect();
    types.dedup();
    assert!(
        types[..types.len() - 2].iter().all(|t| *t == "upsert"),
        "{lines:?}"
    );
    assert!(
        lines
            .iter()
            .all(|l| l["version"].as_i64().unwrap() > version)
    );
    // A version older than what is kept gets a full sync instead.
    h.store
        .exec_for_tests("delete from outbox", &[])
        .await
        .unwrap();
    let lines = feed_lines(&h, "admin", "?since=1", |l| !l.is_empty()).await;
    assert_eq!(lines[0]["type"], "sync");
}

#[tokio::test]
async fn the_route_feed_resyncs_when_a_chunk_comes_back_at_a_new_address() {
    // Keep the controller out: the restart must not be declared a loss meanwhile.
    let Some(h) =
        common::harness_full(&[("c1", 8, "default")], &[], Duration::from_secs(30), |c| {
            c.lost_after = Duration::from_secs(60)
        })
        .await
    else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let resp = h
        .http
        .get(format!("{}/cluster/v1/routes", h.base))
        .bearer_auth(&h.tokens["admin"])
        .send()
        .await
        .unwrap();
    let mut stream = resp.bytes_stream();
    let mut buf = String::new();
    let mut next = async || -> Value {
        loop {
            if let Some(i) = buf.find('\n') {
                let line: String = buf.drain(..=i).collect();
                let v: Value = serde_json::from_str(line.trim()).unwrap();
                if v["type"] != "keepalive" {
                    return v;
                }
                continue;
            }
            let chunk = tokio::time::timeout(Duration::from_secs(10), stream.next())
                .await
                .expect("a line within 10 s")
                .unwrap()
                .unwrap();
            buf.push_str(&String::from_utf8_lossy(&chunk));
        }
    };
    let first = next().await;
    assert_eq!(
        first["routes"][0]["endpoint"],
        h.chunk("c1").endpoint.as_str()
    );
    // The chunk restarts under its id on a new address: no agent event, yet every edge must learn it.
    h.chunk("c1").stopped().await;
    let back = h.add_chunk("c1", 8).await;
    // Late lines of the agent's own start may come first; the resync is what must follow.
    let again = loop {
        let l = next().await;
        if l["type"] == "sync" {
            break l;
        }
    };
    assert_eq!(again["routes"][0]["endpoint"], back.endpoint.as_str());
}

#[tokio::test]
async fn events_are_pruned_without_any_webhook() {
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
        c.event_retention = Duration::ZERO;
    })
    .await
    else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if h.store.events_after(0, None, 10).await.unwrap().is_empty() {
            return;
        }
    }
    panic!("events were never pruned");
}

#[tokio::test]
async fn the_feed_hands_out_a_forward_only_secret() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let lines = feed_lines(&h, "admin", "", |l| !l.is_empty()).await;
    let secret = lines[0]["routes"][0]["headers"]["x-basera-cluster-secret"]
        .as_str()
        .unwrap()
        .to_owned();
    let pool = common::pool_secret("default");
    assert_ne!(secret, pool);
    assert_eq!(secret, basera_core::cluster::edge_secret(&pool));
    // It forwards to chunks, but it is not a chunk's credential: the router refuses it.
    let r = h
        .http
        .post(format!("{}/cluster/v1/lease", h.base))
        .header("x-basera-pool", "default")
        .header("x-basera-cluster-secret", &secret)
        .json(&json!({"id": "evil", "endpoint": "1.2.3.4:1", "capacity":
            {"cpuMillis": 1, "memoryBytes": 1, "cpuOvercommit": 1.0}, "ttlSeconds": 10}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
}
