//! Preview ports through routers: the cluster store owns slugs, a slug host or a path reaches the
//! agent's chunk (waking the agent, following a move), and the route feed carries port routes.
#![allow(clippy::unwrap_used)]
mod common;
use basera_cluster::ClusterStore;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::time::Duration;
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};

const A: &str = "/apis/basera.dev/v1alpha1/agents";

/// Writes the agent with these `spec.ports`, the one way to expose ports.
async fn with_ports(
    h: &common::Harness,
    tenant: &str,
    name: &str,
    ports: Value,
) -> reqwest::Response {
    h.put(
        tenant,
        name,
        json!({"spec": {"state": "Running", "ports": ports}}),
    )
    .await
}

async fn by_slug(
    h: &common::Harness,
    slug: &str,
    path: &str,
    token: Option<&str>,
) -> reqwest::Response {
    let mut req = h
        .http
        .get(format!("{}{path}", h.base))
        .header("host", format!("{slug}.preview.test"));
    if let Some(t) = token {
        req = req.bearer_auth(t);
    }
    req.send().await.unwrap()
}

#[tokio::test]
async fn slugs_are_claimed_in_the_store_before_a_chunk_hears_of_them() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let r = with_ports(
        &h,
        "acme",
        "web",
        json!([{"port": 8000, "slug": "docs"}, {"port": 3000}]),
    )
    .await;
    assert_eq!(r.status(), 201);
    let row = h.store.port("docs").await.unwrap().unwrap();
    assert_eq!((row.tenant.as_str(), row.port), ("acme", 8000));
    let list: Value = h
        .http
        .get(format!("{}{A}/web/ports", h.base))
        .bearer_auth(&h.tokens["acme"])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // A default slug is the same one a chunk would derive.
    let derived = basera_api::ports::default_slug("acme", "web", 3000);
    assert_eq!(
        list["items"],
        json!([
            {"port": 8000, "slug": "docs", "public": false, "url": "https://docs.preview.test"},
            {"port": 3000, "slug": derived, "public": false, "url": format!("https://{derived}.preview.test")},
        ]),
        "{list}"
    );
    // Another agent can't take the slug, at create or by an update, and its chunk never hears of it.
    let taken = with_ports(&h, "globex", "web", json!([{"port": 80, "slug": "docs"}])).await;
    assert_eq!(taken.status(), 409);
    assert!(!h.chunk("c1").holds("globex", "web"));
    assert_eq!(
        with_ports(&h, "globex", "web", json!([])).await.status(),
        201
    );
    let taken = with_ports(&h, "globex", "web", json!([{"port": 80, "slug": "docs"}])).await;
    assert_eq!(taken.status(), 409);
    assert_eq!(h.store.port("docs").await.unwrap().unwrap().tenant, "acme");
    let bad = with_ports(&h, "acme", "web", json!([{"port": 3128}])).await;
    assert_eq!(bad.status(), 422);
    // Dropping a port frees its slug.
    assert_eq!(with_ports(&h, "acme", "web", json!([])).await.status(), 200);
    assert!(h.store.port("docs").await.unwrap().is_none());
    assert_eq!(
        with_ports(&h, "globex", "web", json!([{"port": 80, "slug": "docs"}]))
            .await
            .status(),
        200
    );
}

#[tokio::test]
async fn a_slug_host_reaches_the_agents_chunk_with_the_callers_auth() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    with_ports(
        &h,
        "acme",
        "web",
        json!([{"port": 8000, "slug": "docs"}, {"port": 8001, "slug": "open", "public": true}]),
    )
    .await;
    let r = by_slug(&h, "docs", "/a/b?x=1", None).await;
    assert_eq!(r.status(), 401, "a private port needs a token");
    let r = by_slug(&h, "docs", "/a/b?x=1", Some(&h.tokens["globex"])).await;
    assert_eq!(
        r.status(),
        404,
        "another tenant's slug does not exist for it"
    );
    let r = by_slug(&h, "docs", "/a/b?x=1", Some(&h.tokens["acme"])).await;
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["chunk"], "c1");
    assert_eq!(v["tenant"], "acme");
    assert_eq!(v["uri"], format!("{A}/web/ports/8000/proxy/a/b?x=1"));
    assert_eq!(v["forwarded_host"], "docs.preview.test");
    assert_eq!(
        v["authorization"],
        Value::Null,
        "the token stays at the router"
    );
    let r = by_slug(&h, "open", "/", Some("app-token")).await;
    assert_eq!(r.status(), 200, "a public port takes no Basera token");
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["uri"], format!("{A}/web/ports/8001/proxy/"));
    assert_eq!(v["principal"], "public");
    assert_eq!(
        v["forwarded_authorization"], "Bearer app-token",
        "the app's own auth goes along"
    );
    let r = by_slug(&h, "open", "/?next=%2Fhome", Some(&h.tokens["acme"])).await;
    assert_eq!(
        r.status(),
        200,
        "an encoded slash in the query is the app's business"
    );
    let v: Value = r.json().await.unwrap();
    assert_eq!(
        v["forwarded_authorization"],
        Value::Null,
        "a Basera token never goes along"
    );
    assert_eq!(
        by_slug(&h, "nope", "/", Some(&h.tokens["acme"]))
            .await
            .status(),
        404
    );
    assert_eq!(
        by_slug(&h, "docs", "/a%2f..%2ftools", Some(&h.tokens["acme"]))
            .await
            .status(),
        400
    );
    // By path, as any agent call.
    let r = h
        .http
        .post(format!("{}{A}/web/ports/8000/proxy/p", h.base))
        .bearer_auth(&h.tokens["acme"])
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.json::<Value>().await.unwrap()["method"], "POST");
    // A body too big to buffer streams with its length: servers that read by it get it all.
    let r = h
        .http
        .post(format!("{}{A}/web/ports/8000/proxy/up", h.base))
        .bearer_auth(&h.tokens["acme"])
        .body(vec![b'y'; 2 << 20])
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert!(
        r.headers().contains_key("content-length"),
        "an answer keeps its length: {:?}",
        r.headers()
    );
    let v = r.json::<Value>().await.unwrap();
    assert_eq!(v["content_length"], "2097152", "{v}");
    assert_eq!(v["received"], 2 << 20, "{v}");
    assert_eq!(v["chunked"], false, "{v}");
}

#[tokio::test]
async fn websockets_are_spliced_through_a_slug() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    with_ports(
        &h,
        "acme",
        "web",
        json!([{"port": 8000, "slug": "live", "public": true}]),
    )
    .await;
    let mut req = format!("{}/ws", h.base.replace("http", "ws"))
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("host", "live.preview.test".parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    ws.send(Message::Text("hi".into())).await.unwrap();
    assert_eq!(
        ws.next().await.unwrap().unwrap(),
        Message::Text("c1: hi".into())
    );
}

#[tokio::test]
async fn a_slug_wakes_an_agent_from_a_lost_chunk_and_follows_it() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    with_ports(
        &h,
        "acme",
        "web",
        json!([{"port": 8000, "slug": "docs", "public": true}]),
    )
    .await;
    assert_eq!(
        h.put("acme", "web", json!({"spec": {"state": "Suspended", "ports": [{"port": 8000, "slug": "docs", "public": true}]}}))
            .await
            .status(),
        200
    );
    common::record(&h.store, "acme", "web", 1).await;
    let lost = h.where_is("acme", "web").await;
    h.lose(&lost).await;
    h.router.refresh_chunks().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let r = by_slug(&h, "docs", "/", None).await;
    assert_eq!(r.status(), 200, "{:?}", r.text().await);
    let other = if lost == "c1" { "c2" } else { "c1" };
    assert_eq!(
        h.chunk(other).restores().len(),
        1,
        "woken from its snapshot"
    );
    let r = by_slug(&h, "docs", "/", None).await;
    assert_eq!(r.json::<Value>().await.unwrap()["chunk"], other);
    let row = h.store.agent("acme", "web").await.unwrap().unwrap();
    assert_eq!(
        row.spec["ports"][0]["slug"], "docs",
        "the ports moved with the agent"
    );
}

#[tokio::test]
async fn the_route_feed_carries_port_routes() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    with_ports(&h, "acme", "web", json!([{"port": 8000, "slug": "docs"}])).await;
    let resp = h
        .http
        .get(format!("{}/cluster/v1/routes", h.base))
        .bearer_auth(&h.tokens["admin"])
        .send()
        .await
        .unwrap();
    let mut stream = resp.bytes_stream();
    let mut buf = String::new();
    let mut lines: Vec<Value> = vec![];
    let mut exposed = false;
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
            if !lines.is_empty() && !exposed {
                exposed = true;
                with_ports(&h, "acme", "web", json!([{"port": 8000, "slug": "docs"}, {"port": 3000, "slug": "app", "public": true}])).await;
            }
            if lines
                .iter()
                .any(|l| l["ports"].as_array().is_some_and(|p| p.len() == 2))
            {
                return;
            }
        }
    })
    .await;
    let sync = &lines[0];
    assert_eq!(
        sync["routes"][0]["ports"],
        json!([{"slug": "docs", "port": 8000, "public": false, "path": format!("{A}/web/ports/8000/proxy")}]),
        "{sync}"
    );
    // Events from before the sync may replay first; the port change ends as an upsert.
    let upsert = lines.last().unwrap();
    assert_eq!(upsert["type"], "upsert", "{lines:?}");
    assert_eq!(upsert["ports"].as_array().unwrap().len(), 2, "{upsert}");
    assert_eq!(upsert["ports"][1]["slug"], "app");
}
