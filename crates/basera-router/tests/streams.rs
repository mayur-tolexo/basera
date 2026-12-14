//! Exec, attach and file transfer through routers: streams arrive unbuffered, ranged transfers
//! keep their headers, WebSockets are spliced to the agent's chunk, and the gateway serves only
//! tools.
#![allow(clippy::unwrap_used)]
mod common;
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::time::Duration;
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};

const A: &str = "/apis/basera.dev/v1alpha1/agents";

async fn running(h: &common::Harness) {
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
}

#[tokio::test]
async fn streams_pass_through_unbuffered() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    running(&h).await;
    let resp = h
        .http
        .post(format!("{}{A}/a/exec", h.base))
        .bearer_auth(&h.tokens["acme"])
        .json(&json!({"program": "true"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["content-type"], "application/x-ndjson");
    let mut body = resp.bytes_stream();
    let first = tokio::time::timeout(Duration::from_millis(700), body.next())
        .await
        .expect("the first line arrives before the stream ends")
        .unwrap()
        .unwrap();
    assert_eq!(&first[..], b"{\"chunk\":\"c1\"}\n");
    let rest = body.next().await.unwrap().unwrap();
    assert_eq!(&rest[..], b"{\"exit\":0}\n");
}

#[tokio::test]
async fn a_watch_streams_through_unbuffered() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    running(&h).await;
    let resp = h
        .http
        .post(format!("{}{A}/a/files/watch", h.base))
        .bearer_auth(&h.tokens["acme"])
        .json(&json!({"path": "src", "recursive": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["content-type"], "application/x-ndjson");
    let mut body = resp.bytes_stream();
    let first = tokio::time::timeout(Duration::from_millis(700), body.next())
        .await
        .expect("each line arrives as the chunk sends it")
        .unwrap()
        .unwrap();
    assert_eq!(&first[..], b"{\"chunk\":\"c1\"}\n");
}

#[tokio::test]
async fn interpreter_context_calls_reach_the_agents_chunk() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    running(&h).await;
    for (method, path) in [
        ("GET", "/interpreters"),
        ("POST", "/interpreters"),
        ("POST", "/interpreters/nb/restart"),
        ("DELETE", "/interpreters/nb"),
    ] {
        let resp = h
            .http
            .request(method.parse().unwrap(), format!("{}{A}/a{path}", h.base))
            .bearer_auth(&h.tokens["acme"])
            .json(&json!({"context_id": "nb"}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "{method} {path}");
        let v: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(
            (
                v["chunk"].as_str(),
                v["method"].as_str(),
                v["path"].as_str()
            ),
            (
                Some("c1"),
                Some(method),
                Some(format!("{A}/a{path}").as_str())
            ),
        );
    }
}

#[tokio::test]
async fn ranged_file_transfers_keep_their_headers() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    running(&h).await;
    let url = format!("{}{A}/a/files/raw?path=f", h.base);
    let head = h
        .http
        .head(&url)
        .bearer_auth(&h.tokens["acme"])
        .send()
        .await
        .unwrap();
    assert_eq!(head.status(), 200);
    assert_eq!(
        head.headers()["content-length"],
        "10",
        "HEAD reports the size"
    );
    let part = h
        .http
        .get(&url)
        .bearer_auth(&h.tokens["acme"])
        .header("range", "bytes=4-")
        .send()
        .await
        .unwrap();
    assert_eq!(part.status(), 206);
    assert_eq!(part.headers()["content-range"], "bytes 4-9/10");
    assert_eq!(&part.bytes().await.unwrap()[..], b"456789");
    let put = h
        .http
        .put(&url)
        .bearer_auth(&h.tokens["acme"])
        .header("content-range", "bytes 4-9/10")
        .body("456789")
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), 200);
    let v: serde_json::Value = put.json().await.unwrap();
    assert_eq!(v, json!({"content_range": "bytes 4-9/10", "chunk": "c1"}));
}

#[tokio::test]
async fn an_oversized_call_is_refused_and_a_big_upload_is_not() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    running(&h).await;
    let big = vec![b' '; 2 << 20];
    let call = h
        .http
        .post(format!("{}{A}/a/tools/exec", h.base))
        .bearer_auth(&h.tokens["acme"])
        .header("content-type", "application/json")
        .body(big.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(call.status(), 413);
    let v: serde_json::Value = call.json().await.unwrap();
    assert_eq!(v["code"], "too_large", "{v}");
    // Decided by the route, not by the agent's name.
    h.put("acme", "ports", json!({"spec": {"state": "Running"}}))
        .await;
    let call = h
        .http
        .post(format!("{}{A}/ports/tools/exec", h.base))
        .bearer_auth(&h.tokens["acme"])
        .body(big.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(call.status(), 413, "an agent named ports");
    let put = h
        .http
        .put(format!("{}{A}/a/files/raw?path=f", h.base))
        .bearer_auth(&h.tokens["acme"])
        .body(big)
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), 200, "raw files stream past the cap");
}

async fn ws(
    url: &str,
    headers: &[(&str, &str)],
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let mut req = url.into_client_request().unwrap();
    for (k, v) in headers {
        let name =
            tokio_tungstenite::tungstenite::http::HeaderName::from_bytes(k.as_bytes()).unwrap();
        req.headers_mut().insert(name, v.parse().unwrap());
    }
    let (s, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    s
}

async fn echo(
    s: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) {
    let first = tokio::time::timeout(Duration::from_secs(5), s.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        first,
        Message::Text("c1".into()),
        "spliced to the agent's chunk"
    );
    s.send(Message::Binary(b"through the router".to_vec().into()))
        .await
        .unwrap();
    let back = tokio::time::timeout(Duration::from_secs(5), s.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(back, Message::Binary(b"through the router".to_vec().into()));
}

#[tokio::test]
async fn websockets_are_spliced_to_the_agents_chunk() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    running(&h).await;
    let url = format!("{}{A}/a/attach", h.base.replacen("http://", "ws://", 1));
    let auth = format!("Bearer {}", h.tokens["acme"]);
    let mut s = ws(&url, &[("authorization", &auth)]).await;
    echo(&mut s).await;
    // Without a token the router refuses before any upgrade.
    let mut req = url.into_client_request().unwrap();
    req.headers_mut().remove("authorization");
    assert!(tokio_tungstenite::connect_async(req).await.is_err());
}

#[tokio::test]
async fn pipe_attaches_and_port_tunnels_are_spliced_to_the_agents_chunk() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    running(&h).await;
    let base = h.base.replacen("http://", "ws://", 1);
    let auth = format!("Bearer {}", h.tokens["acme"]);
    let mut s = ws(
        &format!("{base}{A}/a/attach?pty=false&command=cat&arg=-u"),
        &[("authorization", &auth)],
    )
    .await;
    let first = tokio::time::timeout(Duration::from_secs(5), s.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        first,
        Message::Text("c1 pty=false&command=cat&arg=-u".into()),
        "the query reaches the chunk as sent"
    );
    let mut t = ws(
        &format!("{base}{A}/a/ports/8000/connect"),
        &[("authorization", &auth)],
    )
    .await;
    let Message::Text(hello) = tokio::time::timeout(Duration::from_secs(5), t.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("a text frame first")
    };
    let hello: serde_json::Value = serde_json::from_str(&hello).unwrap();
    assert_eq!(
        (hello["chunk"].as_str(), hello["port"].as_u64()),
        (Some("c1"), Some(8000))
    );
    let uid = basera_cluster::ClusterStore::agent(&*h.store, "acme", "a")
        .await
        .unwrap()
        .unwrap()
        .uid;
    assert_eq!(
        (hello["uid"].as_str(), hello["epoch"].as_str()),
        (Some(uid.as_str()), Some("1")),
        "the chunk is told which agent the tunnel is for"
    );
    t.send(Message::Binary(vec![0, 1, 2, 255].into()))
        .await
        .unwrap();
    let back = tokio::time::timeout(Duration::from_secs(5), t.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(back, Message::Binary(vec![0, 1, 2, 255].into()));
    // Another tenant's token finds no such agent, before any upgrade.
    let other = format!("Bearer {}", h.tokens["globex"]);
    let mut req = format!("{base}{A}/a/ports/8000/connect")
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("authorization", other.parse().unwrap());
    match tokio_tungstenite::connect_async(req).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => assert_eq!(r.status(), 404),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_misdirected_attach_forgets_its_stale_route() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    running(&h).await;
    let from = h.where_is("acme", "a").await;
    let to = if from == "c1" { "c2" } else { "c1" };
    h.move_behind_the_routers_back("acme", "a", &from, to).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    h.router.remember(
        "acme",
        "a",
        basera_router::AgentRoute {
            chunk_id: from.clone(),
            pool: "default".into(),
            endpoint: h.chunk(&from).endpoint.clone(),
            phase: basera_cluster::Phase::Running,
            epoch: 1,
            uid: String::new(),
        },
    );
    let url = format!("{}{A}/a/attach", h.base.replacen("http://", "ws://", 1));
    let auth = format!("Bearer {}", h.tokens["acme"]);
    let mut req = url.as_str().into_client_request().unwrap();
    req.headers_mut()
        .insert("authorization", auth.parse().unwrap());
    // An upgrade can't be resent, so the first attempt fails; the next must not.
    assert!(tokio_tungstenite::connect_async(req).await.is_err());
    let mut s = ws(&url, &[("authorization", &auth)]).await;
    let first = tokio::time::timeout(Duration::from_secs(5), s.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first, Message::Text(to.into()));
}

async fn gateway(h: &common::Harness) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    let app = basera_router::gateway::gateway(
        h.router.clone(),
        basera_router::gateway::GatewayConfig {
            tenant: "acme".into(),
            agent_header: "x-agent".into(),
        },
    );
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    base
}

#[tokio::test]
async fn the_gateway_serves_only_the_tool_protocol() {
    // Tool calls through it are covered in gateway.rs; streams are on the resource API only.
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    running(&h).await;
    let g = gateway(&h).await;
    for path in ["/v1/exec", "/v1/files/raw", "/v1/attach", "/v1/files/read"] {
        let resp = reqwest::Client::new()
            .post(format!("{g}{path}"))
            .header("x-agent", "a")
            .json(&json!({"program": "true"}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 404, "{path}");
    }
}
