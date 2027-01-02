#![allow(clippy::unwrap_used)]
mod common;
use serde_json::{Value, json};

/// The router's gateway listener, for agents of tenant acme named in `x-agent`.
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

async fn call(base: &str, agent: Option<&str>, body: Value) -> reqwest::Response {
    let mut req = reqwest::Client::new()
        .post(format!("{base}/v1/tools/call"))
        .header("x-protocol-version", "3")
        .json(&body);
    if let Some(a) = agent {
        req = req.header("x-agent", a);
    }
    req.send().await.unwrap()
}

#[tokio::test]
async fn gateway_calls_reach_the_agents_chunk() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let g = gateway(&h).await;
    let r = call(
        &g,
        Some("a"),
        json!({"tool": "exec", "args": {"command": ["true"]}}),
    )
    .await;
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["result"]["chunk"], "c1", "{v}");
}

#[tokio::test]
async fn gateway_errors_use_the_protocols_reasons() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let g = gateway(&h).await;
    let r = call(&g, None, json!({"tool": "exec"})).await;
    assert_eq!(r.status(), 403);
    assert_eq!(
        r.json::<Value>().await.unwrap()["reason_code"],
        "permission_denied"
    );
    let r = call(&g, Some("nobody"), json!({"tool": "exec"})).await;
    assert_eq!(r.status(), 404);
    assert_eq!(r.json::<Value>().await.unwrap()["reason_code"], "not_found");
    let r = reqwest::Client::new()
        .post(format!("{g}/v1/tools/call"))
        .header("x-protocol-version", "9")
        .header("x-agent", "a")
        .json(&json!({"tool": "x"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 412);
    let tools: Value = reqwest::Client::new()
        .post(format!("{g}/v1/tools/list"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "fs.read")
    );
}

#[tokio::test]
async fn a_gateway_call_wakes_an_agent_from_a_lost_chunk() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Suspended"}}))
            .await
            .status(),
        200
    );
    common::record(&h.store, "acme", "a", 1).await;
    let lost = h.where_is("acme", "a").await;
    h.lose(&lost).await;
    h.router.refresh_chunks().await.unwrap();
    let g = gateway(&h).await;
    let r = call(&g, Some("a"), json!({"tool": "exec", "args": {}})).await;
    assert_eq!(r.status(), 200, "{:?}", r.text().await);
}

#[tokio::test]
async fn tool_names_cannot_walk_the_chunks_paths() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    for n in ["a", "b"] {
        assert_eq!(
            h.put("acme", n, json!({"spec": {"state": "Running"}}))
                .await
                .status(),
            201
        );
    }
    let g = gateway(&h).await;
    let before = h
        .chunk("c1")
        .fake
        .requests
        .load(std::sync::atomic::Ordering::SeqCst);
    for tool in ["%2e%2e/%2e%2e/b/tools/exec", "exec?x=1", "../b", "Exec", ""] {
        let r = call(&g, Some("a"), json!({"tool": tool, "args": {}})).await;
        assert_eq!(r.status(), 400, "{tool}");
    }
    let r = call(&g, Some("a/../b"), json!({"tool": "exec", "args": {}})).await;
    assert_eq!(r.status(), 400);
    assert_eq!(
        h.chunk("c1")
            .fake
            .requests
            .load(std::sync::atomic::Ordering::SeqCst),
        before,
        "nothing reached the chunk"
    );
}

#[tokio::test]
async fn a_gateway_call_repairs_a_stale_route() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let from = h.where_is("acme", "a").await;
    let to = if from == "c1" { "c2" } else { "c1" };
    h.move_behind_the_routers_back("acme", "a", &from, to).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let old = h.chunk(&from).endpoint.clone();
    h.router.remember(
        "acme",
        "a",
        basera_router::AgentRoute {
            chunk_id: from.clone(),
            pool: "default".into(),
            endpoint: old,
            phase: basera_cluster::Phase::Running,
            epoch: 1,
            uid: String::new(),
        },
    );
    let g = gateway(&h).await;
    let r = call(&g, Some("a"), json!({"tool": "exec", "args": {}})).await;
    assert_eq!(r.status(), 200, "{:?}", r.text().await);
}

/// One HTTP/1.1 response read off `s`: its status and its whole body.
async fn response(s: &mut tokio::net::TcpStream) -> std::io::Result<(u16, Vec<u8>)> {
    use tokio::io::AsyncReadExt;
    let mut buf = Vec::new();
    let head_end = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        let mut chunk = [0u8; 4096];
        let n = s.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_lowercase();
    let status = head[9..12].parse().unwrap();
    let len: usize = head
        .lines()
        .find_map(|l| l.strip_prefix("content-length:"))
        .map(|v| v.trim().parse().unwrap())
        .unwrap();
    let mut body = buf[head_end..].to_vec();
    while body.len() < len {
        let mut chunk = [0u8; 4096];
        let n = s.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        body.extend_from_slice(&chunk[..n]);
    }
    Ok((status, body))
}

#[tokio::test]
async fn a_tools_list_whose_body_arrives_late_keeps_its_connection() {
    use tokio::io::AsyncWriteExt;
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let g = gateway(&h).await;
    let mut s = tokio::net::TcpStream::connect(g.trim_start_matches("http://"))
        .await
        .unwrap();
    let head = "POST /v1/tools/list HTTP/1.1\r\nhost: gw\r\nx-protocol-version: 3\r\n\
                content-type: application/json\r\ncontent-length: 2\r\n\r\n";
    for i in 0..3 {
        // As an HTTP client pooling connections writes them: the headers, then the body.
        s.write_all(head.as_bytes()).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        s.write_all(b"{}").await.unwrap();
        let (status, body) = response(&mut s)
            .await
            .unwrap_or_else(|e| panic!("request {i} on the same connection: {e}"));
        assert_eq!(status, 200, "request {i}");
        let list: Value = serde_json::from_slice(&body).unwrap();
        assert!(list["tools"].as_array().is_some_and(|t| !t.is_empty()));
    }
}
