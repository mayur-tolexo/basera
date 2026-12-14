#![allow(clippy::unwrap_used)]
mod common;
use basera_router::drain::{Drain, Drained};
use serde_json::json;
use std::time::{Duration, Instant};

const EXEC: &str = "/apis/basera.dev/v1alpha1/agents/a/exec";

/// The router's API on a listener of its own, stopping as `drain` says once `stop` fires.
async fn draining(
    h: &common::Harness,
    drain: Drain,
) -> (
    String,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<std::io::Result<Drained>>,
) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let r = h.router.clone();
    let app = basera_router::api(r.clone());
    let served = tokio::spawn(async move {
        basera_router::drain::serve(
            &r,
            vec![(l, app)],
            async move {
                let _ = stopped.await;
            },
            drain,
        )
        .await
    });
    (base, stop, served)
}

fn fresh() -> reqwest::Client {
    // One connection per request, so each shows whether the listener still accepts.
    reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .build()
        .unwrap()
}

#[tokio::test]
async fn a_stopping_router_serves_through_the_delay_and_finishes_calls_in_flight() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let drain = Drain {
        delay: Duration::from_millis(600),
        timeout: Duration::from_secs(5),
    };
    let (base, stop, served) = draining(&h, drain).await;
    let http = fresh();
    assert_eq!(
        http.get(format!("{base}/readyz"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    // An exec streams for a second: it is in flight across the whole stop.
    let token = h.tokens["acme"].clone();
    let exec = |http: reqwest::Client| {
        let (base, token) = (base.clone(), token.clone());
        async move {
            http.post(format!("{base}{EXEC}"))
                .bearer_auth(token)
                .json(&json!({"command": ["true"]}))
                .send()
                .await
        }
    };
    let in_flight = exec(http.clone()).await.unwrap();
    assert_eq!(in_flight.status(), 200);
    let started = Instant::now();
    stop.send(()).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let ready = http.get(format!("{base}/readyz")).send().await.unwrap();
    assert_eq!(ready.status(), 503, "not ready once stopping");
    let health = http.get(format!("{base}/healthz")).send().await.unwrap();
    assert_eq!(health.status(), 200, "still alive");
    assert_eq!(
        health.headers()["connection"],
        "close",
        "kept-alive clients move to another router"
    );
    let during = exec(http.clone()).await.unwrap();
    assert_eq!(
        during.status(),
        200,
        "new calls are served during the delay"
    );
    tokio::time::sleep(drain.delay.saturating_sub(started.elapsed()) + Duration::from_millis(200))
        .await;
    assert!(
        exec(http.clone()).await.unwrap_err().is_connect(),
        "no new connections after the delay"
    );
    for resp in [in_flight, during] {
        let body = resp.text().await.unwrap();
        assert!(body.ends_with("{\"exit\":0}\n"), "finished: {body:?}");
    }
    assert_eq!(served.await.unwrap().unwrap(), Drained::Clean);
    assert!(started.elapsed() < drain.delay + Duration::from_secs(2));
}

#[tokio::test]
async fn endless_streams_end_and_websockets_are_cut_at_the_timeout() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let drain = Drain {
        delay: Duration::ZERO,
        timeout: Duration::from_millis(700),
    };
    let (base, stop, served) = draining(&h, drain).await;
    let token = h.tokens["acme"].clone();
    let mut watch = reqwest::Client::new()
        .get(format!("{base}/cluster/v1/events?watch=true"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(watch.status(), 200);
    let ws_url = format!(
        "{}/apis/basera.dev/v1alpha1/agents/a/attach",
        base.replace("http://", "ws://")
    );
    let mut req = tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
        ws_url.as_str(),
    )
    .unwrap();
    req.headers_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    use futures_util::StreamExt;
    assert!(ws.next().await.unwrap().is_ok(), "attached");
    let started = Instant::now();
    stop.send(()).unwrap();
    // The event watch ends cleanly, so its client resumes on another router.
    let ended = tokio::time::timeout(Duration::from_secs(2), async {
        while watch.chunk().await.unwrap().is_some() {}
    })
    .await;
    assert!(ended.is_ok(), "the event watch ended");
    assert_eq!(served.await.unwrap().unwrap(), Drained::Cut);
    let took = started.elapsed();
    assert!(
        took >= drain.timeout && took < drain.timeout + Duration::from_secs(2),
        "{took:?}"
    );
    // The WebSocket is closed by the router, not left to the process's exit.
    let closed = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            match ws.next().await {
                Some(Ok(m)) if !m.is_close() => {}
                _ => return,
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "the WebSocket was closed at the timeout");
}
