#![allow(clippy::unwrap_used, clippy::panic)]
mod common;
use basera_cluster::{ClusterStore, PoolScaling, Scaler};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Method, path, "content-type|authorization" and body of a request.
type Request = (String, String, String, Value);
type Seen = Arc<Mutex<Vec<Request>>>;

/// Anything that records the requests it receives.
async fn recorder(path: &'static str) -> (String, Seen) {
    let seen: Seen = Arc::default();
    let keep = seen.clone();
    let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
        let keep = keep.clone();
        async move {
            let method = req.method().to_string();
            let uri = req.uri().path().to_owned();
            let ct = req
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            let auth = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            let body = axum::body::to_bytes(req.into_body(), 1 << 20)
                .await
                .unwrap();
            let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let missing = uri.ends_with("/pods/missing");
            keep.lock()
                .unwrap()
                .push((method, uri, format!("{ct}|{auth}"), v));
            if missing {
                return (axum::http::StatusCode::NOT_FOUND, axum::Json(json!({})));
            }
            // A Deployment's scale, as the API server answers it.
            (
                axum::http::StatusCode::OK,
                axum::Json(json!({"spec": {"replicas": 5}})),
            )
        }
    });
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}{path}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (base, seen)
}

async fn wait_for(seen: &Seen, f: impl Fn(&[Request]) -> bool) {
    for _ in 0..100 {
        if f(&seen.lock().unwrap()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("never saw it: {:?}", seen.lock().unwrap());
}

#[tokio::test]
async fn the_controller_keeps_headroom_and_removes_only_empty_chunks() {
    let (url, seen) = recorder("/scale").await;
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8), ("c3", 8)]).await else {
        return;
    };
    // An agent on c1 first: c1 is never a removal candidate.
    let r = h
        .put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(r.status(), 201);
    let busy = h.where_is("acme", "a").await;
    h.store
        .put_scaling(&PoolScaling {
            pool: "default".into(),
            min_chunks: 1,
            max_chunks: 5,
            headroom: 1,
            scaler: Scaler::Webhook { url: url.clone() },
        })
        .await
        .unwrap();
    // Three live chunks, one busy, two empty, headroom one: one empty chunk goes.
    wait_for(&seen, |s| !s.is_empty()).await;
    let (_, _, _, body) = seen.lock().unwrap()[0].clone();
    assert_eq!(body["apiVersion"], "basera.dev/v1");
    assert_eq!(body["kind"], "ScaleRequest");
    assert_eq!(body["pool"], "default");
    assert_eq!(body["replicas"], 2);
    let removed = body["remove"][0].as_str().unwrap().to_owned();
    assert_ne!(removed, busy, "a chunk with an agent is never removed");
    let chunks = h.store.chunks().await.unwrap();
    let state = chunks
        .iter()
        .find(|c| c.id == removed)
        .unwrap()
        .state
        .clone();
    assert_eq!(state, "draining");
    // New agents never land on the draining chunk.
    for i in 0..4 {
        h.put(
            "acme",
            &format!("n{i}"),
            json!({"spec": {"state": "Running"}}),
        )
        .await;
        assert_ne!(h.where_is("acme", &format!("n{i}")).await, removed);
    }
}

#[tokio::test]
async fn the_controller_scales_up_for_headroom_within_max() {
    let (url, seen) = recorder("/scale").await;
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let mut s = PoolScaling {
        pool: "default".into(),
        min_chunks: 1,
        max_chunks: 2,
        headroom: 3,
        scaler: Scaler::Webhook { url },
    };
    assert!(h.store.put_scaling(&s).await.is_err(), "headroom over max");
    s.headroom = 2;
    h.store.put_scaling(&s).await.unwrap();
    // One busy chunk and no empty one: two more wanted, but max is two.
    wait_for(&seen, |s| !s.is_empty()).await;
    let (_, _, _, body) = seen.lock().unwrap()[0].clone();
    assert_eq!(body["replicas"], 2, "capped at max");
    assert_eq!(body["remove"], json!([]));
}

#[tokio::test]
async fn the_kubernetes_scaler_annotates_pods_then_scales_the_deployment() {
    let (base, seen) = recorder("").await;
    let kube = basera_router::scale::KubeApi::new(&base, "sa-token", None).unwrap();
    kube.scale(
        "org-a",
        "org-a-basera-chunk",
        0,
        &["org-a-basera-chunk-x1".into()],
    )
    .await
    .unwrap();
    let s = seen.lock().unwrap().clone();
    assert_eq!(s.len(), 3);
    // The live count is read first: pods the store doesn't count still count here.
    assert_eq!(s[0].0, "GET");
    assert_eq!(
        s[0].1,
        "/apis/apps/v1/namespaces/org-a/deployments/org-a-basera-chunk/scale"
    );
    assert_eq!(s[1].0, "PATCH");
    assert_eq!(
        s[1].1,
        "/api/v1/namespaces/org-a/pods/org-a-basera-chunk-x1"
    );
    assert_eq!(s[1].2, "application/merge-patch+json|Bearer sa-token");
    assert_eq!(
        s[1].3["metadata"]["annotations"]["controller.kubernetes.io/pod-deletion-cost"],
        "-1000"
    );
    assert_eq!(
        s[2].1,
        "/apis/apps/v1/namespaces/org-a/deployments/org-a-basera-chunk/scale"
    );
    assert_eq!(s[2].3["spec"]["replicas"], 4, "5 live, one removed");
    // Growing adds to the live count.
    kube.scale("org-a", "org-a-basera-chunk", 2, &[])
        .await
        .unwrap();
    assert_eq!(
        seen.lock().unwrap().last().unwrap().3["spec"]["replicas"],
        7
    );
    // A pod that can't be marked stops the scale.
    let before = seen.lock().unwrap().len();
    assert!(
        kube.scale("org-a", "d", 0, &["missing".into()])
            .await
            .is_err()
    );
    assert_eq!(
        seen.lock().unwrap().len(),
        before + 2,
        "GET and the failed PATCH, no scale"
    );
    // Names become paths: anything but a DNS-1123 name is refused before any request.
    assert!(kube.scale("../x", "d", 1, &[]).await.is_err());
    assert!(kube.scale("ns", "d", 1, &["a/b".into()]).await.is_err());
    assert_eq!(seen.lock().unwrap().len(), before + 2);
}

#[tokio::test]
async fn a_failed_scale_puts_drained_chunks_back() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8), ("c3", 8)]).await else {
        return;
    };
    h.store
        .put_scaling(&PoolScaling {
            pool: "default".into(),
            min_chunks: 1,
            max_chunks: 5,
            headroom: 1,
            scaler: Scaler::Webhook {
                url: "http://127.0.0.1:1/nowhere".into(),
            },
        })
        .await
        .unwrap();
    // The scaler can't be reached: chunks drained for it come straight back.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let states: Vec<String> = h
        .store
        .chunks()
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.state)
        .collect();
    assert!(states.iter().all(|s| s == "active"), "{states:?}");
}

#[tokio::test]
async fn metrics_report_capacity_per_pool() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/metrics", l.local_addr().unwrap());
    let app = basera_router::scale::metrics(h.router.clone());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let text = reqwest::get(&url).await.unwrap().text().await.unwrap();
    assert!(
        text.contains("basera_cluster_chunks{pool=\"default\"} 2"),
        "{text}"
    );
    assert!(
        text.contains("basera_cluster_empty_chunks{pool=\"default\"} 1"),
        "{text}"
    );
    let free: i64 = text
        .lines()
        .find(|l| l.starts_with("basera_cluster_free_memory_bytes{pool=\"default\"}"))
        .and_then(|l| l.rsplit(' ').next())
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(free, (16i64 << 30) - (256 << 20));
    assert!(text.contains("basera_cluster_leader "));
}

#[tokio::test]
async fn pool_scaling_is_set_by_platform_admins() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let body = json!({"pool": "ignored", "minChunks": 1, "maxChunks": 3, "headroom": 1,
        "scaler": {"kind": "kubernetes", "namespace": "basera", "deployment": "basera-chunk"}});
    let put = |who: &'static str, b: Value| {
        let h = &h;
        async move {
            h.http
                .put(format!("{}/cluster/v1/pools/default/scaling", h.base))
                .bearer_auth(&h.tokens[who])
                .json(&b)
                .send()
                .await
                .unwrap()
        }
    };
    assert_eq!(put("acme", body.clone()).await.status(), 403);
    assert_eq!(put("admin", body).await.status(), 200);
    let s = h.store.scalings().await.unwrap();
    assert_eq!(s.len(), 1);
    assert_eq!(s[0].pool, "default", "the path names the pool");
    let bad = json!({"minChunks": 3, "maxChunks": 1, "headroom": 0,
        "scaler": {"kind": "webhook", "url": "https://x"}});
    assert_eq!(put("admin", bad).await.status(), 400);
}
