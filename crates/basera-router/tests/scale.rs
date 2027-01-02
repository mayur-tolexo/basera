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
            let query = req.uri().query().unwrap_or("").to_owned();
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
            let pod_list = uri.ends_with("/pods") && query.starts_with("labelSelector=");
            let logged = if query.is_empty() {
                uri
            } else {
                format!("{uri}?{query}")
            };
            keep.lock()
                .unwrap()
                .push((method, logged, format!("{ct}|{auth}"), v));
            if missing {
                return (axum::http::StatusCode::NOT_FOUND, axum::Json(json!({})));
            }
            // A pod list: one pod no node has room for, one running.
            if pod_list {
                return (
                    axum::http::StatusCode::OK,
                    axum::Json(json!({"items": [
                        {"metadata": {"labels": {"pod-template-hash": "a"}}, "status": {"phase": "Pending", "conditions": [
                            {"type": "PodScheduled", "status": "False", "reason": "Unschedulable",
                             "lastTransitionTime": "2020-01-01T00:00:00Z"}]}},
                        {"metadata": {"labels": {"pod-template-hash": "a"}}, "status": {"phase": "Running", "conditions": [
                            {"type": "PodScheduled", "status": "True"}]}}
                    ]})),
                );
            }
            // A Deployment's scale, as the API server answers it.
            (
                axum::http::StatusCode::OK,
                axum::Json(json!({"spec": {"replicas": 5}, "status": {"selector": "app=chunk"}})),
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
    // Growing sets the target: 5 live (some may be Pending), so 7 adds two.
    kube.scale("org-a", "org-a-basera-chunk", 7, &[])
        .await
        .unwrap();
    assert_eq!(
        seen.lock().unwrap().last().unwrap().3["spec"]["replicas"],
        7
    );
    // A target the live count already meets, Pending pods included, asks for nothing more.
    kube.scale("org-a", "org-a-basera-chunk", 3, &[])
        .await
        .unwrap();
    assert_eq!(
        seen.lock().unwrap().last().unwrap().3["spec"]["replicas"],
        5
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
    // The scaler can't be reached: chunks drained for it come back once the call fails,
    // which on a busy runner can take a while past the first scaling pass.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let states: Vec<String> = h
            .store
            .chunks()
            .await
            .unwrap()
            .into_iter()
            .map(|c| c.state)
            .collect();
        if states.iter().all(|s| s == "active") {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{states:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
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
    // Answered by the router itself, never sent to a chunk: timed in full.
    assert_eq!(h.call("acme", "nope", "exec").await.status(), 404);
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
    assert!(
        text.contains(
            "basera_http_request_duration_seconds_count{method=\"PUT\",runtime=\"/apis/basera.dev/v1alpha1/agents/{name}\",status=\"2xx\"} "
        ),
        "{text}"
    );
    assert!(
        text.contains(
            "basera_http_request_duration_seconds_count{method=\"POST\",runtime=\"/apis/basera.dev/v1alpha1/agents/{name}/tools/{tool}\",status=\"4xx\"} "
        ),
        "{text}"
    );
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

fn fixed(pool: &str, n: i32, url: String) -> PoolScaling {
    PoolScaling {
        pool: pool.into(),
        min_chunks: n,
        max_chunks: n,
        headroom: 0,
        scaler: Scaler::Webhook { url },
    }
}

#[tokio::test]
async fn a_scaled_pool_packs_unless_told_otherwise() {
    let (url, _) = recorder("/scale").await;
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8), ("c3", 8)]).await else {
        return;
    };
    h.store
        .put_scaling(&fixed("default", 3, url))
        .await
        .unwrap();
    h.router.refresh_chunks().await.unwrap();
    let mut on = std::collections::HashSet::new();
    for i in 0..3 {
        let name = format!("p{i}");
        let r = h
            .put(
                "acme",
                &name,
                json!({"spec": {"state": "Running", "resources": {"memory": "1Gi"}}}),
            )
            .await;
        assert_eq!(r.status(), 201);
        on.insert(h.where_is("acme", &name).await);
    }
    assert_eq!(on.len(), 1, "packed onto one chunk: {on:?}");
}

#[tokio::test]
async fn an_explicit_spread_still_spreads_a_scaled_pool() {
    let (url, _) = recorder("/scale").await;
    let Some(h) = common::harness_cfg(&[("c1", 8), ("c2", 8), ("c3", 8)], |c| {
        c.plugins.placement = Some(basera_router::place::Strategy::Spread);
    })
    .await
    else {
        return;
    };
    h.store
        .put_scaling(&fixed("default", 3, url))
        .await
        .unwrap();
    h.router.refresh_chunks().await.unwrap();
    for name in ["s0", "s1"] {
        let r = h
            .put(
                "acme",
                name,
                json!({"spec": {"state": "Running", "resources": {"memory": "1Gi"}}}),
            )
            .await;
        assert_eq!(r.status(), 201);
    }
    assert_ne!(
        h.where_is("acme", "s0").await,
        h.where_is("acme", "s1").await
    );
}

fn mem(state: &str) -> Value {
    json!({"spec": {"state": state, "resources": {"memory": "2Gi"}}})
}

/// Headroom 0 is only allowed with max = min.
fn scaling(headroom: i32, url: String) -> PoolScaling {
    PoolScaling {
        pool: "default".into(),
        min_chunks: 1,
        max_chunks: if headroom == 0 { 1 } else { 5 },
        headroom,
        scaler: Scaler::Webhook { url },
    }
}

/// Placement is deterministic while the pool has no scaling row yet.
async fn packed(
    chunks: &[(&str, u64)],
    tune: impl FnOnce(&mut basera_router::RouterConfig),
) -> Option<common::Harness> {
    common::harness_cfg(chunks, |c| {
        c.plugins.placement = Some(basera_router::place::Strategy::Pack);
        tune(c);
    })
    .await
}

/// `a` on c1, asleep with a current snapshot; `b` running on c2.
async fn one_asleep_one_busy(h: &common::Harness) {
    assert_eq!(h.put("acme", "a", mem("Running")).await.status(), 201);
    assert_eq!(h.put("acme", "b", mem("Running")).await.status(), 201);
    assert_eq!(h.where_is("acme", "a").await, "c1");
    assert_eq!(h.where_is("acme", "b").await, "c2");
    assert_eq!(h.put("acme", "a", mem("Suspended")).await.status(), 200);
    common::record(&h.store, "acme", "a", 1).await;
}

#[tokio::test]
async fn scale_down_releases_suspended_agents_and_they_wake_elsewhere() {
    let (url, seen) = recorder("/scale").await;
    let Some(h) = packed(&[("c1", 2), ("c2", 4)], |_| {}).await else {
        return;
    };
    one_asleep_one_busy(&h).await;
    h.store.put_scaling(&scaling(0, url)).await.unwrap();
    wait_for(&seen, |s| !s.is_empty()).await;
    let (_, _, _, body) = seen.lock().unwrap()[0].clone();
    assert_eq!(body["remove"], json!(["c1"]));
    assert_eq!(body["replicas"], 1);
    let a = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(a.chunk_id, None, "released");
    // Its next call wakes it on a chunk with room, from its snapshot.
    let r = h.call("acme", "a", "exec").await;
    assert_eq!(r.status(), 200, "{:?}", r.text().await);
    assert_eq!(h.where_is("acme", "a").await, "c2");
}

#[tokio::test]
async fn scale_down_takes_empty_chunks_before_releasing_any() {
    let (url, seen) = recorder("/scale").await;
    let Some(h) = packed(&[("c1", 2), ("c2", 4), ("c3", 8)], |_| {}).await else {
        return;
    };
    one_asleep_one_busy(&h).await;
    // Two spare (c3 empty, c1 releasable), headroom one: only the empty one goes.
    h.store.put_scaling(&scaling(1, url)).await.unwrap();
    wait_for(&seen, |s| !s.is_empty()).await;
    let (_, _, _, body) = seen.lock().unwrap()[0].clone();
    assert_eq!(body["remove"], json!(["c3"]));
    assert_eq!(
        h.store
            .agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .chunk_id
            .as_deref(),
        Some("c1")
    );
}

#[tokio::test]
async fn nothing_is_released_without_a_snapshot_store() {
    let (url, seen) = recorder("/scale").await;
    let Some(h) = packed(&[("c1", 2), ("c2", 4)], |c| c.snapshots = None).await else {
        return;
    };
    one_asleep_one_busy(&h).await;
    h.store.put_scaling(&scaling(0, url)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(
        seen.lock().unwrap().is_empty(),
        "{:?}",
        seen.lock().unwrap()
    );
    assert_eq!(
        h.store
            .agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .chunk_id
            .as_deref(),
        Some("c1")
    );
}

fn growing(max: i32, url: String) -> PoolScaling {
    PoolScaling {
        pool: "default".into(),
        min_chunks: 1,
        max_chunks: max,
        headroom: if max == 1 { 0 } else { 1 },
        scaler: Scaler::Webhook { url },
    }
}

/// A chunk joins after `after`, known to the store only: the router must find it itself.
async fn joins_later(h: &common::Harness, id: &str, gib: u64, after: Duration) -> common::StandIn {
    tokio::time::sleep(after).await;
    let s = common::stand_in(id, gib).await;
    common::register_at(
        &h.store,
        id,
        &s.endpoint,
        gib as i64,
        Duration::from_secs(30),
    )
    .await;
    s
}

#[tokio::test]
async fn a_create_waits_for_a_growing_pool() {
    let (url, _) = recorder("/scale").await;
    let Some(h) = packed(&[("c1", 2)], |c| c.capacity_wait = Duration::from_secs(5)).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", mem("Running")).await.status(), 201);
    h.store.put_scaling(&growing(3, url)).await.unwrap();
    h.router.refresh_chunks().await.unwrap();
    let t = std::time::Instant::now();
    let (r, _c2) = tokio::join!(
        h.put("acme", "b", mem("Running")),
        joins_later(&h, "c2", 4, Duration::from_millis(600))
    );
    assert_eq!(r.status(), 201, "{:?}", r.text().await);
    assert!(t.elapsed() >= Duration::from_millis(600));
    assert_eq!(h.where_is("acme", "b").await, "c2");
}

#[tokio::test]
async fn a_create_gives_up_after_the_wait() {
    let (url, _) = recorder("/scale").await;
    let Some(h) = packed(&[("c1", 2)], |c| {
        c.capacity_wait = Duration::from_millis(700)
    })
    .await
    else {
        return;
    };
    assert_eq!(h.put("acme", "a", mem("Running")).await.status(), 201);
    h.store.put_scaling(&growing(3, url)).await.unwrap();
    h.router.refresh_chunks().await.unwrap();
    let t = std::time::Instant::now();
    let r = h.put("acme", "b", mem("Running")).await;
    assert_eq!(r.status(), 507);
    assert!(
        t.elapsed() >= Duration::from_millis(700),
        "{:?}",
        t.elapsed()
    );
}

#[tokio::test]
async fn no_wait_when_the_pool_cannot_grow() {
    let (url, _) = recorder("/scale").await;
    let Some(h) = packed(&[("c1", 2)], |c| c.capacity_wait = Duration::from_secs(5)).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", mem("Running")).await.status(), 201);
    // Not scaled at all.
    let t = std::time::Instant::now();
    assert_eq!(h.put("acme", "b", mem("Running")).await.status(), 507);
    assert!(t.elapsed() < Duration::from_secs(1), "{:?}", t.elapsed());
    // Scaled, but already at max.
    h.store.put_scaling(&growing(1, url)).await.unwrap();
    h.router.refresh_chunks().await.unwrap();
    let t = std::time::Instant::now();
    assert_eq!(h.put("acme", "c", mem("Running")).await.status(), 507);
    assert!(t.elapsed() < Duration::from_secs(1), "{:?}", t.elapsed());
}

#[tokio::test]
async fn a_wake_waits_for_room_too() {
    let (url, _) = recorder("/scale").await;
    let Some(h) = packed(&[("c1", 2), ("c2", 2)], |c| {
        c.capacity_wait = Duration::from_secs(5)
    })
    .await
    else {
        return;
    };
    one_asleep_one_busy(&h).await;
    // c1 is lost: `a` has no chunk, and the only other one is full.
    h.lose("c1").await;
    h.store.put_scaling(&growing(4, url)).await.unwrap();
    h.router.refresh_chunks().await.unwrap();
    let (r, _c3) = tokio::join!(
        h.call("acme", "a", "exec"),
        joins_later(&h, "c3", 4, Duration::from_millis(600))
    );
    assert_eq!(r.status(), 200, "{:?}", r.text().await);
    assert_eq!(h.where_is("acme", "a").await, "c3");
}

#[tokio::test]
async fn the_kubernetes_scaler_counts_pods_no_node_took_and_gives_them_up() {
    let (base, seen) = recorder("").await;
    let kube = basera_router::scale::KubeApi::new(&base, "sa-token", None).unwrap();
    assert_eq!(
        kube.unplaceable("org-a", "org-a-basera-chunk")
            .await
            .unwrap(),
        1
    );
    let s = seen.lock().unwrap().clone();
    // The pods come from the selector on the Deployment's scale, which the routers may read.
    assert_eq!(
        s[0].1,
        "/apis/apps/v1/namespaces/org-a/deployments/org-a-basera-chunk/scale"
    );
    assert_eq!(
        s[1].1, "/api/v1/namespaces/org-a/pods?labelSelector=app%3Dchunk",
        "the pool's pods, by its selector"
    );
    kube.shrink("org-a", "org-a-basera-chunk", 1).await.unwrap();
    assert_eq!(
        seen.lock().unwrap().last().unwrap().3["spec"]["replicas"],
        4,
        "5 less the one given up"
    );
    assert!(kube.unplaceable("Bad_NS", "d").await.is_err());
}
