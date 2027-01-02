#![allow(clippy::unwrap_used)]
mod common;
use basera_cluster::{ClusterStore, PoolRow, Tenancy};
use serde_json::{Value, json};
use std::time::Duration;

/// A chunk's call to the router, as `pool` with `secret`.
async fn chunk_call(
    h: &common::Harness,
    pool: &str,
    secret: &str,
    path: &str,
    body: Value,
) -> reqwest::Response {
    h.http
        .post(format!("{}{path}", h.base))
        .header("x-basera-pool", pool)
        .header("x-basera-cluster-secret", secret)
        .json(&body)
        .send()
        .await
        .unwrap()
}

fn lease(id: &str) -> Value {
    json!({"id": id, "endpoint": "127.0.0.1:1", "labels": {},
           "capacity": {"cpuMillis": 1000, "memoryBytes": 1u64 << 30, "cpuOvercommit": 1.0},
           "ttlSeconds": 10})
}

async fn fence(h: &common::Harness, name: &str, seq: i64) -> Value {
    let row = h.store.agent("acme", name).await.unwrap().unwrap();
    json!({"tenant": "acme", "name": name, "uid": row.uid, "epoch": row.epoch, "seq": seq})
}

fn org_a() -> PoolRow {
    PoolRow {
        id: "org-a".into(),
        tenancy: Tenancy::Dedicated,
        tenant: Some("org-a".into()),
        tiers: vec![],
    }
}

#[tokio::test]
async fn lease_needs_the_pool_secret() {
    let Some(h) = common::harness_pools(&[], &[org_a()], Duration::from_secs(30)).await else {
        return;
    };
    let r = chunk_call(&h, "default", "wrong", "/cluster/v1/lease", lease("n1")).await;
    assert_eq!(r.status(), 401);
    // org-a's secret is not default's.
    let a = common::pool_secret("org-a");
    let r = chunk_call(&h, "default", &a, "/cluster/v1/lease", lease("n1")).await;
    assert_eq!(r.status(), 401);
    let r = chunk_call(
        &h,
        "nope",
        &common::pool_secret("nope"),
        "/cluster/v1/lease",
        lease("n1"),
    )
    .await;
    assert_eq!(r.status(), 401, "a pool nobody created");
    let r = chunk_call(&h, "org-a", &a, "/cluster/v1/lease", lease("a1")).await;
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["assignments"], json!([]));
    let row = h
        .store
        .chunks()
        .await
        .unwrap()
        .into_iter()
        .find(|c| c.id == "a1");
    assert_eq!(row.unwrap().pool, "org-a");
}

#[tokio::test]
async fn lease_refuses_a_chunk_of_another_pool() {
    let Some(h) =
        common::harness_pools(&[("s1", 8, "default")], &[org_a()], Duration::from_secs(30)).await
    else {
        return;
    };
    let r = chunk_call(
        &h,
        "org-a",
        &common::pool_secret("org-a"),
        "/cluster/v1/lease",
        lease("s1"),
    )
    .await;
    assert_eq!(r.status(), 409);
}

#[tokio::test]
async fn upload_and_record_are_fenced_to_the_pools_agent() {
    let Some(h) =
        common::harness_pools(&[("s1", 8, "default")], &[org_a()], Duration::from_secs(30)).await
    else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let d = common::pool_secret("default");
    // Another pool's chunk can't ask for acme's agent.
    let r = chunk_call(
        &h,
        "org-a",
        &common::pool_secret("org-a"),
        "/cluster/v1/snapshots/upload",
        fence(&h, "a", 1).await,
    )
    .await;
    assert_eq!(r.status(), 409);
    // A wrong uid is refused too.
    let mut bad = fence(&h, "a", 1).await;
    bad["uid"] = json!("someone-else");
    let r = chunk_call(&h, "default", &d, "/cluster/v1/snapshots/upload", bad).await;
    assert_eq!(r.status(), 409);
    let r = chunk_call(
        &h,
        "default",
        &d,
        "/cluster/v1/snapshots/upload",
        fence(&h, "a", 1).await,
    )
    .await;
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    let url = v["url"].as_str().unwrap();
    assert!(url.starts_with("/cluster/v1/blobs/"), "{url}");
    assert!(
        v["ref"]
            .as_str()
            .unwrap()
            .ends_with("tenants/acme/a/1-1.tar")
    );
    let put = h
        .http
        .put(format!("{}{url}", h.base))
        .body("tar bytes")
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), 200);
    let r = chunk_call(
        &h,
        "default",
        &d,
        "/cluster/v1/snapshots/record",
        fence(&h, "a", 1).await,
    )
    .await;
    assert_eq!(r.json::<Value>().await.unwrap()["recorded"], true);
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.snapshot_ref.as_deref(), v["ref"].as_str());
}

/// Uploads snapshot `seq` of acme/`name` through the router as its chunk would; its ref.
async fn upload(h: &common::Harness, name: &str, seq: i64, body: &str) -> String {
    let d = common::pool_secret("default");
    let f = fence(h, name, seq).await;
    let v: Value = chunk_call(h, "default", &d, "/cluster/v1/snapshots/upload", f.clone())
        .await
        .json()
        .await
        .unwrap();
    let url = v["url"].as_str().unwrap();
    h.http
        .put(format!("{}{url}", h.base))
        .body(body.to_owned())
        .send()
        .await
        .unwrap();
    chunk_call(h, "default", &d, "/cluster/v1/snapshots/record", f).await;
    v["ref"].as_str().unwrap().to_owned()
}

async fn exists(h: &common::Harness, r: &str) -> bool {
    let s = h.router.config().snapshots.clone().unwrap();
    let dst = tempfile::NamedTempFile::new().unwrap();
    s.get(&basera_snapshot::SnapshotRef(r.into()), dst.path())
        .await
        .is_ok()
}

#[tokio::test]
async fn record_deletes_the_superseded_snapshot() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let one = upload(&h, "a", 1, "one").await;
    assert!(exists(&h, &one).await);
    let two = upload(&h, "a", 2, "two").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(exists(&h, &two).await);
    assert!(!exists(&h, &one).await, "the older snapshot is deleted");
}

#[tokio::test]
async fn a_late_record_deletes_its_upload() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    upload(&h, "a", 5, "five").await;
    let old = upload(&h, "a", 4, "four").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !exists(&h, &old).await,
        "an upload that lost the race is deleted"
    );
}

#[tokio::test]
async fn blobs_need_a_valid_token() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let r = h
        .http
        .put(format!("{}/cluster/v1/blobs/garbage", h.base))
        .body("x")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    let r = h
        .http
        .get(format!("{}/cluster/v1/blobs/g.1.00.00", h.base))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
}

#[tokio::test]
async fn router_client_renews_uploads_and_records() {
    use basera_cluster::Renew;
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let c = basera_cluster::RouterClient::new(&h.base, "default", &common::pool_secret("default"))
        .unwrap();
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let reg = basera_cluster::ChunkRegistration {
        warm_wanted: serde_json::json!({}),
        stopping: false,
        id: "c1".into(),
        pool: "default".into(),
        endpoint: h.chunk("c1").endpoint.clone(),
        labels: json!({}),
        capacity: basera_cluster::ChunkCapacity {
            cpu_millis: 8000,
            memory_bytes: 8 << 30,
            cpu_overcommit: 1.0,
            disk: None,
            devices: Default::default(),
        },
        warm: serde_json::json!({}),
    };
    let got = c.renew(&reg, Duration::from_secs(10)).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(
        (got[0].tenant.as_str(), got[0].name.as_str()),
        ("acme", "a")
    );
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    let f = basera_cluster::SnapshotFence {
        tenant: "acme".into(),
        name: "a".into(),
        uid: row.uid.clone(),
        epoch: row.epoch,
        seq: 3,
    };
    let up = c.upload_url(&f).await.unwrap().unwrap();
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), b"tar").unwrap();
    basera_snapshot::presigned::put_file(
        &basera_snapshot::presigned::client(),
        &basera_snapshot::presigned::resolve(c.base(), &up.url),
        file.path(),
    )
    .await
    .unwrap();
    assert!(c.record(&f, true).await.unwrap());
    let mut stale = f.clone();
    stale.uid = "gone".into();
    assert!(c.upload_url(&stale).await.unwrap().is_none());
    let wrong = basera_cluster::RouterClient::new(&h.base, "default", "nope").unwrap();
    assert!(wrong.renew(&reg, Duration::from_secs(10)).await.is_err());
}

#[tokio::test]
async fn a_record_from_another_pool_deletes_nothing() {
    let Some(h) =
        common::harness_pools(&[("s1", 8, "default")], &[org_a()], Duration::from_secs(30)).await
    else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let r = upload(&h, "a", 1, "precious").await;
    // org-a's chunk names acme's snapshot exactly: it must not be able to delete it.
    let f = fence(&h, "a", 1).await;
    let resp = chunk_call(
        &h,
        "org-a",
        &common::pool_secret("org-a"),
        "/cluster/v1/snapshots/record",
        f,
    )
    .await;
    assert_eq!(resp.json::<Value>().await.unwrap()["recorded"], false);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        exists(&h, &r).await,
        "another pool's record deleted acme's snapshot"
    );
}

#[tokio::test]
async fn abandon_unblocks_a_pending_agent() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let d = common::pool_secret("default");
    let f = fence(&h, "a", 7).await;
    chunk_call(&h, "default", &d, "/cluster/v1/snapshots/upload", f.clone()).await;
    assert!(
        h.store
            .agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .snapshot_pending
    );
    let r = chunk_call(&h, "default", &d, "/cluster/v1/snapshots/abandon", f).await;
    assert_eq!(r.json::<Value>().await.unwrap()["abandoned"], true);
    assert!(
        !h.store
            .agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .snapshot_pending
    );
}

#[tokio::test]
async fn deleting_an_agent_deletes_its_snapshot() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let r = upload(&h, "a", 1, "bytes").await;
    assert_eq!(h.delete("acme", "a").await.status(), 200);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!exists(&h, &r).await);
}

#[tokio::test]
async fn a_chunk_gets_its_classs_warm_source_and_a_warm_fork_is_a_warm_create() {
    let Some(h) =
        common::harness_pools(&[("s1", 8, "default")], &[org_a()], Duration::from_secs(30)).await
    else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let snap = h
        .post_with(
            "acme",
            "/apis/basera.dev/v1alpha1/agents/a/snapshots",
            json!({"name": "s1"}),
        )
        .await;
    assert_eq!(snap.status(), 201);
    let put_class = |name: &str, spec: Value| {
        h.http
            .put(format!(
                "{}/apis/basera.dev/v1alpha1/agentclasses/{name}",
                h.base
            ))
            .bearer_auth(&h.tokens["acme"])
            .json(&json!({"kind": "AgentClass", "metadata": {"name": name}, "spec": spec}))
            .send()
    };
    let from = json!({"agent": "a", "snapshot": "s1"});
    let r = put_class(
        "desk",
        json!({"runtimeClass": "light", "warmPool": 1, "warmFrom": from}),
    )
    .await
    .unwrap();
    assert!(r.status().is_success(), "{:?}", r.text().await);
    put_class("plain", json!({"runtimeClass": "light"}))
        .await
        .unwrap();
    put_class("cold", json!({"runtimeClass": "light", "warmFrom": from}))
        .await
        .unwrap();

    let d = common::pool_secret("default");
    let warm = |class: &str| json!({"tenant": "acme", "class": class});
    let v: Value = chunk_call(
        &h,
        "default",
        &d,
        "/cluster/v1/snapshots/warm",
        warm("desk"),
    )
    .await
    .json()
    .await
    .unwrap();
    let uid = h.store.agent("acme", "a").await.unwrap().unwrap().uid;
    assert!(v["url"].is_string(), "{v}");
    assert!(
        v["ref"]
            .as_str()
            .unwrap()
            .contains(&format!("named/acme/{uid}/s1.tar"))
    );
    let none: Value = chunk_call(
        &h,
        "default",
        &d,
        "/cluster/v1/snapshots/warm",
        warm("plain"),
    )
    .await
    .json()
    .await
    .unwrap();
    assert!(none["url"].is_null());
    // Another pool's chunk runs none of acme's agents: it gets none of its snapshots.
    let r = chunk_call(
        &h,
        "org-a",
        &common::pool_secret("org-a"),
        "/cluster/v1/snapshots/warm",
        warm("desk"),
    )
    .await;
    assert_eq!(r.status(), 403);

    // A fork of the class's warmFrom goes to a chunk as a warm create: no restore from here.
    let b = json!({"spec": {"class": "desk", "state": "Running", "from": from}});
    assert_eq!(h.put("acme", "b", b).await.status(), 201);
    let at = h.where_is("acme", "b").await;
    assert!(
        h.chunk(&at).restores().iter().all(|(_, n, _)| n != "b"),
        "the chunk serves it from a slot or forks it itself"
    );
    // So does one of a class with no pool: the chunk forks it, never the router as well.
    let c = json!({"spec": {"class": "cold", "state": "Running", "from": from}});
    assert_eq!(h.put("acme", "c", c).await.status(), 201);
    let at = h.where_is("acme", "c").await;
    assert!(h.chunk(&at).restores().iter().all(|(_, n, _)| n != "c"));
}
