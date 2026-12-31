//! Snapshots too large for one PUT go up in parts, through a grant the router signs for one key.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use basera_router::{Router, RouterConfig};
use basera_snapshot::presigned::{self, Parts};
use basera_snapshot::{S3Config, S3Store, SnapshotKey, SnapshotStore};
use std::sync::Arc;

fn s3() -> Option<Arc<dyn SnapshotStore>> {
    let endpoint = std::env::var("BASERA_TEST_S3").ok()?;
    let store = S3Store::new(S3Config {
        endpoint,
        region: "us-east-1".into(),
        bucket: "basera-test".into(),
        prefix: format!("parts-{}/", std::process::id()),
        access_key: std::env::var("BASERA_TEST_S3_KEY").unwrap_or_default(),
        secret_key: std::env::var("BASERA_TEST_S3_SECRET").unwrap_or_default(),
        path_style: true,
    })
    .unwrap();
    Some(Arc::new(store))
}

async fn router_with(
    snapshots: Arc<dyn SnapshotStore>,
) -> Option<(Router, String, tokio::sync::MutexGuard<'static, ()>)> {
    let lock = common::DB.lock().await;
    let store = common::store().await?;
    let cfg = RouterConfig {
        snapshots: Some(snapshots),
        ..common::config()
    };
    let r = Router::new(store, cfg).await.unwrap();
    let base = common::serve(r.clone()).await;
    Some((r, base, lock))
}

fn key(seq: u64) -> SnapshotKey {
    SnapshotKey {
        tenant: "acme".into(),
        name: "big".into(),
        epoch: 1,
        seq,
        named: None,
    }
}

fn file(dir: &std::path::Path, size: usize) -> (std::path::PathBuf, Vec<u8>) {
    let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
    let p = dir.join(format!("in-{size}"));
    std::fs::write(&p, &data).unwrap();
    (p, data)
}

async fn read_back(store: &dyn SnapshotStore, k: &SnapshotKey, dir: &std::path::Path) -> Vec<u8> {
    let out = dir.join("out");
    store.get(&store.ref_for(k), &out).await.unwrap();
    std::fs::read(out).unwrap()
}

#[tokio::test]
async fn a_snapshot_goes_up_in_parts_and_comes_back_whole() {
    let Some(store) = s3() else {
        return eprintln!("BASERA_TEST_S3 unset: skipped");
    };
    let Some((r, base, _lock)) = router_with(store.clone()).await else {
        return eprintln!("BASERA_TEST_PG unset: skipped");
    };
    let dir = tempfile::tempdir().unwrap();
    // Three parts at the 64 MiB minimum.
    let (src, data) = file(dir.path(), (130 << 20) + 7);
    let k = key(1);
    let parts = Parts {
        base,
        grant: basera_router::uploads::grant(&r, &k.path()).expect("an S3 store takes parts"),
    };
    presigned::put_file_in_parts(&presigned::transfer_client(), &parts, &src)
        .await
        .unwrap();
    assert!(read_back(store.as_ref(), &k, dir.path()).await == data);
    store.delete(&store.ref_for(&k)).await.unwrap();
}

#[tokio::test]
async fn a_small_snapshot_still_goes_up_in_one_put() {
    let Some(store) = s3() else {
        return eprintln!("BASERA_TEST_S3 unset: skipped");
    };
    let Some((r, base, _lock)) = router_with(store.clone()).await else {
        return eprintln!("BASERA_TEST_PG unset: skipped");
    };
    let dir = tempfile::tempdir().unwrap();
    let (src, data) = file(dir.path(), 4096);
    let k = key(2);
    let url = store
        .presign_put(&k, std::time::Duration::from_secs(60))
        .unwrap();
    // A grant whose key isn't this one: were it used, the upload would land elsewhere or fail.
    let parts = Parts {
        base,
        grant: basera_router::uploads::grant(&r, &key(99).path()).unwrap(),
    };
    presigned::put_file_or_parts(&presigned::transfer_client(), &url, &src, Some(&parts))
        .await
        .unwrap();
    assert!(read_back(store.as_ref(), &k, dir.path()).await == data);
    store.delete(&store.ref_for(&k)).await.unwrap();
}

#[tokio::test]
async fn a_grant_works_only_for_its_own_key_and_unaltered() {
    let Some(store) = s3() else {
        return eprintln!("BASERA_TEST_S3 unset: skipped");
    };
    let Some((r, base, _lock)) = router_with(store.clone()).await else {
        return eprintln!("BASERA_TEST_PG unset: skipped");
    };
    let dir = tempfile::tempdir().unwrap();
    let (src, _) = file(dir.path(), 1024);
    let grant = basera_router::uploads::grant(&r, &key(3).path()).unwrap();
    let mut tampered = grant.clone();
    let last = tampered.pop().unwrap();
    tampered.push(if last == '0' { '1' } else { '0' });
    for bad in [tampered, "1.2.3".into(), "junk".into()] {
        let parts = Parts {
            base: base.clone(),
            grant: bad.clone(),
        };
        let e = presigned::put_file_in_parts(&presigned::transfer_client(), &parts, &src)
            .await
            .unwrap_err();
        // 403, as for an expired presigned URL: a later try asks for a new grant.
        assert!(e.to_string().contains("403"), "{bad}: {e}");
    }
}

#[tokio::test]
async fn an_aborted_upload_leaves_nothing_to_finish() {
    let Some(store) = s3() else {
        return eprintln!("BASERA_TEST_S3 unset: skipped");
    };
    let Some((r, base, _lock)) = router_with(store.clone()).await else {
        return eprintln!("BASERA_TEST_PG unset: skipped");
    };
    let k = key(4);
    let grant = basera_router::uploads::grant(&r, &k.path()).unwrap();
    let http = reqwest::Client::new();
    let call = |op: &str, body: serde_json::Value| {
        let url = format!("{base}/cluster/v1/uploads/{grant}/{op}");
        http.post(url).json(&body).send()
    };
    let started: serde_json::Value = call("start", serde_json::json!({"size": 1}))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = started["upload_id"].as_str().unwrap().to_owned();
    let part: serde_json::Value = call("part", serde_json::json!({"upload_id": id, "part": 1}))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let put = http
        .put(part["url"].as_str().unwrap())
        .body(vec![7u8; 16])
        .send()
        .await
        .unwrap();
    let etag = put.headers()["etag"].to_str().unwrap().to_owned();
    let aborted = call("abort", serde_json::json!({"upload_id": id}))
        .await
        .unwrap();
    assert_eq!(aborted.status(), 204);
    let finished = call(
        "complete",
        serde_json::json!({"upload_id": id, "etags": [etag]}),
    )
    .await
    .unwrap();
    assert!(!finished.status().is_success(), "{}", finished.status());
    let out = tempfile::tempdir().unwrap();
    let got = store.get(&store.ref_for(&k), &out.path().join("o")).await;
    assert!(got.is_err(), "no object was made");
}

#[tokio::test]
async fn a_store_that_takes_no_parts_gives_no_grant() {
    let Some((r, base, _lock)) = router_with(common::snapshot_store()).await else {
        return eprintln!("BASERA_TEST_PG unset: skipped");
    };
    assert_eq!(basera_router::uploads::grant(&r, &key(5).path()), None);
    // And its endpoints refuse a grant signed for it anyway.
    let resp = reqwest::Client::new()
        .post(format!("{base}/cluster/v1/uploads/junk/start"))
        .json(&serde_json::json!({"size": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
}

#[tokio::test]
async fn a_chunk_gets_the_routers_grant_and_never_a_clients() {
    let Some(store) = s3() else {
        return eprintln!("BASERA_TEST_S3 unset: skipped");
    };
    let Some(h) = common::harness_cfg(&[("c1", 4)], |c| c.snapshots = Some(store)).await else {
        return eprintln!("BASERA_TEST_PG unset: skipped");
    };
    let running = serde_json::json!({"spec": {"state": "Running", "resources": {"memory": "1Gi"}}});
    assert_eq!(h.put("acme", "a", running).await.status(), 201);
    let resp = h
        .http
        .post(format!("{}/snapshots", h.url("a")))
        .bearer_auth(&h.tokens["acme"])
        .header(basera_core::cluster::UPLOAD_GRANT, "forged")
        .json(&serde_json::json!({"name": "s1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201, "{}", resp.text().await.unwrap());
    let chunk = h.where_is("acme", "a").await;
    let grants = h.chunk(&chunk).fake.snapshot_grants.lock().unwrap().clone();
    assert_eq!(grants.len(), 1);
    let grant = grants[0].clone().expect("the chunk got a grant");
    assert_ne!(grant, "forged");
}
