#![allow(clippy::unwrap_used)]
mod common;
use basera_cluster::{ClusterStore, JournalEntry};
use serde_json::{Value, json};

const HASH: &str = "0123456789abcdef0123456789abcdef";
const A: &str = "/apis/basera.dev/v1alpha1/agents";

fn day(offset: i64) -> String {
    (chrono::Utc::now().date_naive() + chrono::Duration::days(offset))
        .format("%Y-%m-%d")
        .to_string()
}

/// A step a chunk shipped, with an after frame expiring `days` from now.
fn step(uid: &str, seq: i64, days: i64) -> JournalEntry {
    JournalEntry {
        tenant: "acme".into(),
        agent: "a".into(),
        uid: format!("local-{uid}"),
        seq,
        at: chrono::Utc::now(),
        kind: "display_step".into(),
        principal: "token:ci".into(),
        detail: json!({"at": chrono::Utc::now().to_rfc3339(), "duration_ms": 3, "via": "api",
            "actions": {"type": 1}, "typed_chars": 7, "key_presses": 0, "ok": true,
            "after": {"id": format!("{}.{HASH}", day(days)), "at": "2026-01-01T00:00:00Z",
                      "width": 640, "height": 360}}),
        cursor: 0,
        cluster_uid: Some(uid.into()),
    }
}

/// Upload URLs for `frames` of agent `a`, as its chunk asks for them.
async fn upload_urls(
    h: &common::Harness,
    uid: &str,
    epoch: i64,
    frames: &[String],
) -> reqwest::Response {
    h.http
        .post(format!("{}/cluster/v1/recordings/upload", h.base))
        .header("x-basera-pool", "default")
        .header("x-basera-cluster-secret", common::pool_secret("default"))
        .json(&json!({"tenant": "acme", "name": "a", "uid": uid, "epoch": epoch, "frames": frames}))
        .send()
        .await
        .unwrap()
}

async fn get(h: &common::Harness, path: &str) -> reqwest::Response {
    h.http
        .get(format!("{}{A}/a/{path}", h.base))
        .bearer_auth(&h.tokens["acme"])
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn a_recording_is_kept_by_the_routers_and_outlives_its_agent() {
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| c.audit = true).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    let frame = format!("{}.{HASH}", day(30));

    // Fenced like a backup: a stale epoch gets no URL.
    let stale = upload_urls(&h, &row.uid, row.epoch + 1, std::slice::from_ref(&frame)).await;
    assert_eq!(stale.status(), 409);
    let bad = upload_urls(&h, &row.uid, row.epoch, &["../../x".into()]).await;
    assert_eq!(bad.status(), 400);
    let urls: Value = upload_urls(&h, &row.uid, row.epoch, std::slice::from_ref(&frame))
        .await
        .json()
        .await
        .unwrap();
    let url = urls["urls"][&frame].as_str().unwrap();
    let put = h
        .http
        .put(format!("{}{url}", h.base))
        .body(b"\xff\xd8jpeg".to_vec())
        .send()
        .await
        .unwrap();
    assert!(put.status().is_success(), "{:?}", put.text().await);

    // Steps shipped by its chunks, in order; an expired one is left out.
    h.store
        .insert_journal(
            &[
                step(&row.uid, 1, -1),
                step(&row.uid, 2, 30),
                step(&row.uid, 3, 30),
            ],
            "default",
        )
        .await
        .unwrap();
    let list: Value = get(&h, "recording").await.json().await.unwrap();
    let items = list["items"].as_array().unwrap();
    assert_eq!(items.len(), 2, "{list}");
    assert_eq!(items[0]["principal"], "token:ci");
    assert_eq!(items[0]["typed_chars"], 7);
    let page: Value = get(&h, "recording?limit=1").await.json().await.unwrap();
    let next = page["continue"].as_str().unwrap();
    let rest: Value = get(&h, &format!("recording?after={next}"))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(rest["items"].as_array().unwrap().len(), 1);

    let f = get(&h, &format!("recording/frames/{frame}")).await;
    assert_eq!(f.status(), 200);
    assert_eq!(f.bytes().await.unwrap().as_ref(), b"\xff\xd8jpeg");
    let tar = get(&h, "recording/export").await.bytes().await.unwrap();
    let mut names: Vec<String> = tar::Archive::new(tar.as_ref())
        .entries()
        .unwrap()
        .map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, [format!("frames/{frame}.jpg"), "steps.jsonl".into()]);

    // Deleted, its recording stays readable by uid until it expires.
    let gone = h
        .http
        .delete(format!("{}{A}/a", h.base))
        .bearer_auth(&h.tokens["acme"])
        .send()
        .await
        .unwrap();
    assert!(gone.status().is_success());
    assert_eq!(get(&h, "recording").await.status(), 404);
    let by_uid: Value = get(&h, &format!("recording?uid={}", row.uid))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(by_uid["items"].as_array().unwrap().len(), 2);
    assert_eq!(get(&h, "recording?uid=someone-else").await.status(), 404);
    let f = get(&h, &format!("recording/frames/{frame}?uid={}", row.uid)).await;
    assert_eq!(f.status(), 200);
}

#[tokio::test]
async fn expired_days_of_frames_are_deleted_from_the_store() {
    // Only the pass below sweeps.
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
        c.audit = true;
        c.snapshot_gc_every = std::time::Duration::from_secs(3600);
    })
    .await
    else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    let old = format!("{}.{HASH}", day(-2));
    assert_eq!(
        upload_urls(&h, &row.uid, row.epoch, std::slice::from_ref(&old))
            .await
            .status(),
        400,
        "no URL for a frame already expired"
    );
    let store = h.router.config().snapshots.clone().unwrap();
    for d in [day(-2), day(1)] {
        let path = format!("recordings/{d}/acme/{}/{HASH}.jpg", row.uid);
        let url = store
            .presign_put_file(&path, std::time::Duration::from_secs(60))
            .unwrap();
        let put = h
            .http
            .put(format!("{}{url}", h.base))
            .body(b"x".to_vec())
            .send()
            .await
            .unwrap();
        assert!(put.status().is_success(), "{:?}", put.text().await);
    }
    assert_eq!(h.router.expire_recordings().await, 1);
    assert_eq!(store.list_dirs("recordings/").await.unwrap(), [day(1)]);
}

#[tokio::test]
async fn recording_is_refused_where_the_routers_cant_keep_it() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let r = h
        .put(
            "acme",
            "a",
            json!({"spec": {"state": "Running", "recording": {"display": true}}}),
        )
        .await;
    assert_eq!(r.status(), 422);
    let body: Value = r.json().await.unwrap();
    assert_eq!(body["code"], "recording_unavailable");
    let class = h
        .http
        .put(format!(
            "{}/apis/basera.dev/v1alpha1/agentclasses/desk",
            h.base
        ))
        .bearer_auth(&h.tokens["acme"])
        .json(&json!({"kind": "AgentClass", "metadata": {"name": "desk"},
                      "spec": {"runtimeClass": "light", "recording": {"display": true}}}))
        .send()
        .await
        .unwrap();
    assert_eq!(class.status(), 422);
}
