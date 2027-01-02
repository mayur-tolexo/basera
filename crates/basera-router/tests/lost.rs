#![allow(clippy::unwrap_used, clippy::panic)]
//! RFC-0009: agents wait for a lost chunk, move to their backup after `move_after`, and a
//! returning chunk rescues a newer copy before deleting it.
mod common;
use basera_cluster::{ClusterStore, Phase, SnapshotFence};
use serde_json::{Value, json};
use std::time::Duration;

// Long enough that a slow runner still sees the agent Lost before it moves to its backup.
const MOVE_AFTER: Duration = Duration::from_secs(1);

async fn wait_phase(h: &common::Harness, name: &str, want: Phase) {
    for _ in 0..100 {
        if h.store.agent("acme", name).await.unwrap().map(|a| a.phase) == Some(want) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{name} never reached {want:?}");
}

/// The chunk keeps running but can't renew: its lease ends now.
async fn cut_off(h: &common::Harness, chunk: &str) {
    h.stop_renewing(chunk);
    // Twice, a pause apart: a renewal already in flight can't bring the lease back.
    for _ in 0..2 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        h.store
            .exec_for_tests(
                "update chunks set lease_until = now() - interval '1 second' where id = $1",
                &[&chunk],
            )
            .await
            .unwrap();
    }
}

async fn create(h: &common::Harness, name: &str) -> String {
    let r = h
        .put("acme", name, json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(r.status(), 201);
    h.where_is("acme", name).await
}

/// Records a backup of a running agent as its chunk does: claimed, then recorded not current.
async fn backup(h: &common::Harness, name: &str, seq: i64) {
    let row = h.store.agent("acme", name).await.unwrap().unwrap();
    let f = SnapshotFence {
        tenant: "acme".into(),
        name: name.into(),
        uid: row.uid,
        epoch: row.epoch,
        seq,
    };
    h.store.want_snapshot(&f, "default").await.unwrap();
    let r = h
        .store
        .record_snapshot(&f, "default", &format!("local:{name}/{seq}"), false, false)
        .await
        .unwrap();
    assert!(r.recorded);
}

#[tokio::test]
async fn a_running_agent_waits_for_its_chunk_and_carries_on_there() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    let home = create(&h, "a").await;
    cut_off(&h, &home).await;
    wait_phase(&h, "a", Phase::Lost).await;
    h.router.refresh_chunks().await.unwrap();
    let resp = h.call("acme", "a", "exec").await;
    assert_eq!(resp.status(), 503);
    assert_eq!(resp.headers()["retry-after"], "30");
    let v: Value = resp.json().await.unwrap();
    assert_eq!(v["code"], "agent_lost");
    assert_eq!(v["details"][0]["chunk"], home.as_str());
    assert!(v["details"][0]["lost_since"].as_str().is_some(), "{v}");
    let watch = h
        .http
        .post(format!("{}/files/watch", h.url("a")))
        .bearer_auth(&h.tokens["acme"])
        .json(&json!({"path": ""}))
        .send()
        .await
        .unwrap();
    assert_eq!(watch.status(), 503, "nor does a watch");
    let v: Value = watch.json().await.unwrap();
    assert_eq!(v["code"], "agent_lost");
    // Nor can a pipe attach or a tunnel, before any upgrade.
    for path in ["attach?pty=false&command=cat", "ports/8000/connect"] {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let url = format!(
            "{}/apis/basera.dev/v1alpha1/agents/a/{path}",
            h.base.replacen("http://", "ws://", 1)
        );
        let mut req = url.into_client_request().unwrap();
        req.headers_mut().insert(
            "authorization",
            format!("Bearer {}", h.tokens["acme"]).parse().unwrap(),
        );
        match tokio_tungstenite::connect_async(req).await {
            Err(tokio_tungstenite::tungstenite::Error::Http(r)) => {
                assert_eq!(r.status(), 503, "{path}")
            }
            other => panic!("{path}: {other:?}"),
        }
    }
    // An update can't reach it either, and says why.
    let r = h
        .put("acme", "a", json!({"spec": {"state": "Suspended"}}))
        .await;
    assert_eq!(r.status(), 503);
    let listed = h.list("acme").await;
    let a = listed
        .iter()
        .find(|a| a["metadata"]["name"] == "a")
        .unwrap();
    assert_eq!(a["status"]["phase"], "Lost");
    assert!(
        a["status"]["reason"]
            .as_str()
            .unwrap()
            .starts_with(&format!("chunk {home} lost since ")),
        "{a}"
    );
    // The chunk can reach the routers again: the agent is where it was, at the same epoch.
    h.chunk(&home)
        .renewing
        .store(true, std::sync::atomic::Ordering::SeqCst);
    wait_phase(&h, "a", Phase::Running).await;
    h.router.refresh_chunks().await.unwrap();
    let resp = h.call("acme", "a", "exec").await;
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.json::<Value>().await.unwrap()["chunk"], home.as_str());
    assert_eq!(h.store.agent("acme", "a").await.unwrap().unwrap().epoch, 1);
}

#[tokio::test]
async fn after_move_after_an_agent_wakes_from_its_backup_and_says_how_old_it_was() {
    let Some(h) = common::harness_cfg(&[("c1", 4), ("c2", 4)], |c| c.move_after = MOVE_AFTER).await
    else {
        return;
    };
    let home = create(&h, "a").await;
    backup(&h, "a", 1_765_000_000_000).await;
    cut_off(&h, &home).await;
    wait_phase(&h, "a", Phase::Lost).await;
    wait_phase(&h, "a", Phase::Suspended).await;
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(
        (row.chunk_id, row.moved_from.as_deref(), row.epoch),
        (None, Some(home.as_str()), 2)
    );
    h.router.refresh_chunks().await.unwrap();
    let resp = h.call("acme", "a", "exec").await;
    assert_eq!(resp.status(), 200);
    let other = if home == "c1" { "c2" } else { "c1" };
    assert_eq!(resp.json::<Value>().await.unwrap()["chunk"], other);
    let woke = h.chunk(other);
    assert_eq!(woke.restores()[0].2, "local:a/1765000000000");
    assert_eq!(
        woke.fake.restore_queries.lock().unwrap()[0].as_deref(),
        Some("backup_taken_ms=1765000000000"),
        "its journal says how old the backup was"
    );
}

/// A chunk's report of every unassigned copy it holds.
async fn report(h: &common::Harness, chunk: &str, copies: Value) -> Value {
    let r = chunk_call(
        h,
        "/cluster/v1/placements",
        json!({"chunk": chunk, "agents": copies, "complete": true}),
    )
    .await;
    assert_eq!(r.status(), 200);
    r.json().await.unwrap()
}

/// Agent `name` moved off its chunk to a backup after `move_after`, never woken; its chunk.
async fn moved_unwoken(h: &common::Harness, name: &str) -> (String, String) {
    let home = create(h, name).await;
    backup(h, name, 7).await;
    cut_off(h, &home).await;
    wait_phase(h, name, Phase::Suspended).await;
    let uid = h.store.agent("acme", name).await.unwrap().unwrap().uid;
    h.chunk(&home)
        .renewing
        .store(true, std::sync::atomic::Ordering::SeqCst);
    (home, uid)
}

#[tokio::test]
async fn a_chunk_back_with_the_copy_of_an_agent_nobody_woke_gets_it_back_with_its_spec() {
    let Some(h) = common::harness_cfg(&[("c1", 4), ("c2", 4)], |c| {
        c.move_after = MOVE_AFTER;
        // A slow runner's adopt must not look like a start whose router died.
        c.stale_start_after = Duration::from_secs(600);
    })
    .await
    else {
        return;
    };
    let (home, uid) = moved_unwoken(&h, "a").await;
    // Changed while it waited: put to sleep by its owner.
    assert_eq!(
        h.put(
            "acme",
            "a",
            json!({"spec": {"state": "Suspended", "env": [{"name": "K", "value": "v"}]}})
        )
        .await
        .status(),
        200
    );
    let v = report(
        &h,
        &home,
        json!([{"tenant": "acme", "name": "a", "uid": uid, "epoch": 1}]),
    )
    .await;
    assert_eq!(v["verdicts"], json!(["keep"]), "chunks never hear `adopt`");
    for _ in 0..100 {
        let row = h.store.agent("acme", "a").await.unwrap().unwrap();
        if row.chunk_id.is_some() && row.phase != Phase::Starting {
            assert_eq!(
                (
                    row.phase,
                    row.chunk_id.as_deref(),
                    row.epoch,
                    row.moved_from
                ),
                (Phase::Suspended, Some(home.as_str()), 3, None),
                "on its chunk again, forward a placement, its owner's state honoured"
            );
            let fake = &h.chunk(&home).fake;
            assert_eq!(
                fake.epochs.lock().unwrap()[&("acme".to_string(), "a".to_string())],
                "3"
            );
            assert_eq!(fake.puts.lock().unwrap().last().unwrap().1, "Suspended");
            assert!(
                h.chunk(&home).restores().is_empty(),
                "its own copy, nothing restored"
            );
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("not adopted: {:?}", h.store.agent("acme", "a").await);
}

#[tokio::test]
async fn a_chunk_back_without_the_copy_lets_the_agent_wake_from_its_backup() {
    let Some(h) = common::harness_cfg(&[("c1", 4), ("c2", 4)], |c| c.move_after = MOVE_AFTER).await
    else {
        return;
    };
    let (home, _) = moved_unwoken(&h, "a").await;
    // While the router can't answer, nothing changes.
    h.down.store(true, std::sync::atomic::Ordering::SeqCst);
    let r = chunk_call(
        &h,
        "/cluster/v1/placements",
        json!({"chunk": home, "agents": [], "complete": true}),
    )
    .await;
    assert_eq!(r.status(), 503);
    h.down.store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        h.store
            .agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .moved_from
            .as_deref(),
        Some(home.as_str())
    );
    // Its chunk came back empty: it no longer waits, and wakes from the backup.
    report(&h, &home, json!([])).await;
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!((row.chunk_id, row.moved_from), (None, None));
    h.router.refresh_chunks().await.unwrap();
    let resp = h.call("acme", "a", "exec").await;
    assert_eq!(resp.status(), 200);
    assert_eq!(
        h.store
            .agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .snapshot_ref
            .as_deref(),
        Some("local:a/7")
    );
}

#[tokio::test]
async fn a_wake_never_lands_on_a_chunk_still_holding_a_copy_to_rescue() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    let home = create(&h, "a").await;
    common::record(&h.store, "acme", "a", 1).await;
    // Woken elsewhere once, then asleep with no chunk while `home` is back with its copy.
    h.store
        .exec_for_tests(
            "update agents set phase = 'Suspended', chunk_id = null, epoch = epoch + 1,
               moved_from = $1 where tenant = 'acme' and name = 'a'",
            &[&home],
        )
        .await
        .unwrap();
    h.router.refresh_chunks().await.unwrap();
    for _ in 0..3 {
        let resp = h.call("acme", "a", "exec").await;
        assert_eq!(resp.status(), 200);
        assert_ne!(resp.json::<Value>().await.unwrap()["chunk"], home.as_str());
        h.store
            .exec_for_tests(
                "update agents set phase = 'Suspended', chunk_id = null, epoch = epoch + 1
                 where tenant = 'acme' and name = 'a'",
                &[],
            )
            .await
            .unwrap();
        h.router.forget("acme", "a");
    }
}

#[tokio::test]
async fn a_wake_avoids_a_chunk_uploading_its_copy_after_it_stopped_waiting() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    let home = create(&h, "a").await;
    common::record(&h.store, "acme", "a", 1).await;
    let uid = h.store.agent("acme", "a").await.unwrap().unwrap().uid;
    // Moved, never woken, the retention passed, and `home` is uploading its copy now.
    h.store
        .exec_for_tests(
            "update agents set phase = 'Suspended', chunk_id = null, epoch = epoch + 1,
               lost_from = 'Running', moved_from = null where tenant = 'acme' and name = 'a'",
            &[],
        )
        .await
        .unwrap();
    let (basera_cluster::NamedClaim::Reserved(_), _) = h
        .store
        .claim_named(
            "acme",
            "a",
            &uid,
            2,
            "rescued-1",
            "local:r",
            Duration::from_secs(60),
        )
        .await
        .unwrap()
    else {
        panic!("claim");
    };
    h.store
        .mark_rescue("acme", &uid, "rescued-1", &home)
        .await
        .unwrap();
    h.router.refresh_chunks().await.unwrap();
    let resp = h.call("acme", "a", "exec").await;
    assert_eq!(resp.status(), 200);
    assert_ne!(resp.json::<Value>().await.unwrap()["chunk"], home.as_str());
}

/// A chunk's call to the router, as the default pool.
async fn chunk_call(h: &common::Harness, path: &str, body: Value) -> reqwest::Response {
    h.http
        .post(format!("{}{path}", h.base))
        .header("x-basera-pool", "default")
        .header("x-basera-cluster-secret", common::pool_secret("default"))
        .json(&body)
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn a_returning_chunk_rescues_a_newer_copy_before_dropping_it() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    let home = create(&h, "a").await;
    create(&h, "gone").await;
    backup(&h, "a", 7).await;
    let uid = h.store.agent("acme", "a").await.unwrap().unwrap().uid;
    h.lose(&home).await;
    // Woken elsewhere from its backup: the lost chunk's copy is newer.
    h.router.refresh_chunks().await.unwrap();
    assert_eq!(h.call("acme", "a", "exec").await.status(), 200);
    let copy =
        |name: &str, uid: &str| json!({"tenant": "acme", "name": name, "uid": uid, "epoch": 1});
    let gone_uid = h.store.agent("acme", "gone").await.unwrap().unwrap().uid;
    assert_eq!(h.delete("acme", "gone").await.status(), 200);
    let r = chunk_call(
        &h,
        "/cluster/v1/placements",
        json!({"chunk": home, "agents": [copy("a", &uid), copy("gone", &gone_uid)]}),
    )
    .await;
    assert_eq!(r.status(), 200);
    assert_eq!(
        r.json::<Value>().await.unwrap()["verdicts"],
        json!(["rescue", "drop"])
    );
    // Another chunk can't claim this chunk's rescue.
    let mut body = copy("a", &uid);
    body["chunk"] = json!("c9");
    assert_eq!(
        chunk_call(&h, "/cluster/v1/snapshots/rescue", body)
            .await
            .status(),
        409
    );
    let mut body = copy("a", &uid);
    body["chunk"] = json!(home);
    let r = chunk_call(&h, "/cluster/v1/snapshots/rescue", body.clone()).await;
    assert_eq!(r.status(), 200);
    let claim: Value = r.json().await.unwrap();
    let snapshot = claim["snapshot"].as_str().unwrap().to_owned();
    assert!(snapshot.starts_with("rescued-"), "{snapshot}");
    let url = claim["url"].as_str().unwrap();
    let url = if url.starts_with('/') {
        format!("{}{url}", h.base)
    } else {
        url.to_owned()
    };
    assert!(
        h.http
            .put(url)
            .body("tar")
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    body["snapshot"] = json!(snapshot);
    body["claim"] = claim["claim"].clone();
    body["size"] = json!(3);
    body["memory"] = json!(false);
    body["sealed"] = json!(false);
    let r = chunk_call(&h, "/cluster/v1/snapshots/rescued", body).await;
    assert_eq!(r.json::<Value>().await.unwrap()["recorded"], true);
    let named = h.store.named_snapshots("acme", &uid).await.unwrap();
    assert_eq!(named.len(), 1);
    assert_eq!(named[0].name, snapshot);
    // Rescued: the copy can go now.
    let r = chunk_call(
        &h,
        "/cluster/v1/placements",
        json!({"chunk": home, "agents": [copy("a", &uid)]}),
    )
    .await;
    assert_eq!(
        r.json::<Value>().await.unwrap()["verdicts"],
        json!(["drop"])
    );
    assert!(named[0].rescue, "expires, and never counts toward keep");
}

#[tokio::test]
async fn a_lease_says_when_the_chunks_agents_may_run_elsewhere() {
    let Some(h) = common::harness_cfg(&[], |c| {
        c.lost_after = Duration::from_secs(10);
        c.move_after = Duration::from_secs(900);
    })
    .await
    else {
        return;
    };
    let r = chunk_call(
        &h,
        "/cluster/v1/lease",
        json!({"id": "n1", "endpoint": "127.0.0.1:1", "labels": {},
               "capacity": {"cpuMillis": 1000, "memoryBytes": 1u64 << 30, "cpuOvercommit": 1.0},
               "ttlSeconds": 10}),
    )
    .await;
    assert_eq!(
        r.json::<Value>().await.unwrap()["giveUpAfterSeconds"],
        10 + 10 + 900
    );
}

#[tokio::test]
async fn the_router_counts_lost_agents() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    create(&h, "a").await;
    cut_off(&h, "c1").await;
    wait_phase(&h, "a", Phase::Lost).await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/metrics", l.local_addr().unwrap());
    let app = basera_router::scale::metrics(h.router.clone());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let text = reqwest::get(&url).await.unwrap().text().await.unwrap();
    assert!(
        text.contains("basera_cluster_agents_lost{pool=\"default\"} 1"),
        "{text}"
    );
}

#[tokio::test]
async fn discovery_skips_a_chunk_whose_lease_outlived_it() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    // Chunks map in no fixed order: with three dead, one is almost always asked first.
    for id in ["d1", "d2", "d3"] {
        common::register_at(&h.store, id, "127.0.0.1:1", 4, Duration::from_secs(60)).await;
    }
    h.router.refresh_chunks().await.unwrap();
    assert_eq!(h.router.chunks().len(), 4);
    let r = h
        .http
        .get(format!("{}/apis", h.base))
        .bearer_auth(&h.tokens["acme"])
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
}
