#![allow(clippy::unwrap_used, clippy::panic)]
mod common;
use basera_cluster::{ClusterStore, Phase};
use serde_json::json;
use std::time::Duration;

async fn wait_phase(h: &common::Harness, name: &str, want: Phase) {
    for _ in 0..60 {
        if h.store.agent("acme", name).await.unwrap().map(|a| a.phase) == Some(want) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{name} never reached {want:?}");
}

#[tokio::test]
async fn a_lost_chunks_agents_wake_elsewhere() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Suspended"}}))
            .await
            .status(),
        201
    );
    common::record(&h.store, "acme", "a", 1).await;
    let lost = h.where_is("acme", "a").await;
    end_lease(&h, &lost).await;
    // No one marks it by hand: the controller notices the lapsed lease, and the agent's
    // snapshot holds all of it, so it need not wait for the chunk.
    for _ in 0..60 {
        if h.store
            .agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .chunk_id
            .is_none()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    wait_phase(&h, "a", Phase::Suspended).await;
    h.router.refresh_chunks().await.unwrap();
    let resp = h.call("acme", "a", "exec").await;
    assert_eq!(resp.status(), 200);
    let other = if lost == "c1" { "c2" } else { "c1" };
    assert_eq!(
        resp.json::<serde_json::Value>().await.unwrap()["chunk"],
        other
    );
}

#[tokio::test]
async fn the_controller_forgets_chunks_lost_long_enough() {
    let Some(h) = common::harness_cfg(&[("c1", 4), ("c2", 4)], |c| {
        c.forget_lost_after = Duration::from_millis(500)
    })
    .await
    else {
        return;
    };
    end_lease(&h, "c1").await;
    for _ in 0..60 {
        let ids: Vec<String> = h
            .store
            .chunks()
            .await
            .unwrap()
            .into_iter()
            .map(|c| c.id)
            .collect();
        if ids == ["c2"] {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "c1 was never forgotten: {:?}",
        h.store.chunks().await.unwrap()
    );
}

#[tokio::test]
async fn agents_without_a_backup_fail_visibly_after_move_after() {
    let Some(h) = common::harness_cfg(&[("c1", 4), ("c2", 4)], |c| {
        c.move_after = Duration::from_millis(300)
    })
    .await
    else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let lost = h.where_is("acme", "a").await;
    end_lease(&h, &lost).await;
    wait_phase(&h, "a", Phase::Failed).await;
    h.router.refresh_chunks().await.unwrap();
    let resp = h.call("acme", "a", "exec").await;
    assert_eq!(resp.status(), 409);
    let v: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(v["code"], "agent_failed");
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains(&format!("comes back if chunk {lost} does")),
        "{v}"
    );
    assert_eq!(
        h.delete("acme", "a").await.status(),
        200,
        "its name is usable again"
    );
    h.router.refresh_chunks().await.unwrap();
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
}

#[tokio::test]
async fn one_router_controls_at_a_time() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    let second = h.second_router().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(h.router.leading() as u8 + second.router.leading() as u8, 1);
}

#[tokio::test]
async fn stale_starts_are_settled() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    // One the chunk really runs, one it never got (its router died before forwarding, so it
    // never ran).
    assert_eq!(
        h.put("acme", "running", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    common::place(&h.store, "acme", "ghost", "c1").await;
    for n in ["running", "ghost"] {
        h.store
            .exec_for_tests(
                "update agents set phase = 'Starting', phase_since = now() - interval '1 hour',
                   ran_epoch = case when name = 'ghost' then null else ran_epoch end
                 where tenant = 'acme' and name = $1",
                &[&n],
            )
            .await
            .unwrap();
    }
    for _ in 0..50 {
        let ghost = h.store.agent("acme", "ghost").await.unwrap().unwrap();
        let running = h.store.agent("acme", "running").await.unwrap().unwrap();
        if ghost.phase == Phase::Failed && running.phase == Phase::Running {
            assert_eq!(ghost.failure_reason.as_deref(), Some("start interrupted"));
            let list = h.list("acme").await;
            let g = list
                .iter()
                .find(|a| a["metadata"]["name"] == "ghost")
                .unwrap();
            assert_eq!(g["status"]["reason"], "start interrupted");
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("stale starts were not settled");
}

#[tokio::test]
async fn a_half_done_wake_is_abandoned_not_run() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    // The chunk has the agent only as the first wake step left it: created suspended.
    assert_eq!(
        h.put("acme", "half", json!({"spec": {"state": "Suspended"}}))
            .await
            .status(),
        201
    );
    common::record(&h.store, "acme", "half", 1).await;
    h.store
        .exec_for_tests(
            "update agents set phase = 'Starting', phase_since = now() - interval '1 hour'
             where tenant = 'acme' and name = 'half'",
            &[],
        )
        .await
        .unwrap();
    for _ in 0..50 {
        let row = h.store.agent("acme", "half").await.unwrap().unwrap();
        if row.phase != Phase::Starting {
            assert_eq!((row.phase, row.chunk_id), (Phase::Suspended, None));
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the stale start was not settled");
}

/// The chunk stops and its lease ends now; the others keep theirs, however slow the runner.
async fn end_lease(h: &common::Harness, chunk: &str) {
    h.chunk(chunk).stop();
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

/// Puts an empty snapshot under `name`, made `age` ago.
async fn put_snapshot(
    store: &dyn basera_snapshot::SnapshotStore,
    name: &str,
    age: Duration,
) -> String {
    let made = chrono::Utc::now().timestamp_millis() - age.as_millis() as i64;
    let key = basera_snapshot::SnapshotKey {
        tenant: "acme".into(),
        name: name.into(),
        epoch: 1,
        seq: made as u64,
        named: None,
    };
    let f = tempfile::NamedTempFile::new().unwrap();
    store.put(&key, f.path()).await.unwrap().0
}

#[tokio::test]
async fn a_sweep_deletes_only_old_snapshots_nothing_refers_to() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    let store = h.router.config().snapshots.clone().unwrap();
    let old = Duration::from_secs(2 * 3600);
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let uid = h.store.agent("acme", "a").await.unwrap().unwrap().uid;
    // The agent's own, and one a named snapshot holds: both kept however old.
    let its = put_snapshot(store.as_ref(), "a", old).await;
    h.store
        .exec_for_tests(
            "update agents set snapshot_ref = $1 where tenant = 'acme' and name = 'a'",
            &[&its],
        )
        .await
        .unwrap();
    let named = put_snapshot(store.as_ref(), "a", old + Duration::from_secs(1)).await;
    h.store
        .exec_for_tests(
            "insert into named_snapshots (tenant, agent_uid, name, snapshot_ref, epoch, state)
             values ('acme', $1, 'keep', $2, 1, 'ready')",
            &[&uid, &named],
        )
        .await
        .unwrap();
    // A backup whose agent was deleted while it uploaded, and one still within the grace.
    let orphan = put_snapshot(store.as_ref(), "gone", old).await;
    let fresh = put_snapshot(store.as_ref(), "gone", Duration::from_secs(60)).await;

    assert_eq!(h.router.sweep_snapshots().await, 1);
    let mut left: Vec<String> = store
        .list("tenants/")
        .await
        .unwrap()
        .unwrap()
        .into_iter()
        .map(|r| r.0)
        .collect();
    left.sort();
    let mut want = vec![its, named, fresh];
    want.sort();
    assert_eq!(left, want, "{orphan} alone was deleted");
    assert_eq!(
        h.router.sweep_snapshots().await,
        0,
        "nothing more to delete"
    );
}

/// `name` suspended with its latest state recorded in the store, as a suspend upload leaves it.
async fn suspended_with_snapshot(h: &common::Harness, name: &str) {
    h.put("acme", name, json!({"spec": {"state": "Running"}}))
        .await;
    h.put("acme", name, json!({"spec": {"state": "Suspended"}}))
        .await;
    wait_phase(h, name, Phase::Suspended).await;
    let row = h.store.agent("acme", name).await.unwrap().unwrap();
    let f = basera_cluster::SnapshotFence {
        tenant: "acme".into(),
        name: name.into(),
        uid: row.uid,
        epoch: row.epoch,
        seq: 1,
    };
    h.store.want_snapshot(&f, "default").await.unwrap();
    let r = h
        .store
        .record_snapshot(&f, "default", &format!("local:{name}/1"), true, true)
        .await
        .unwrap();
    assert!(r.recorded);
}

#[tokio::test]
async fn long_suspended_agents_are_released_to_the_store() {
    let Some(h) = common::harness_cfg(&[("c1", 4)], |c| {
        c.release_suspended_after = Duration::from_secs(3600)
    })
    .await
    else {
        return;
    };
    suspended_with_snapshot(&h, "old").await;
    suspended_with_snapshot(&h, "new").await;
    h.put("acme", "running", json!({"spec": {"state": "Running"}}))
        .await;
    h.store
        .exec_for_tests(
            "update agents set phase_since = now() - interval '2 hours' where name = 'old'",
            &[],
        )
        .await
        .unwrap();
    let before = h.store.agent("acme", "old").await.unwrap().unwrap();

    assert_eq!(h.router.release_suspended().await, 1);
    let old = h.store.agent("acme", "old").await.unwrap().unwrap();
    assert_eq!(
        (old.chunk_id.as_deref(), old.epoch),
        (None, before.epoch + 1)
    );
    assert_eq!(
        old.phase,
        Phase::Suspended,
        "still suspended, just off its chunk"
    );
    // The chunk's copy, made at the old placement, is dropped, not rescued.
    let copy = basera_cluster::LocalCopy {
        tenant: "acme".into(),
        name: "old".into(),
        uid: old.uid.clone(),
        epoch: before.epoch,
    };
    assert_eq!(
        basera_cluster::verdict(Some(&old), "c1", &copy),
        basera_cluster::Verdict::Drop
    );
    for name in ["new", "running"] {
        let row = h.store.agent("acme", name).await.unwrap().unwrap();
        assert_eq!(
            row.chunk_id.as_deref(),
            Some("c1"),
            "{name} keeps its chunk"
        );
    }
    assert_eq!(
        h.router.release_suspended().await,
        0,
        "nothing left to release"
    );

    // A call wakes it from the store.
    assert_eq!(h.call("acme", "old", "exec").await.status(), 200);
    assert!(
        h.store
            .agent("acme", "old")
            .await
            .unwrap()
            .unwrap()
            .chunk_id
            .is_some()
    );
}
