#![allow(clippy::unwrap_used, clippy::expect_used)]
use basera_cluster::*;
use std::time::Duration;

/// Tests share one database: each holds this lock for its whole run.
static DB: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Db {
    _lock: tokio::sync::MutexGuard<'static, ()>,
    store: PgStore,
}

impl std::ops::Deref for Db {
    type Target = PgStore;
    fn deref(&self) -> &PgStore {
        &self.store
    }
}

async fn store() -> Option<Db> {
    let dsn = std::env::var("BASERA_TEST_PG").ok()?;
    let lock = DB.lock().await;
    let s = PgStore::connect(&dsn).await.unwrap();
    s.migrate().await.unwrap();
    s.reset_for_tests().await.unwrap();
    Some(Db {
        _lock: lock,
        store: s,
    })
}

fn reg(id: &str, mem_gib: i64) -> ChunkRegistration {
    ChunkRegistration {
        warm_wanted: serde_json::json!({}),
        stopping: false,
        id: id.into(),
        pool: "default".into(),
        endpoint: format!("{id}:7878"),
        labels: serde_json::json!({}),
        capacity: ChunkCapacity {
            cpu_millis: 4000,
            memory_bytes: mem_gib << 30,
            cpu_overcommit: 1.0,
            disk: None,
            devices: Default::default(),
        },
        warm: serde_json::json!({}),
    }
}

fn agent(tenant: &str, name: &str, mem_gib: i64) -> NewAgent {
    NewAgent {
        tenant: tenant.into(),
        name: name.into(),
        uid: uuid::Uuid::now_v7().to_string(),
        pool: "default".into(),
        spec: serde_json::json!({"state": "Running"}),
        need: Need {
            cpu_millis: 500,
            memory_bytes: mem_gib << 30,
            disk_bytes: 0,
            devices: Default::default(),
        },
    }
}

#[tokio::test]
async fn placement_reserves_and_refuses_when_full() {
    let Some(s) = store().await else {
        return eprintln!("BASERA_TEST_PG unset: skipped");
    };
    s.renew_chunk(&reg("c1", 4), Duration::from_secs(10))
        .await
        .unwrap();
    assert!(matches!(
        s.place(&agent("acme", "a", 3), "c1").await.unwrap(),
        Placed::Created(_)
    ));
    assert!(matches!(
        s.place(&agent("acme", "b", 2), "c1").await.unwrap(),
        Placed::NoRoom
    ));
    assert_eq!(s.chunks().await.unwrap()[0].reserved.memory_bytes, 3 << 30);
    assert!(matches!(
        s.place(&agent("acme", "a", 1), "c1").await.unwrap(),
        Placed::Exists(_)
    ));
    assert_eq!(s.chunks().await.unwrap()[0].reserved.memory_bytes, 3 << 30);
}

#[tokio::test]
async fn a_chunks_disk_and_an_agents_disk_sizes_are_kept() {
    let Some(s) = store().await else { return };
    let ttl = Duration::from_secs(10);
    s.renew_chunk(&reg("c1", 4), ttl).await.unwrap();
    assert_eq!(
        s.chunks().await.unwrap()[0].capacity.disk,
        None,
        "a chunk that reports no disk: unknown"
    );
    let disk = ChunkDisk {
        free_bytes: 400 << 30,
        total_bytes: 1000 << 30,
        promised_bytes: 30 << 30,
        checkpoint_reserve_bytes: 2 << 30,
        floor_bytes: 150 << 30,
        overcommit: 3.0,
        reserve_checkpoints: false,
    };
    let mut r = reg("c1", 4);
    r.capacity.disk = Some(disk);
    s.renew_chunk(&r, ttl).await.unwrap();
    assert_eq!(s.chunks().await.unwrap()[0].capacity.disk, Some(disk));
    // A chunk rolled back to a release that predates disk reports clears them.
    s.renew_chunk(&reg("c1", 4), ttl).await.unwrap();
    assert_eq!(s.chunks().await.unwrap()[0].capacity.disk, None);

    let mut a = agent("acme", "a", 1);
    a.need.disk_bytes = 10 << 30;
    assert!(matches!(
        s.place(&a, "c1").await.unwrap(),
        Placed::Created(_)
    ));
    let row = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.need.disk_bytes, 10 << 30);
    let mut need = row.need.clone();
    need.disk_bytes = 20 << 30;
    s.update_spec("acme", "a", &row.spec, need).await.unwrap();
    assert_eq!(
        s.agent("acme", "a").await.unwrap().unwrap().need.disk_bytes,
        20 << 30
    );
}

fn gpus(n: i64) -> Devices {
    [("nvidia.com/gpu".to_owned(), n)].into()
}

/// A chunk offering `n` GPUs.
fn gpu_chunk(id: &str, n: i64) -> ChunkRegistration {
    let mut r = reg(id, 64);
    r.capacity.devices = gpus(n);
    r
}

fn gpu_agent(name: &str, n: i64) -> NewAgent {
    let mut a = agent("acme", name, 1);
    a.need.devices = gpus(n);
    a
}

#[tokio::test]
async fn devices_are_reserved_and_released_like_cpu_and_memory() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&gpu_chunk("g1", 2), Duration::from_secs(10))
        .await
        .unwrap();
    s.renew_chunk(&reg("plain", 64), Duration::from_secs(10))
        .await
        .unwrap();
    assert!(
        matches!(
            s.place(&gpu_agent("on-plain", 1), "plain").await.unwrap(),
            Placed::NoRoom
        ),
        "a chunk that reports no devices has none"
    );
    assert!(matches!(
        s.place(&gpu_agent("a", 1), "g1").await.unwrap(),
        Placed::Created(_)
    ));
    assert!(matches!(
        s.place(&gpu_agent("b", 2), "g1").await.unwrap(),
        Placed::NoRoom
    ));
    assert!(matches!(
        s.place(&gpu_agent("b", 1), "g1").await.unwrap(),
        Placed::Created(_)
    ));
    let g1 = |cs: Vec<ChunkRow>| cs.into_iter().find(|c| c.id == "g1").unwrap();
    let c = g1(s.chunks().await.unwrap());
    assert_eq!(c.capacity.devices, gpus(2));
    assert_eq!(c.reserved.devices, gpus(2));
    assert_eq!(
        s.agent("acme", "a").await.unwrap().unwrap().need.devices,
        gpus(1)
    );
    assert!(matches!(
        s.place(&gpu_agent("c", 1), "g1").await.unwrap(),
        Placed::NoRoom
    ));

    s.set_phase("acme", "a", &[Phase::Starting], Phase::Suspended, true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g1(s.chunks().await.unwrap()).reserved.devices, gpus(1));
    // A renewal recounts what the agents holding room need.
    s.renew_chunk(&gpu_chunk("g1", 2), Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(g1(s.chunks().await.unwrap()).reserved.devices, gpus(1));
    assert!(matches!(
        s.place(&gpu_agent("c", 1), "g1").await.unwrap(),
        Placed::Created(_)
    ));
    assert!(!s.reserve_again("acme", "a").await.unwrap(), "both taken");
    assert!(s.delete_agent("acme", "c").await.unwrap());
    assert!(s.reserve_again("acme", "a").await.unwrap());

    // Growing in place needs the devices free; shrinking gives them back.
    let spec = serde_json::json!({});
    let mut more = s.agent("acme", "a").await.unwrap().unwrap().need;
    more.devices = gpus(2);
    assert!(!s.resize_in_place("acme", "a", &spec, more).await.unwrap());
    let mut none = s.agent("acme", "a").await.unwrap().unwrap().need;
    none.devices = Devices::new();
    assert!(s.resize_in_place("acme", "a", &spec, none).await.unwrap());
    assert_eq!(g1(s.chunks().await.unwrap()).reserved.devices, gpus(1));
    s.renew_chunk(&gpu_chunk("g1", 2), Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(
        g1(s.chunks().await.unwrap()).reserved.devices,
        gpus(1),
        "the recount agrees"
    );
}

#[tokio::test]
async fn an_older_chunk_reports_no_devices_and_gets_no_agent_asking() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&gpu_chunk("g1", 1), Duration::from_secs(10))
        .await
        .unwrap();
    // Rolled back to a release without accelerators: its renewal carries none.
    s.renew_chunk(&reg("g1", 64), Duration::from_secs(10))
        .await
        .unwrap();
    assert!(s.chunks().await.unwrap()[0].capacity.devices.is_empty());
    assert!(matches!(
        s.place(&gpu_agent("a", 1), "g1").await.unwrap(),
        Placed::NoRoom
    ));
    assert!(matches!(
        s.place(&agent("acme", "plain", 1), "g1").await.unwrap(),
        Placed::Created(_)
    ));
}

#[tokio::test]
async fn same_name_in_two_tenants_are_two_rows() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    s.place(&agent("acme", "demo", 1), "c1").await.unwrap();
    s.place(&agent("globex", "demo", 1), "c1").await.unwrap();
    assert_eq!(s.agents("acme").await.unwrap().len(), 1);
    assert_eq!(s.agents("globex").await.unwrap().len(), 1);
}

#[tokio::test]
async fn expired_or_unknown_chunks_take_nothing() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("old", 8), Duration::from_millis(1))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(matches!(
        s.place(&agent("acme", "a", 1), "old").await.unwrap(),
        Placed::NoRoom
    ));
    assert!(matches!(
        s.place(&agent("acme", "a", 1), "nope").await.unwrap(),
        Placed::NoRoom
    ));
}

#[tokio::test]
async fn phases_release_and_reserve_again() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 2), Duration::from_secs(10))
        .await
        .unwrap();
    s.place(&agent("acme", "a", 2), "c1").await.unwrap();
    s.set_phase("acme", "a", &[Phase::Starting], Phase::Running, false)
        .await
        .unwrap()
        .unwrap();
    assert!(
        s.set_phase("acme", "a", &[Phase::Paused], Phase::Suspended, true)
            .await
            .unwrap()
            .is_none()
    );
    s.set_phase("acme", "a", &[Phase::Running], Phase::Suspended, true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s.chunks().await.unwrap()[0].reserved.memory_bytes, 0);
    assert!(s.reserve_again("acme", "a").await.unwrap());
    assert_eq!(s.chunks().await.unwrap()[0].reserved.memory_bytes, 2 << 30);
    assert!(s.delete_agent("acme", "a").await.unwrap());
    assert_eq!(s.chunks().await.unwrap()[0].reserved.memory_bytes, 0);
}

#[tokio::test]
async fn agent_changes_are_notified() {
    let Some(s) = store().await else { return };
    let mut rx = s.listen_agents().await.unwrap();
    s.renew_chunk(&reg("c1", 2), Duration::from_secs(10))
        .await
        .unwrap();
    s.place(&agent("acme", "n", 1), "c1").await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, "acme/n");
}

#[tokio::test]
async fn shared_objects_and_tokens_round_trip() {
    let Some(s) = store().await else { return };
    let o = SharedObject {
        kind: "AgentClass".into(),
        tenant: "".into(),
        name: "default".into(),
        body: serde_json::json!({"spec": {}}),
        version: 0,
    };
    s.put_shared(&o).await.unwrap();
    assert_eq!(s.shared().await.unwrap().len(), 1);
    assert!(s.delete_shared("AgentClass", "", "default").await.unwrap());
    let t = TokenRow {
        id: "abc".into(),
        name: "ci".into(),
        tenant: "acme".into(),
        platform_admin: false,
        secret_sha256: "00".into(),
        created_at: chrono::Utc::now(),
        expires_at: None,
        revoked_at: None,
        labels: [("team".to_owned(), "red".to_owned())].into(),
    };
    s.put_token(&t).await.unwrap();
    let got = s.token("abc").await.unwrap().unwrap();
    assert_eq!(
        (got.tenant.as_str(), got.labels["team"].as_str()),
        ("acme", "red")
    );
    assert!(s.revoke_token("abc").await.unwrap());
}

#[tokio::test]
async fn the_change_feed_ends_when_its_connection_dies() {
    let Some(s) = store().await else { return };
    let mut rx = s.listen_agents().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    s.exec_for_tests(
        "select pg_terminate_backend(pid) from pg_stat_activity where query ilike 'listen basera_agents%'",
        &[],
    )
    .await
    .unwrap();
    let end = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
    assert!(
        matches!(end, Ok(None)),
        "the receiver must see the feed end: {end:?}"
    );
}

fn fence(a: &AgentRow, seq: i64) -> SnapshotFence {
    SnapshotFence {
        tenant: a.tenant.clone(),
        name: a.name.clone(),
        uid: a.uid.clone(),
        epoch: a.epoch,
        seq,
    }
}

/// Records snapshot `seq` the way a chunk does: ask, upload, record.
async fn snapshot(s: &PgStore, a: &AgentRow, seq: i64, r: &str) -> Recorded {
    let f = fence(a, seq);
    s.want_snapshot(&f, &a.pool).await.unwrap();
    s.record_snapshot(&f, &a.pool, r, true, true).await.unwrap()
}

const NOW: Duration = Duration::ZERO;

/// Ends a chunk's lease a minute ago, as if it stopped renewing.
async fn expire(s: &PgStore, id: &str) {
    s.exec_for_tests(
        "update chunks set lease_until = now() - interval '1 minute' where id = $1",
        &[&id],
    )
    .await
    .unwrap();
}

/// Suspends a running agent and records the snapshot its chunk then uploads.
async fn suspended(s: &PgStore, tenant: &str, name: &str, seq: i64) -> AgentRow {
    let a = s
        .set_phase(tenant, name, &[Phase::Running], Phase::Suspended, true)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !a.snapshot_pending,
        "pending only once a chunk starts an upload"
    );
    assert!(
        snapshot(s, &a, seq, &format!("local:{tenant}/{name}/{seq}.tar"))
            .await
            .recorded
    );
    s.agent(tenant, name).await.unwrap().unwrap()
}

async fn running(s: &PgStore, tenant: &str, name: &str, chunk: &str, gib: i64) -> AgentRow {
    assert!(matches!(
        s.place(&agent(tenant, name, gib), chunk).await.unwrap(),
        Placed::Created(_)
    ));
    s.set_phase(tenant, name, &[Phase::Starting], Phase::Running, false)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn an_earlier_suspends_late_upload_leaves_a_frozen_agent_its_room() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 2).await;
    // Its chunk suspended it and started the upload, woke it for a call, then its owner froze it.
    let early = fence(&a, 1);
    s.want_snapshot(&early, &a.pool).await.unwrap();
    s.set_phase("acme", "a", &[Phase::Running], Phase::Paused, false)
        .await
        .unwrap()
        .unwrap();
    assert!(
        s.record_snapshot(&early, &a.pool, "local:acme/a/1.tar", true, false)
            .await
            .unwrap()
            .recorded
    );
    let row = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.phase, Phase::Paused, "it still holds its memory");
    assert_eq!(s.chunks().await.unwrap()[0].reserved.memory_bytes, 2 << 30);
    // Suspended while frozen: its room goes back.
    let own = fence(&a, 2);
    s.want_snapshot(&own, &a.pool).await.unwrap();
    assert!(
        s.record_snapshot(&own, &a.pool, "local:acme/a/2.tar", true, true)
            .await
            .unwrap()
            .recorded
    );
    let row = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.phase, Phase::Suspended);
    assert_eq!(s.chunks().await.unwrap()[0].reserved.memory_bytes, 0);
}

#[tokio::test]
async fn stale_epoch_snapshot_is_refused() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    assert_eq!(a.epoch, 1);
    assert!(snapshot(&s, &a, 1, "local:acme/a/1.tar").await.recorded);
    let row = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.snapshot_ref.as_deref(), Some("local:acme/a/1.tar"));
    assert_eq!(row.snapshot_epoch, Some(1));
    // A move bumps the epoch; a late upload from the old placement must not win.
    suspended(&s, "acme", "a", 2).await;
    s.renew_chunk(&reg("c2", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let v = s.agent("acme", "a").await.unwrap().unwrap().version;
    let moved = s.wake_move("acme", "a", v, "c2").await.unwrap().unwrap();
    assert_eq!(moved.epoch, 2);
    assert!(
        !s.record_snapshot(
            &fence(&a, 3),
            "default",
            "local:acme/a/1-late.tar",
            true,
            true
        )
        .await
        .unwrap()
        .recorded
    );
    assert_eq!(
        s.agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .snapshot_ref
            .as_deref(),
        Some("local:acme/a/2.tar")
    );
}

#[tokio::test]
async fn wake_move_is_a_cas_and_reserves() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    s.renew_chunk(&reg("c2", 2), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 2).await;
    suspended(&s, "acme", "a", 1).await;
    let v = s.agent("acme", "a").await.unwrap().unwrap().version;
    assert!(
        s.wake_move("acme", "a", v + 1, "c2")
            .await
            .unwrap()
            .is_none(),
        "stale version"
    );
    let m = s.wake_move("acme", "a", v, "c2").await.unwrap().unwrap();
    assert_eq!(
        (m.phase, m.chunk_id.as_deref()),
        (Phase::Starting, Some("c2"))
    );
    let chunks = s.chunks().await.unwrap();
    let res = |id: &str| {
        chunks
            .iter()
            .find(|c| c.id == id)
            .unwrap()
            .reserved
            .memory_bytes
    };
    assert_eq!((res("c1"), res("c2")), (0, 2 << 30));
    // A running agent can't be moved.
    s.set_phase("acme", "a", &[Phase::Starting], Phase::Running, false)
        .await
        .unwrap();
    let v = s.agent("acme", "a").await.unwrap().unwrap().version;
    assert!(s.wake_move("acme", "a", v, "c1").await.unwrap().is_none());
}

#[tokio::test]
async fn concurrent_wake_moves_one_winner() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    s.renew_chunk(&reg("c2", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 1).await;
    suspended(&s, "acme", "a", 1).await;
    let v = s.agent("acme", "a").await.unwrap().unwrap().version;
    let (x, y) = tokio::join!(
        s.wake_move("acme", "a", v, "c1"),
        s.wake_move("acme", "a", v, "c2")
    );
    assert_eq!(x.unwrap().is_some() as u8 + y.unwrap().is_some() as u8, 1);
    let total: i64 = s
        .chunks()
        .await
        .unwrap()
        .iter()
        .map(|c| c.reserved.memory_bytes)
        .sum();
    assert_eq!(total, 1 << 30);
}

#[tokio::test]
async fn a_lost_chunks_agents_wait_for_it_unless_their_snapshot_is_current() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "asleep", "c1", 1).await;
    suspended(&s, "acme", "asleep", 1).await;
    // Suspended, ran again, and suspended once more with that upload still under way: its
    // recorded snapshot is older than its files.
    running(&s, "acme", "stale", "c1", 1).await;
    let stale = suspended(&s, "acme", "stale", 1).await;
    s.reserve_again("acme", "stale").await.unwrap();
    s.set_phase("acme", "stale", &[Phase::Starting], Phase::Running, false)
        .await
        .unwrap();
    s.set_phase("acme", "stale", &[Phase::Running], Phase::Suspended, true)
        .await
        .unwrap();
    s.want_snapshot(&fence(&stale, 2), "default").await.unwrap();
    running(&s, "acme", "unsaved", "c1", 1).await;
    expire(&s, "c1").await;
    let report = s.mark_chunk_lost("c1", NOW).await.unwrap();
    assert_eq!((report.suspended, report.lost), (1, 2));
    let asleep = s.agent("acme", "asleep").await.unwrap().unwrap();
    assert_eq!(
        (asleep.phase, asleep.chunk_id, asleep.epoch),
        (Phase::Suspended, None, 2)
    );
    for name in ["stale", "unsaved"] {
        let a = s.agent("acme", name).await.unwrap().unwrap();
        assert_eq!(
            (a.phase, a.chunk_id.as_deref(), a.epoch),
            (Phase::Lost, Some("c1"), 1),
            "{name} keeps its chunk and epoch"
        );
    }
    // A Lost agent can still be deleted.
    assert!(s.delete_agent("acme", "unsaved").await.unwrap());
}

#[tokio::test]
async fn a_returning_chunk_gets_its_lost_agents_back_where_they_were() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 2).await;
    running(&s, "acme", "p", "c1", 1).await;
    s.set_phase("acme", "p", &[Phase::Running], Phase::Paused, false)
        .await
        .unwrap();
    expire(&s, "c1").await;
    s.mark_chunk_lost("c1", NOW).await.unwrap();
    assert_eq!(
        s.lost_agents().await.unwrap().get("default").copied(),
        Some(2)
    );
    let got = s
        .renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(got.len(), 2, "still its agents, at the same epoch: {got:?}");
    assert!(got.iter().all(|a| a.epoch == 1));
    let a = s.agent("acme", "a").await.unwrap().unwrap();
    let p = s.agent("acme", "p").await.unwrap().unwrap();
    assert_eq!((a.phase, p.phase), (Phase::Running, Phase::Paused));
    let c1 = s.chunks().await.unwrap().into_iter().find(|c| c.id == "c1");
    assert_eq!(
        c1.unwrap().reserved.memory_bytes,
        3 << 30,
        "they hold their room again"
    );
    assert!(s.lost_agents().await.unwrap().is_empty());
    let evs = s.events_after(0, Some("acme"), 1000).await.unwrap();
    let kinds: Vec<_> = evs
        .iter()
        .filter(|e| e.name == "a")
        .map(|e| e.kind.as_str())
        .collect();
    assert!(kinds.ends_with(&["lost", "running"]), "{kinds:?}");
}

#[tokio::test]
async fn after_move_after_a_lost_agent_moves_to_its_backup_or_fails_in_place() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let backed = running(&s, "acme", "backed", "c1", 1).await;
    let f = fence(&backed, 1_765_000_000_000);
    s.want_snapshot(&f, "default").await.unwrap();
    assert!(
        s.record_snapshot(&f, "default", "local:backup", false, false)
            .await
            .unwrap()
            .recorded
    );
    running(&s, "acme", "bare", "c1", 1).await;
    expire(&s, "c1").await;
    s.mark_chunk_lost("c1", NOW).await.unwrap();
    assert_eq!(
        s.move_lost_agents(Duration::from_secs(60)).await.unwrap(),
        MoveReport::default(),
        "not lost for long enough"
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    let r = s.move_lost_agents(Duration::from_millis(10)).await.unwrap();
    assert_eq!((r.moved, r.failed), (1, 1));
    let backed = s.agent("acme", "backed").await.unwrap().unwrap();
    assert_eq!(
        (backed.phase, backed.chunk_id, backed.epoch),
        (Phase::Suspended, None, 2)
    );
    assert_eq!(backed.moved_from.as_deref(), Some("c1"));
    assert_eq!(backed.snapshot_ref.as_deref(), Some("local:backup"));
    let reason = backed.failure_reason.unwrap_or_default();
    assert!(
        reason.starts_with("restored_from_backup: chunk c1 lost; backup taken 2025-12-06T"),
        "{reason}"
    );
    let bare = s.agent("acme", "bare").await.unwrap().unwrap();
    assert_eq!(
        (bare.phase, bare.chunk_id.as_deref(), bare.epoch),
        (Phase::Failed, Some("c1"), 1),
        "no copy elsewhere: it stays the lost chunk's"
    );
    assert!(
        !s.settle_rescue("acme", "backed", &backed.uid, "c2")
            .await
            .unwrap(),
        "only the chunk it was moved off"
    );
    // The chunk comes back: the failed agent is its own again. The moved one waits for the
    // chunk to say it holds its copy.
    let got = s
        .renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(
        got.iter()
            .map(|a| (a.name.as_str(), a.epoch))
            .collect::<Vec<_>>(),
        [("bare", 1)]
    );
    let bare = s.agent("acme", "bare").await.unwrap().unwrap();
    assert_eq!((bare.phase, bare.failure_reason), (Phase::Running, None));
}

#[tokio::test]
async fn a_backup_is_the_durable_copy_but_never_current() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    let f = fence(&a, 5);
    s.record_snapshot(&f, "default", "local:b5", false, false)
        .await
        .unwrap();
    s.set_phase("acme", "a", &[Phase::Running], Phase::Suspended, true)
        .await
        .unwrap();
    // Not releasable: a scale-down or a lost chunk must not move it from the backup.
    assert!(s.releasable_chunks().await.unwrap().is_empty());
    // An older backup never replaces the suspend's snapshot.
    assert!(snapshot(&s, &a, 6, "local:s6").await.recorded);
    let late = fence(&a, 5);
    assert!(
        s.record_snapshot(&late, "default", "local:b5-again", false, false)
            .await
            .unwrap()
            .outdated
    );
    assert_eq!(s.releasable_chunks().await.unwrap().get("c1"), Some(&1));
    // A backup ranked above the suspend's snapshot still never replaces it.
    let above = fence(&a, 9);
    let r = s
        .record_snapshot(&above, "default", "local:b9", false, false)
        .await
        .unwrap();
    assert!(!r.recorded && r.outdated, "{r:?}");
    assert_eq!(
        s.agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .snapshot_ref
            .as_deref(),
        Some("local:s6")
    );
}

#[tokio::test]
async fn rescued_snapshots_expire_and_others_dont() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    // A snapshot of the owner's own may have a rescue-like name: only the flag counts.
    for (snap, r, rescue) in [
        ("rescued-1", "local:r1", true),
        ("rescued-mine", "local:m", false),
    ] {
        let (NamedClaim::Reserved(claim), _) = s
            .claim_named("acme", "a", &a.uid, 1, snap, r, Duration::from_secs(60))
            .await
            .unwrap()
        else {
            panic!("claim {snap}");
        };
        if rescue {
            assert!(s.mark_rescue("acme", &a.uid, snap, "c1").await.unwrap());
        }
        s.finish_named("acme", "a", &a.uid, snap, 1, false, false, &claim)
            .await
            .unwrap()
            .unwrap();
    }
    assert!(
        s.expire_rescues(Duration::from_secs(60))
            .await
            .unwrap()
            .is_empty()
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        s.expire_rescues(Duration::from_millis(10)).await.unwrap(),
        ["local:r1"]
    );
    let left = s.named_snapshots("acme", &a.uid).await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(
        (left[0].name.as_str(), left[0].rescue),
        ("rescued-mine", false)
    );
}

/// Agents running on c1 with a backup each, c1 lost, and the agents moved off it to their
/// backups.
async fn moved_off(s: &PgStore, names: &[&str]) -> Vec<AgentRow> {
    for name in names {
        let a = running(s, "acme", name, "c1", 1).await;
        let f = fence(&a, 1_765_000_000_000);
        s.record_snapshot(&f, "default", &format!("local:{name}"), false, false)
            .await
            .unwrap();
    }
    expire(s, "c1").await;
    s.mark_chunk_lost("c1", NOW).await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    s.move_lost_agents(Duration::from_millis(10)).await.unwrap();
    let mut rows = Vec::new();
    for name in names {
        let row = s.agent("acme", name).await.unwrap().unwrap();
        assert_eq!((row.chunk_id.as_deref(), row.epoch), (None, 2));
        assert_eq!(row.lost_from, Some(Phase::Running), "kept until it runs");
        rows.push(row);
    }
    rows
}

#[tokio::test]
async fn a_renewal_during_an_adoption_leaves_the_start_to_finish() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let rows = moved_off(&s, &["a"]).await;
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = s
        .adopt_copy("acme", "a", &rows[0].uid, "c1")
        .await
        .unwrap()
        .unwrap();
    // The chunk renews again before the adoption's PUT is answered.
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let mid = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(
        mid.phase,
        Phase::Starting,
        "a start is not a lost agent coming back"
    );
    assert!(
        s.finish_adopt("acme", "a", a.epoch, Phase::Suspended)
            .await
            .unwrap()
    );
    let done = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(
        (done.phase, done.moved_from, done.lost_from),
        (Phase::Suspended, None, None)
    );
}

#[tokio::test]
async fn a_chunk_holding_the_copy_of_an_agent_nobody_woke_gets_it_back_at_a_new_epoch() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    s.renew_chunk(&reg("c2", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let rows = moved_off(&s, &["idle", "woken"]).await;
    let woken = s
        .wake_move("acme", "woken", rows[1].version, "c2")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(woken.lost_from, None);
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    assert!(
        s.adopt_copy("acme", "woken", &woken.uid, "c1")
            .await
            .unwrap()
            .is_none(),
        "woke elsewhere: its copy here is only rescued"
    );
    let idle = &rows[0];
    let a = s
        .adopt_copy("acme", "idle", &idle.uid, "c1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (a.phase, a.chunk_id.as_deref(), a.epoch),
        (Phase::Starting, Some("c1"), 3),
        "forward, never back"
    );
    assert!(
        s.finish_adopt("acme", "idle", 3, Phase::Running)
            .await
            .unwrap()
    );
    let idle = s.agent("acme", "idle").await.unwrap().unwrap();
    assert_eq!(
        (
            idle.phase,
            idle.moved_from,
            idle.lost_from,
            idle.failure_reason
        ),
        (Phase::Running, None, None, None)
    );
    let c1 = s.chunks().await.unwrap().into_iter().find(|c| c.id == "c1");
    assert_eq!(c1.unwrap().reserved.memory_bytes, 1 << 30);
}

#[tokio::test]
async fn a_chunk_that_may_hold_a_copy_to_rescue_is_never_empty_or_drained() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    s.renew_chunk(&reg("c2", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = moved_off(&s, &["a"]).await.remove(0);
    s.wake_move("acme", "a", a.version, "c2")
        .await
        .unwrap()
        .unwrap();
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(s.chunk_agent_counts().await.unwrap().get("c1"), Some(&1));
    assert!(!s.drain_chunk("c1").await.unwrap());
    assert!(!s.drain_chunk_releasing("c1").await.unwrap());
    let uid = s.agent("acme", "a").await.unwrap().unwrap().uid;
    s.settle_rescue("acme", "a", &uid, "c1").await.unwrap();
    assert!(s.drain_chunk("c1").await.unwrap());
}

#[tokio::test]
async fn an_agent_stops_waiting_for_a_copy_only_on_its_chunks_word_or_after_the_retention() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let rows = moved_off(&s, &["held", "gone"]).await;
    // However long nothing is heard, nothing is forgotten before the retention.
    assert_eq!(
        s.forget_rescues(Duration::from_secs(3600)).await.unwrap(),
        0
    );
    // The chunk lists what it holds: only the one it doesn't stops waiting.
    let held = vec![rows[0].uid.clone()];
    assert_eq!(s.copies_reported("default", "c1", &held).await.unwrap(), 1);
    assert_eq!(
        s.agent("acme", "gone").await.unwrap().unwrap().moved_from,
        None
    );
    assert_eq!(
        s.agent("acme", "held")
            .await
            .unwrap()
            .unwrap()
            .moved_from
            .as_deref(),
        Some("c1")
    );
    assert_eq!(
        s.copies_reported("other", "c1", &[]).await.unwrap(),
        0,
        "another pool's chunk can't speak for it"
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        s.forget_rescues(Duration::from_millis(10)).await.unwrap(),
        1,
        "and none waits past the retention"
    );
}

#[tokio::test]
async fn a_take_back_cut_short_still_waits_for_the_chunks_copy() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = moved_off(&s, &["a"]).await.remove(0);
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let adopted = s
        .adopt_copy("acme", "a", &a.uid, "c1")
        .await
        .unwrap()
        .unwrap();
    // The copy now counts as the chunk's own agent, so its report doesn't list it.
    assert_eq!(s.copies_reported("default", "c1", &[]).await.unwrap(), 0);
    // The router died before the chunk took it.
    assert!(
        s.abandon_start("acme", "a", adopted.epoch, "start interrupted")
            .await
            .unwrap()
    );
    let row = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.moved_from.as_deref(), Some("c1"));
    let copy = LocalCopy {
        tenant: "acme".into(),
        name: "a".into(),
        uid: a.uid.clone(),
        epoch: 1,
    };
    assert_eq!(verdict(Some(&row), "c1", &copy), Verdict::Adopt);
}

#[tokio::test]
async fn a_chunk_that_may_hold_a_moved_agents_copy_is_never_forgotten() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = moved_off(&s, &["a"]).await.remove(0);
    s.exec_for_tests(
        "update chunks set lost_at = now() - interval '2 days' where id = 'c1'",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        s.forget_lost_chunks(Duration::from_secs(86400))
            .await
            .unwrap(),
        0
    );
    // Back two days later, holding the copy: the agent is still its to take back.
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    assert!(
        s.adopt_copy("acme", "a", &a.uid, "c1")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn a_stale_start_keeps_its_chunk_when_it_ran_there() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    // An older backup, then a resume under way when its router died.
    s.record_snapshot(&fence(&a, 1), "default", "local:old", false, false)
        .await
        .unwrap();
    s.set_phase("acme", "a", &[Phase::Running], Phase::Suspended, true)
        .await
        .unwrap();
    assert!(s.reserve_again("acme", "a").await.unwrap());
    assert!(
        s.abandon_start("acme", "a", 1, "start interrupted")
            .await
            .unwrap()
    );
    let row = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(
        (row.phase, row.chunk_id.as_deref(), row.epoch),
        (Phase::Suspended, Some("c1"), 1),
        "its chunk holds what it did since the backup"
    );
}

#[tokio::test]
async fn lost_agents_count_toward_running_and_their_devices() {
    let Some(s) = store().await else { return };
    let gpu: Devices = [("nvidia.com/gpu".to_string(), 1)].into();
    let mut c1 = reg("c1", 8);
    c1.capacity.devices = gpu.clone();
    s.renew_chunk(&c1, Duration::from_secs(10)).await.unwrap();
    let mut a = agent("acme", "a", 1);
    a.need.devices = gpu.clone();
    assert!(matches!(
        s.place(&a, "c1").await.unwrap(),
        Placed::Created(_)
    ));
    s.set_phase("acme", "a", &[Phase::Starting], Phase::Running, false)
        .await
        .unwrap();
    expire(&s, "c1").await;
    s.mark_chunk_lost("c1", NOW).await.unwrap();
    assert_eq!(s.tenant_counts("acme").await.unwrap(), (1, 1));
    // It takes its GPU back when the chunk returns: a quota must count it meanwhile.
    assert_eq!(s.tenant_devices("acme").await.unwrap(), gpu);
}

#[tokio::test]
async fn a_rescue_under_way_names_the_chunk_holding_the_copy() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    assert_eq!(s.rescuing_from("acme", &a.uid).await.unwrap(), None);
    let (NamedClaim::Reserved(claim), _) = s
        .claim_named(
            "acme",
            "a",
            &a.uid,
            1,
            "rescued-1",
            "local:r",
            Duration::from_secs(60),
        )
        .await
        .unwrap()
    else {
        panic!("claim");
    };
    s.mark_rescue("acme", &a.uid, "rescued-1", "c9")
        .await
        .unwrap();
    assert_eq!(
        s.rescuing_from("acme", &a.uid).await.unwrap().as_deref(),
        Some("c9")
    );
    s.finish_named("acme", "a", &a.uid, "rescued-1", 1, false, false, &claim)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s.rescuing_from("acme", &a.uid).await.unwrap(), None, "done");
}

#[tokio::test]
async fn a_renewal_racing_the_controller_always_ends_with_the_agent_back() {
    let Some(s) = store().await else { return };
    for i in 0..20 {
        s.reset_for_tests().await.unwrap();
        s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
            .await
            .unwrap();
        let a = running(&s, "acme", "a", "c1", 1).await;
        s.record_snapshot(&fence(&a, 1), "default", "local:b", false, false)
            .await
            .unwrap();
        expire(&s, "c1").await;
        let c1 = reg("c1", 8);
        if i % 2 == 0 {
            let (r, l) = tokio::join!(
                s.renew_chunk(&c1, Duration::from_secs(10)),
                s.mark_chunk_lost("c1", NOW)
            );
            r.unwrap();
            l.unwrap();
        } else {
            s.mark_chunk_lost("c1", NOW).await.unwrap();
            let (r, m) = tokio::join!(
                s.renew_chunk(&c1, Duration::from_secs(10)),
                s.move_lost_agents(Duration::ZERO)
            );
            r.unwrap();
            m.unwrap();
        }
        // Whichever ran first: the agent is the chunk's, as it was, or unlinked and still
        // waiting for the chunk's copy, which the chunk then hands back.
        s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
            .await
            .unwrap();
        let row = s.agent("acme", "a").await.unwrap().unwrap();
        let back = (row.phase, row.chunk_id.as_deref(), row.epoch);
        let waiting = (row.moved_from.as_deref(), row.lost_from);
        assert!(
            back == (Phase::Running, Some("c1"), 1)
                || (back == (Phase::Suspended, None, 2)
                    && waiting == (Some("c1"), Some(Phase::Running))),
            "round {i}: {row:?}"
        );
    }
}

#[tokio::test]
async fn renew_returns_assignments_and_a_lost_chunk_that_renews_rejoins() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 1).await;
    let got = s
        .renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(
        got,
        vec![Assignment {
            tenant: "acme".into(),
            name: "a".into(),
            uid: s.agent("acme", "a").await.unwrap().unwrap().uid,
            epoch: 1,
            durable: false,
        }]
    );
    suspended(&s, "acme", "a", 1).await;
    expire(&s, "c1").await;
    s.mark_chunk_lost("c1", NOW).await.unwrap();
    let got = s
        .renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    assert!(
        got.is_empty(),
        "its agent moved: a returning chunk gets none back"
    );
    // A chunk that restarted under the same id renews again: it takes agents once more.
    let c1 = s
        .chunks()
        .await
        .unwrap()
        .into_iter()
        .find(|c| c.id == "c1")
        .unwrap();
    assert_eq!(c1.state, "active");
    assert!(matches!(
        s.place(&agent("acme", "b", 1), "c1").await.unwrap(),
        Placed::Created(_)
    ));
}

#[tokio::test]
async fn one_leader_at_a_time() {
    let Some(s) = store().await else { return };
    let dsn = std::env::var("BASERA_TEST_PG").unwrap();
    let other = PgStore::connect(&dsn).await.unwrap();
    let first = s
        .acquire_leadership()
        .await
        .unwrap()
        .expect("the first caller leads");
    assert!(first.held());
    assert!(
        other.acquire_leadership().await.unwrap().is_none(),
        "one leader at a time"
    );
    drop(first);
    let mut took_over = false;
    for _ in 0..50 {
        if other.acquire_leadership().await.unwrap().is_some() {
            took_over = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(took_over, "leadership passes on when the leader goes");
}

#[tokio::test]
async fn lapsed_chunks_are_found_after_the_grace_period() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("fresh", 8), Duration::from_secs(30))
        .await
        .unwrap();
    s.renew_chunk(&reg("stale", 8), Duration::from_millis(1))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        s.lapsed_chunks(Duration::from_millis(10)).await.unwrap(),
        vec!["stale".to_string()]
    );
    assert!(
        s.lapsed_chunks(Duration::from_secs(60))
            .await
            .unwrap()
            .is_empty(),
        "still within grace"
    );
    s.mark_chunk_lost("stale", NOW).await.unwrap();
    assert!(
        s.lapsed_chunks(Duration::from_millis(10))
            .await
            .unwrap()
            .is_empty(),
        "lost chunks aren't found again"
    );
}

fn pool(id: &str, tenancy: Tenancy, tenant: Option<&str>) -> PoolRow {
    PoolRow {
        id: id.into(),
        tenancy,
        tenant: tenant.map(Into::into),
        tiers: vec![],
    }
}

fn in_pool(mut r: ChunkRegistration, pool: &str) -> ChunkRegistration {
    r.pool = pool.into();
    r
}

#[tokio::test]
async fn migration_4_makes_a_default_shared_pool() {
    let Some(s) = store().await else { return };
    let pools = s.pools().await.unwrap();
    assert!(
        pools.contains(&pool("default", Tenancy::Shared, None)),
        "{pools:?}"
    );
}

#[tokio::test]
async fn pools_and_tenants_round_trip() {
    let Some(s) = store().await else { return };
    let mut free = pool("free", Tenancy::Shared, None);
    free.tiers = vec!["free".into()];
    s.put_pool(&free).await.unwrap();
    s.put_pool(&pool("org-a", Tenancy::Dedicated, Some("org-a")))
        .await
        .unwrap();
    // One dedicated pool per tenant.
    assert!(matches!(
        s.put_pool(&pool("org-a-2", Tenancy::Dedicated, Some("org-a")))
            .await,
        Err(StoreError::Conflict(_))
    ));
    let pools = s.pools().await.unwrap();
    assert!(pools.contains(&free) && pools.len() == 3, "{pools:?}");
    s.put_tenant(&TenantRow {
        id: "org-b".into(),
        tier: "free".into(),
    })
    .await
    .unwrap();
    assert_eq!(s.tenants().await.unwrap().len(), 1);
    assert!(s.delete_tenant("org-b").await.unwrap());
    assert!(s.delete_pool("free").await.unwrap());
    assert!(!s.delete_pool("free").await.unwrap());
}

#[tokio::test]
async fn delete_pool_in_use_conflicts() {
    let Some(s) = store().await else { return };
    s.put_pool(&pool("org-a", Tenancy::Dedicated, Some("org-a")))
        .await
        .unwrap();
    s.renew_chunk(&in_pool(reg("a1", 8), "org-a"), Duration::from_secs(10))
        .await
        .unwrap();
    assert!(matches!(
        s.delete_pool("org-a").await,
        Err(StoreError::Conflict(_))
    ));
}

#[tokio::test]
async fn chunks_lost_long_enough_are_forgotten_and_free_their_pool() {
    let Some(s) = store().await else { return };
    s.put_pool(&pool("org-a", Tenancy::Dedicated, Some("org-a")))
        .await
        .unwrap();
    for id in ["old", "older", "recent"] {
        s.renew_chunk(&in_pool(reg(id, 8), "org-a"), Duration::from_secs(10))
            .await
            .unwrap();
        expire(&s, id).await;
        s.mark_chunk_lost(id, NOW).await.unwrap();
    }
    s.renew_chunk(&reg("live", 8), Duration::from_secs(10))
        .await
        .unwrap();
    s.exec_for_tests(
        "update chunks set lost_at = now() - interval '2 hours' where id = 'old'",
        &[],
    )
    .await
    .unwrap();
    // Lost before chunks recorded when: its lease end stands in.
    s.exec_for_tests(
        "update chunks set lost_at = null, lease_until = now() - interval '2 hours'
         where id = 'older'",
        &[],
    )
    .await
    .unwrap();

    assert_eq!(
        s.forget_lost_chunks(Duration::from_secs(3600))
            .await
            .unwrap(),
        2
    );
    let mut left: Vec<String> = s
        .chunks()
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.id)
        .collect();
    left.sort();
    assert_eq!(
        left,
        ["live", "recent"],
        "lost for an hour or less, or not lost, stay"
    );

    s.forget_lost_chunks(NOW).await.unwrap();
    assert!(
        s.delete_pool("org-a").await.unwrap(),
        "a pool whose chunks are all forgotten can go"
    );
    s.put_pool(&pool("org-a", Tenancy::Dedicated, Some("org-a")))
        .await
        .unwrap();
    s.renew_chunk(&in_pool(reg("old", 8), "org-a"), Duration::from_secs(10))
        .await
        .unwrap();
    assert!(
        s.chunks().await.unwrap().iter().any(|c| c.id == "old"),
        "a forgotten chunk that comes back registers again"
    );
}

#[tokio::test]
async fn chunk_id_stays_in_its_pool() {
    let Some(s) = store().await else { return };
    s.put_pool(&pool("org-a", Tenancy::Dedicated, Some("org-a")))
        .await
        .unwrap();
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    assert!(matches!(
        s.renew_chunk(&in_pool(reg("c1", 8), "org-a"), Duration::from_secs(10))
            .await,
        Err(StoreError::Conflict(_))
    ));
    let c1 = s.chunks().await.unwrap().into_iter().find(|c| c.id == "c1");
    assert_eq!(c1.unwrap().pool, "default");
}

#[tokio::test]
async fn place_refuses_a_chunk_of_another_pool() {
    let Some(s) = store().await else { return };
    s.put_pool(&pool("org-a", Tenancy::Dedicated, Some("org-a")))
        .await
        .unwrap();
    s.renew_chunk(&in_pool(reg("a1", 8), "org-a"), Duration::from_secs(10))
        .await
        .unwrap();
    let a = agent("org-b", "x", 1);
    assert_eq!(s.place(&a, "a1").await.unwrap(), Placed::NoRoom);
    let mut ok = agent("org-a", "x", 1);
    ok.pool = "org-a".into();
    assert!(matches!(
        s.place(&ok, "a1").await.unwrap(),
        Placed::Created(r) if r.pool == "org-a"
    ));
}

#[tokio::test]
async fn record_fences_on_uid_epoch_pool_and_seq() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    assert!(snapshot(&s, &a, 5, "local:5").await.recorded);
    // An older sequence never replaces a newer one.
    assert!(!snapshot(&s, &a, 4, "local:4").await.recorded);
    // Another pool's chunk can neither ask nor record.
    assert!(
        s.want_snapshot(&fence(&a, 6), "other")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !s.record_snapshot(&fence(&a, 6), "other", "local:6", true, true)
            .await
            .unwrap()
            .recorded
    );
    // Same name, recreated: a late upload for the old uid is refused.
    s.delete_agent("acme", "a").await.unwrap();
    let b = running(&s, "acme", "a", "c1", 1).await;
    assert_eq!(b.epoch, a.epoch);
    assert!(!snapshot(&s, &a, 7, "local:7").await.recorded);
    let row = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.snapshot_ref, None);
}

#[tokio::test]
async fn record_returns_the_superseded_ref() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    assert_eq!(snapshot(&s, &a, 1, "local:1").await.superseded, None);
    let r = snapshot(&s, &a, 2, "local:2").await;
    assert_eq!(
        r,
        Recorded {
            recorded: true,
            superseded: Some("local:1".into()),
            outdated: false
        }
    );
    let row = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.snapshot_seq, Some(2));
}

#[tokio::test]
async fn wake_move_waits_for_a_pending_snapshot() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    s.renew_chunk(&reg("c2", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    snapshot(&s, &a, 1, "local:1").await;
    let a = s
        .set_phase("acme", "a", &[Phase::Running], Phase::Suspended, true)
        .await
        .unwrap()
        .unwrap();
    // The chunk starts uploading seq 2.
    s.want_snapshot(&fence(&a, 2), "default").await.unwrap();
    let a = s.agent("acme", "a").await.unwrap().unwrap();
    assert!(a.snapshot_pending);
    assert!(
        s.wake_move("acme", "a", a.version, "c2")
            .await
            .unwrap()
            .is_none(),
        "the older snapshot is never restored while a newer one uploads"
    );
    // The chunk asks for seq 3; recording seq 2 (an older upload) is not enough.
    s.want_snapshot(&fence(&a, 3), "default").await.unwrap();
    snapshot(&s, &a, 2, "local:2").await;
    assert!(
        s.agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .snapshot_pending
    );
    snapshot(&s, &a, 3, "local:3").await;
    let row = s.agent("acme", "a").await.unwrap().unwrap();
    assert!(!row.snapshot_pending);
    let moved = s.wake_move("acme", "a", row.version, "c2").await.unwrap();
    assert_eq!(moved.unwrap().snapshot_ref.as_deref(), Some("local:3"));
}

#[tokio::test]
async fn wake_move_stays_in_the_pool() {
    let Some(s) = store().await else { return };
    s.put_pool(&pool("other", Tenancy::Shared, None))
        .await
        .unwrap();
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    s.renew_chunk(&in_pool(reg("o1", 8), "other"), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 1).await;
    let a = suspended(&s, "acme", "a", 1).await;
    assert!(
        s.wake_move("acme", "a", a.version, "o1")
            .await
            .unwrap()
            .is_none()
    );
    let o1 = s.chunks().await.unwrap().into_iter().find(|c| c.id == "o1");
    assert_eq!(o1.unwrap().reserved.memory_bytes, 0);
}

#[tokio::test]
async fn abandon_start_frees_the_chunk_and_keeps_the_snapshot() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    s.renew_chunk(&reg("c2", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 1).await;
    let a = suspended(&s, "acme", "a", 1).await;
    let m = s
        .wake_move("acme", "a", a.version, "c2")
        .await
        .unwrap()
        .unwrap();
    assert!(
        !s.abandon_start("acme", "a", m.epoch - 1, "x")
            .await
            .unwrap(),
        "old epoch"
    );
    assert!(s.abandon_start("acme", "a", m.epoch, "x").await.unwrap());
    let row = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(
        (row.phase, row.chunk_id, row.snapshot_ref.as_deref()),
        (Phase::Suspended, None, Some("local:acme/a/1.tar"))
    );
    let c2 = s.chunks().await.unwrap().into_iter().find(|c| c.id == "c2");
    assert_eq!(c2.unwrap().reserved.memory_bytes, 0);
}

#[tokio::test]
async fn lost_recheck_skips_a_renewed_chunk() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 1).await;
    // The controller saw it lapse, but it renewed before the mark.
    let r = s
        .mark_chunk_lost("c1", Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(r, LostReport::default());
    let row = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.chunk_id.as_deref(), Some("c1"));
    let c1 = s.chunks().await.unwrap().into_iter().find(|c| c.id == "c1");
    assert_eq!(c1.unwrap().state, "active");
}

#[tokio::test]
async fn stale_starts_are_listed_and_abandoned() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "saved", "c1", 1).await;
    let saved = suspended(&s, "acme", "saved", 1).await;
    s.wake_move("acme", "saved", saved.version, "c1")
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        s.place(&agent("acme", "new", 1), "c1").await.unwrap(),
        Placed::Created(_)
    ));
    assert!(
        s.stale_starts(Duration::from_secs(60))
            .await
            .unwrap()
            .is_empty()
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    let stale = s.stale_starts(Duration::from_millis(10)).await.unwrap();
    assert_eq!(stale.len(), 2);
    for a in &stale {
        assert!(
            s.abandon_start(&a.tenant, &a.name, a.epoch, "start interrupted")
                .await
                .unwrap()
        );
    }
    let saved = s.agent("acme", "saved").await.unwrap().unwrap();
    assert_eq!((saved.phase, saved.chunk_id), (Phase::Suspended, None));
    let new = s.agent("acme", "new").await.unwrap().unwrap();
    assert_eq!((new.phase, new.chunk_id), (Phase::Failed, None));
    assert_eq!(new.failure_reason.as_deref(), Some("start interrupted"));
    let c1 = s.chunks().await.unwrap().into_iter().find(|c| c.id == "c1");
    assert_eq!(c1.unwrap().reserved.memory_bytes, 0);
}

#[tokio::test]
async fn leadership_ends_with_its_connection() {
    let Some(s) = store().await else { return };
    let l = s.acquire_leadership().await.unwrap().expect("leads");
    s.exec_for_tests(
        "select pg_terminate_backend(pid) from pg_locks
         where locktype = 'advisory' and objid = 4243",
        &[],
    )
    .await
    .unwrap();
    for _ in 0..60 {
        if !l.held() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("leadership still held after its connection was killed");
}

#[tokio::test]
async fn only_a_lost_race_marks_an_upload_outdated() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    snapshot(&s, &a, 5, "local:5").await;
    // A fence miss (another pool, another uid) is never "outdated": nothing may be deleted.
    let other = s
        .record_snapshot(&fence(&a, 9), "other", "local:9", true, true)
        .await
        .unwrap();
    assert_eq!(other, Recorded::default());
    let mut f = fence(&a, 9);
    f.uid = "someone".into();
    assert_eq!(
        s.record_snapshot(&f, "default", "local:9", true, true)
            .await
            .unwrap(),
        Recorded::default()
    );
    // An older sequence of the same placement lost to a newer one: its copy is unused.
    let old = s
        .record_snapshot(&fence(&a, 4), "default", "local:4", true, true)
        .await
        .unwrap();
    assert!(!old.recorded && old.outdated);
}

#[tokio::test]
async fn an_older_upload_never_clears_a_newer_want() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    // Suspend, upload T1 starts; resume in place; suspend again, upload T2 starts.
    s.want_snapshot(&fence(&a, 1), "default").await.unwrap();
    s.want_snapshot(&fence(&a, 2), "default").await.unwrap();
    s.record_snapshot(&fence(&a, 1), "default", "local:1", true, true)
        .await
        .unwrap();
    assert!(
        s.agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .snapshot_pending
    );
    s.record_snapshot(&fence(&a, 2), "default", "local:2", true, true)
        .await
        .unwrap();
    assert!(
        !s.agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .snapshot_pending
    );
}

#[tokio::test]
async fn a_suspend_with_no_upload_is_not_pending() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    snapshot(&s, &a, 1, "local:1").await;
    let a = s
        .set_phase("acme", "a", &[Phase::Running], Phase::Suspended, true)
        .await
        .unwrap()
        .unwrap();
    assert!(!a.snapshot_pending);
}

#[tokio::test]
async fn an_abandoned_upload_unblocks_moves() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    s.want_snapshot(&fence(&a, 1), "default").await.unwrap();
    s.want_snapshot(&fence(&a, 2), "default").await.unwrap();
    assert!(
        !s.abandon_snapshot(&fence(&a, 1), "default").await.unwrap(),
        "not the newest"
    );
    assert!(
        !s.abandon_snapshot(&fence(&a, 2), "other").await.unwrap(),
        "another pool"
    );
    assert!(s.abandon_snapshot(&fence(&a, 2), "default").await.unwrap());
    assert!(
        !s.agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .snapshot_pending
    );
}

async fn kinds(s: &PgStore, tenant: &str) -> Vec<String> {
    s.events_after(0, Some(tenant), 1000)
        .await
        .unwrap()
        .into_iter()
        .map(|e| format!("{}:{}", e.name, e.kind))
        .collect()
}

#[tokio::test]
async fn every_lifecycle_change_writes_one_event() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    s.renew_chunk(&reg("c2", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    // A spec edit and a snapshot record are not lifecycle changes.
    s.update_spec("acme", "a", &serde_json::json!({"x": 1}), a.need.clone())
        .await
        .unwrap();
    snapshot(&s, &a, 1, "local:1").await;
    let a = s
        .set_phase("acme", "a", &[Phase::Running], Phase::Suspended, true)
        .await
        .unwrap()
        .unwrap();
    snapshot(&s, &a, 2, "local:2").await;
    let v = s.agent("acme", "a").await.unwrap().unwrap().version;
    s.wake_move("acme", "a", v, "c2").await.unwrap().unwrap();
    s.delete_agent("acme", "a").await.unwrap();
    assert_eq!(
        kinds(&s, "acme").await,
        vec![
            "a:created",
            "a:running",
            "a:suspended",
            "a:starting",
            "a:deleted"
        ]
    );
    let all = s.events_after(0, Some("acme"), 1000).await.unwrap();
    assert_eq!(all[3].epoch, 2, "the move's event carries the new epoch");
    assert_eq!(all[3].chunk.as_deref(), Some("c2"));
    assert!(all.windows(2).all(|w| w[0].id < w[1].id));
}

#[tokio::test]
async fn a_lost_chunk_reports_moves_and_failures() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "saved", "c1", 1).await;
    suspended(&s, "acme", "saved", 1).await;
    running(&s, "acme", "gone", "c1", 1).await;
    expire(&s, "c1").await;
    s.mark_chunk_lost("c1", NOW).await.unwrap();
    let evs = s.events_after(0, Some("acme"), 1000).await.unwrap();
    let last: Vec<_> = evs.iter().rev().take(2).collect();
    assert!(
        last.iter()
            .any(|e| e.name == "saved" && e.kind == "moved" && e.chunk.is_none())
    );
    assert!(
        last.iter()
            .any(|e| e.name == "gone" && e.kind == "lost" && e.chunk.as_deref() == Some("c1"))
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    s.move_lost_agents(Duration::from_millis(10)).await.unwrap();
    let evs = s.events_after(0, Some("acme"), 1000).await.unwrap();
    let last = evs.last().unwrap();
    assert_eq!((last.name.as_str(), last.kind.as_str()), ("gone", "failed"));
    assert_eq!(
        last.reason.as_deref(),
        Some("chunk c1 lost, and no backup to restore")
    );
}

#[tokio::test]
async fn events_are_per_tenant_and_paged() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 1).await;
    running(&s, "globex", "b", "c1", 1).await;
    assert_eq!(kinds(&s, "acme").await, vec!["a:created", "a:running"]);
    let all = s.events_after(0, None, 1000).await.unwrap();
    assert_eq!(all.len(), 4);
    let page = s.events_after(all[1].id, None, 2).await.unwrap();
    assert_eq!(
        page.iter().map(|e| e.id).collect::<Vec<_>>(),
        vec![all[2].id, all[3].id]
    );
    assert_eq!(s.max_event_id().await.unwrap(), all[3].id);
}

#[tokio::test]
async fn sink_cursors_round_trip_and_pruning_keeps_undelivered() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 1).await;
    let all = s.events_after(0, None, 1000).await.unwrap();
    assert_eq!(s.sink_cursor("hook").await.unwrap(), 0);
    s.set_sink_cursor("hook", all[0].id).await.unwrap();
    assert_eq!(s.sink_cursor("hook").await.unwrap(), all[0].id);
    // Old enough to prune, but "hook" hasn't had the second one yet.
    let pruned = s
        .prune_events(Duration::ZERO, &["hook".to_string()])
        .await
        .unwrap();
    assert_eq!(pruned, 1);
    let left = s.events_after(0, None, 1000).await.unwrap();
    assert_eq!(
        left.iter().map(|e| e.id).collect::<Vec<_>>(),
        vec![all[1].id]
    );
    assert_eq!(s.oldest_event_id().await.unwrap(), Some(all[1].id));
}

#[tokio::test]
async fn a_refused_placement_leaves_no_event_gap() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("small", 1), Duration::from_secs(10))
        .await
        .unwrap();
    s.renew_chunk(&reg("big", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let before = s.max_event_id().await.unwrap();
    assert_eq!(
        s.place(&agent("acme", "a", 4), "small").await.unwrap(),
        Placed::NoRoom
    );
    assert!(matches!(
        s.place(&agent("acme", "a", 4), "big").await.unwrap(),
        Placed::Created(_)
    ));
    let evs = s.events_after(before, None, 10).await.unwrap();
    assert_eq!(
        evs[0].id,
        before + 1,
        "no id was used by the refused placement"
    );
}

fn scaling(pool: &str, min: i32, max: i32, headroom: i32) -> PoolScaling {
    PoolScaling {
        pool: pool.into(),
        min_chunks: min,
        max_chunks: max,
        headroom,
        scaler: Scaler::Webhook {
            url: "https://scale.example".into(),
        },
    }
}

#[tokio::test]
async fn pool_scaling_round_trips_and_validates() {
    let Some(s) = store().await else { return };
    s.put_scaling(&scaling("default", 1, 5, 1)).await.unwrap();
    assert_eq!(
        s.scalings().await.unwrap(),
        vec![scaling("default", 1, 5, 1)]
    );
    let k = PoolScaling {
        scaler: Scaler::Kubernetes {
            namespace: "org-a".into(),
            deployment: "org-a-basera-chunk".into(),
        },
        ..scaling("default", 0, 3, 1)
    };
    s.put_scaling(&k).await.unwrap();
    assert_eq!(s.scalings().await.unwrap(), vec![k]);
    assert!(
        scaling("default", 4, 2, 0).validate().is_err(),
        "min over max"
    );
    assert!(
        scaling("default", 0, 2, 3).validate().is_err(),
        "headroom over max"
    );
    assert!(
        s.put_scaling(&scaling("nope", 0, 1, 0)).await.is_err(),
        "unknown pool"
    );
    assert!(s.delete_scaling("default").await.unwrap());
    assert!(s.scalings().await.unwrap().is_empty());
}

#[tokio::test]
async fn only_an_empty_active_chunk_drains_and_renewal_keeps_it_draining() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("busy", 8), Duration::from_secs(10))
        .await
        .unwrap();
    s.renew_chunk(&reg("idle", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "busy", 1).await;
    assert_eq!(
        s.chunk_agent_counts().await.unwrap().get("busy").copied(),
        Some(1)
    );
    assert!(!s.drain_chunk("busy").await.unwrap(), "holds an agent");
    assert!(s.drain_chunk("idle").await.unwrap());
    assert!(!s.drain_chunk("idle").await.unwrap(), "already draining");
    s.renew_chunk(&reg("idle", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let state = |id: &str, cs: &[ChunkRow]| cs.iter().find(|c| c.id == id).unwrap().state.clone();
    let cs = s.chunks().await.unwrap();
    assert_eq!(state("idle", &cs), "draining");
    // Nothing lands on a draining chunk.
    assert_eq!(
        s.place(&agent("acme", "b", 1), "idle").await.unwrap(),
        Placed::NoRoom
    );
    // A drain the scaler never finished goes back into service.
    assert_eq!(s.undrain_stale(Duration::from_secs(60)).await.unwrap(), 0);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(s.undrain_stale(Duration::from_millis(10)).await.unwrap(), 1);
    assert_eq!(state("idle", &s.chunks().await.unwrap()), "active");
}

#[tokio::test]
async fn flag_scalings_follow_the_flags_and_leave_api_rows() {
    let Some(s) = store().await else { return };
    s.put_pool(&PoolRow {
        id: "other".into(),
        tenancy: Tenancy::Shared,
        tenant: None,
        tiers: vec![],
    })
    .await
    .unwrap();
    s.put_scaling(&scaling("other", 1, 3, 1)).await.unwrap();
    s.sync_flag_scalings(&[scaling("default", 1, 5, 1)])
        .await
        .unwrap();
    assert_eq!(s.scalings().await.unwrap().len(), 2);
    // The flag goes away: its row does too; the API's stays.
    s.sync_flag_scalings(&[]).await.unwrap();
    let left = s.scalings().await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].pool, "other");
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    assert!(s.drain_chunk("c1").await.unwrap());
    s.undrain("c1").await.unwrap();
    let c1 = s
        .chunks()
        .await
        .unwrap()
        .into_iter()
        .find(|c| c.id == "c1")
        .unwrap();
    assert_eq!(c1.state, "active");
}

#[tokio::test]
async fn renewal_keeps_a_reservation_committed_while_it_waited() {
    let Some(s) = store().await else {
        return;
    };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    // A create mid-transaction: its agent is inserted and it holds the chunk row.
    let dsn = std::env::var("BASERA_TEST_PG").unwrap();
    let (mut raw, conn) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(conn);
    let tx = raw.transaction().await.unwrap();
    tx.execute(
        "insert into agents (tenant, name, uid, spec, phase, chunk_id, cpu_millis, memory_bytes, pool_id)
         values ('acme', 'a', 'u1', '{}', 'Starting', 'c1', 500, $1, 'default')",
        &[&(1i64 << 30)],
    )
    .await
    .unwrap();
    tx.execute(
        "update chunks set res_cpu_millis = res_cpu_millis + 500,
           res_memory_bytes = res_memory_bytes + $1 where id = 'c1'",
        &[&(1i64 << 30)],
    )
    .await
    .unwrap();
    // The renewal starts now and waits for the chunk row.
    let renew = {
        let s = &*s;
        async move { s.renew_chunk(&reg("c1", 8), Duration::from_secs(10)).await }
    };
    let commit = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        tx.commit().await.unwrap();
    };
    let (r, ()) = tokio::join!(renew, commit);
    r.unwrap();
    assert_eq!(s.chunks().await.unwrap()[0].reserved.memory_bytes, 1 << 30);
}

#[tokio::test]
async fn a_chunk_of_snapshotted_suspended_agents_drains_and_lets_them_go() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 1).await;
    running(&s, "acme", "b", "c1", 1).await;
    let before = suspended(&s, "acme", "a", 1).await;
    suspended(&s, "acme", "b", 1).await;
    assert_eq!(
        s.releasable_chunks().await.unwrap().get("c1").copied(),
        Some(2)
    );
    assert!(s.drain_chunk_releasing("c1").await.unwrap());
    let a = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(a.chunk_id, None, "free to wake on any chunk");
    assert_eq!(a.phase, Phase::Suspended);
    assert_eq!(
        a.epoch,
        before.epoch + 1,
        "the old chunk's copy is fenced off"
    );
    assert_eq!(a.snapshot_ref, before.snapshot_ref);
    let cs = s.chunks().await.unwrap();
    assert_eq!(cs[0].state, "draining");
    assert_eq!(s.chunk_agent_counts().await.unwrap().get("c1"), None);
    assert!(kinds(&s, "acme").await.contains(&"a:moved".to_string()));
}

#[tokio::test]
async fn release_refuses_agents_that_hold_room_or_lack_a_current_snapshot() {
    let Some(s) = store().await else { return };
    for c in ["run", "paused", "nosnap", "pending", "stale", "mixed"] {
        s.renew_chunk(&reg(c, 8), Duration::from_secs(10))
            .await
            .unwrap();
    }
    running(&s, "acme", "run", "run", 1).await;
    running(&s, "acme", "paused", "paused", 1).await;
    s.set_phase("acme", "paused", &[Phase::Running], Phase::Paused, false)
        .await
        .unwrap()
        .unwrap();
    running(&s, "acme", "nosnap", "nosnap", 1).await;
    s.set_phase("acme", "nosnap", &[Phase::Running], Phase::Suspended, true)
        .await
        .unwrap()
        .unwrap();
    running(&s, "acme", "pending", "pending", 1).await;
    let p = s
        .set_phase("acme", "pending", &[Phase::Running], Phase::Suspended, true)
        .await
        .unwrap()
        .unwrap();
    s.want_snapshot(&fence(&p, 1), &p.pool).await.unwrap();
    // Its snapshot is from before it last ran: the newer upload hasn't started yet.
    running(&s, "acme", "stale", "stale", 1).await;
    suspended(&s, "acme", "stale", 1).await;
    assert!(s.reserve_again("acme", "stale").await.unwrap());
    s.set_phase("acme", "stale", &[Phase::Starting], Phase::Running, false)
        .await
        .unwrap()
        .unwrap();
    s.set_phase("acme", "stale", &[Phase::Running], Phase::Suspended, true)
        .await
        .unwrap()
        .unwrap();
    running(&s, "acme", "m1", "mixed", 1).await;
    running(&s, "acme", "m2", "mixed", 1).await;
    suspended(&s, "acme", "m1", 1).await;
    let releasable = s.releasable_chunks().await.unwrap();
    for c in ["run", "paused", "nosnap", "pending", "stale", "mixed"] {
        assert!(!releasable.contains_key(c), "{c} listed");
        assert!(!s.drain_chunk_releasing(c).await.unwrap(), "{c} drained");
    }
    assert!(
        s.chunks()
            .await
            .unwrap()
            .iter()
            .all(|c| c.state == "active")
    );
    assert_eq!(
        s.agent("acme", "stale")
            .await
            .unwrap()
            .unwrap()
            .chunk_id
            .as_deref(),
        Some("stale")
    );
}

#[tokio::test]
async fn a_wake_between_selection_and_drain_wins() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 1).await;
    suspended(&s, "acme", "a", 1).await;
    assert!(s.releasable_chunks().await.unwrap().contains_key("c1"));
    // The scaler chose c1; the agent wakes where it is before the drain runs.
    assert!(s.reserve_again("acme", "a").await.unwrap());
    assert!(!s.drain_chunk_releasing("c1").await.unwrap());
    let a = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(a.chunk_id.as_deref(), Some("c1"));
    assert_eq!(a.phase, Phase::Starting);
    assert_eq!(s.chunks().await.unwrap()[0].state, "active");
}

#[tokio::test]
async fn a_resize_takes_room_on_its_chunk_or_changes_nothing() {
    let Some(s) = store().await else { return };
    s.renew_chunk(&reg("c1", 4), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 1).await;
    let need = |gib: i64| Need {
        cpu_millis: 500,
        memory_bytes: gib << 30,
        disk_bytes: 0,
        devices: Default::default(),
    };
    let spec = serde_json::json!({"state": "Running", "resources": {"memory": "2Gi"}});
    assert!(
        s.resize_in_place("acme", "a", &spec, need(2))
            .await
            .unwrap()
    );
    assert_eq!(s.chunks().await.unwrap()[0].reserved.memory_bytes, 2 << 30);
    let a = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!((a.need, a.spec.clone()), (need(2), spec));
    // Too big for the chunk: refused, nothing written.
    let huge = serde_json::json!({"state": "Running", "resources": {"memory": "5Gi"}});
    assert!(
        !s.resize_in_place("acme", "a", &huge, need(5))
            .await
            .unwrap()
    );
    assert_eq!(s.chunks().await.unwrap()[0].reserved.memory_bytes, 2 << 30);
    assert_eq!(s.agent("acme", "a").await.unwrap().unwrap().need, need(2));
    // Shrinking gives room back.
    let small = serde_json::json!({"state": "Running"});
    assert!(
        s.resize_in_place("acme", "a", &small, need(1))
            .await
            .unwrap()
    );
    assert_eq!(s.chunks().await.unwrap()[0].reserved.memory_bytes, 1 << 30);
}

#[tokio::test]
async fn exposed_ports_follow_the_spec_and_a_slug_is_unique() {
    let Some(s) = store().await else {
        return eprintln!("BASERA_TEST_PG unset: skipped");
    };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    let mut a = agent("acme", "web", 1);
    a.spec = serde_json::json!({"state": "Running", "ports": [{"port": 8000, "slug": "docs"}]});
    assert!(matches!(
        s.place(&a, "c1").await.unwrap(),
        Placed::Created(_)
    ));
    s.set_phase("acme", "web", &[Phase::Starting], Phase::Running, false)
        .await
        .unwrap();
    assert_eq!(
        s.port("docs").await.unwrap(),
        Some(PortRow {
            tenant: "acme".into(),
            name: "web".into(),
            port: 8000,
            public: false
        })
    );
    // Another agent can't take the slug, at create or by an update.
    let mut b = agent("globex", "web", 1);
    b.spec = a.spec.clone();
    assert!(matches!(
        s.place(&b, "c1").await,
        Err(StoreError::Conflict(_))
    ));
    b.spec = serde_json::json!({"state": "Running"});
    s.place(&b, "c1").await.unwrap();
    let need = b.need;
    let taken = s.update_spec("globex", "web", &a.spec, need.clone()).await;
    assert!(matches!(taken, Err(StoreError::Conflict(_))), "{taken:?}");
    // A change of ports on a running agent is an event, so the route feed sees it.
    let ports = serde_json::json!({"state": "Running", "ports": [{"port": 3000, "slug": "app", "public": true}]});
    s.update_spec("acme", "web", &ports, need.clone())
        .await
        .unwrap();
    assert_eq!(s.port("docs").await.unwrap(), None);
    assert!(s.port("app").await.unwrap().unwrap().public);
    let kinds: Vec<String> = s
        .events_after(0, Some("acme"), 100)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.kind)
        .collect();
    assert_eq!(kinds.last().map(String::as_str), Some("ports"), "{kinds:?}");
    // The same spec again is no event.
    s.update_spec("acme", "web", &ports, need.clone())
        .await
        .unwrap();
    assert_eq!(
        s.events_after(0, Some("acme"), 100).await.unwrap().len(),
        kinds.len()
    );
    s.delete_agent("acme", "web").await.unwrap();
    assert_eq!(s.port("app").await.unwrap(), None);
}

fn jentry(tenant: &str, agent: &str, uid: &str, seq: i64) -> JournalEntry {
    JournalEntry {
        tenant: tenant.into(),
        agent: agent.into(),
        uid: uid.into(),
        seq,
        at: chrono::Utc::now(),
        kind: "tool_call".into(),
        principal: "user:alice".into(),
        detail: serde_json::json!({"tool": "exec", "n": seq}),
        cursor: 0,
        cluster_uid: Some(format!("cluster-{uid}")),
    }
}

#[tokio::test]
async fn an_entry_with_a_nul_is_kept_and_does_not_hold_up_the_batch() {
    let Some(s) = store().await else {
        return;
    };
    let mut nul = jentry("acme", "n", "u-nul", 1);
    nul.detail = serde_json::json!({"tool": "fs_write", "path": "a\u{0}b"});
    let batch = vec![nul, jentry("acme", "n", "u-nul", 2)];
    assert_eq!(s.insert_journal(&batch, "default").await.unwrap(), 2);
    let kept = s.journal_after(0, Some("acme"), 100).await.unwrap();
    let e = kept
        .iter()
        .find(|e| e.uid == "u-nul" && e.seq == 1)
        .unwrap();
    assert_eq!(e.detail["path"], "a\u{FFFD}b");
}

#[tokio::test]
async fn journal_entries_are_kept_once_in_order_and_pruned_after_delivery() {
    let Some(s) = store().await else {
        return;
    };
    let batch = vec![
        jentry("acme", "a", "u-a", 1),
        jentry("acme", "a", "u-a", 2),
        jentry("globex", "b", "u-b", 1),
    ];
    assert_eq!(s.insert_journal(&batch, "default").await.unwrap(), 3);
    // A chunk retrying the same batch adds nothing.
    assert_eq!(s.insert_journal(&batch, "default").await.unwrap(), 0);
    let all = s.journal_after(0, None, 100).await.unwrap();
    assert_eq!(
        all.iter()
            .map(|e| (e.uid.as_str(), e.seq))
            .collect::<Vec<_>>(),
        [("u-a", 1), ("u-a", 2), ("u-b", 1)]
    );
    assert!(all.windows(2).all(|w| w[0].cursor < w[1].cursor));
    assert_eq!(all[0].principal, "user:alice");
    assert_eq!(all[0].cluster_uid.as_deref(), Some("cluster-u-a"));
    assert_eq!(all[1].detail["n"], 2);
    let acme = s.journal_after(0, Some("acme"), 100).await.unwrap();
    assert_eq!(acme.len(), 2);
    let after_first = s.journal_after(all[0].cursor, None, 100).await.unwrap();
    assert_eq!(after_first.len(), 2);
    let (ids, _) = s.journal_ids_after(0, 100).await.unwrap();
    assert_eq!(ids.len(), 3);
    assert_eq!(s.oldest_journal_id().await.unwrap(), Some(all[0].cursor));
    assert!(s.max_journal_id().await.unwrap() >= all[2].cursor);

    // Old enough, but the sink has only had the first: the rest stay.
    s.set_sink_cursor("hook/journal", all[0].cursor)
        .await
        .unwrap();
    let pruned = s
        .prune_journal(Duration::ZERO, &["hook/journal".to_owned()])
        .await
        .unwrap();
    assert_eq!(pruned, 1);
    assert_eq!(s.journal_after(0, None, 100).await.unwrap().len(), 2);
}

#[tokio::test]
async fn named_snapshots_are_claimed_once_and_fenced_by_uid_and_epoch() {
    let Some(s) = store().await else {
        return eprintln!("BASERA_TEST_PG unset: skipped");
    };
    s.renew_chunk(&reg("c1", 4), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    let stale = Duration::from_secs(900);
    let claim = |snap: &'static str, uid: String, epoch: i64| {
        let s = &s;
        async move {
            let r = format!("named/acme/{uid}/{snap}.tar");
            s.claim_named("acme", "a", &uid, epoch, snap, &r, stale)
                .await
                .unwrap()
                .0
        }
    };
    let (uid, e) = (a.uid.clone(), a.epoch);
    let NamedClaim::Reserved(t1) = claim("s1", uid.clone(), e).await else {
        panic!("s1 not claimed");
    };
    assert_eq!(
        claim("s2", uid.clone(), e).await,
        NamedClaim::InFlight,
        "one upload at a time"
    );
    assert_eq!(
        claim("s1", "other-uid".into(), e).await,
        NamedClaim::NoAgent
    );
    assert_eq!(claim("s1", uid.clone(), e + 1).await, NamedClaim::Moved);
    assert!(
        s.named_snapshots("acme", &uid).await.unwrap().is_empty(),
        "pending is not listed"
    );
    let done = s
        .finish_named("acme", "a", &uid, "s1", 42, true, true, &t1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((done.size, done.memory, done.sealed), (42, true, true));
    assert!(s.named_snapshots("acme", &uid).await.unwrap()[0].sealed);
    assert_eq!(claim("s1", uid.clone(), e).await, NamedClaim::Exists);
    let NamedClaim::Reserved(t2) = claim("s2", uid.clone(), e).await else {
        panic!("s2 not claimed");
    };
    // The agent moved while s2 uploaded: its record is refused.
    s.exec_for_tests("update agents set epoch = epoch + 1 where name = 'a'", &[])
        .await
        .unwrap();
    assert!(
        s.finish_named("acme", "a", &uid, "s2", 1, false, false, &t2)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        s.drop_named("acme", &uid, "s2").await.unwrap().as_deref(),
        Some(format!("named/acme/{uid}/s2.tar").as_str())
    );
    // A claim left by a router that died stops blocking once stale, and hands back its ref.
    assert!(matches!(
        claim("s3", uid.clone(), e + 1).await,
        NamedClaim::Reserved(_)
    ));
    let (fresh, gone) = s
        .claim_named("acme", "a", &uid, e + 1, "s4", "x", Duration::ZERO)
        .await
        .unwrap();
    assert!(matches!(fresh, NamedClaim::Reserved(_)));
    assert_eq!(gone, [format!("named/acme/{uid}/s3.tar")]);
    let names: Vec<_> = s
        .named_snapshots("acme", &uid)
        .await
        .unwrap()
        .into_iter()
        .map(|n| n.name)
        .collect();
    assert_eq!(names, ["s1"]);
    let mut all = s.drop_all_named("acme", &uid).await.unwrap();
    all.sort();
    assert_eq!(all, [format!("named/acme/{uid}/s1.tar"), "x".to_string()]);
}

#[tokio::test]
async fn a_late_router_never_touches_the_claim_that_replaced_its_own() {
    let Some(s) = store().await else {
        return eprintln!("BASERA_TEST_PG unset: skipped");
    };
    s.renew_chunk(&reg("c1", 4), Duration::from_secs(10))
        .await
        .unwrap();
    let a = running(&s, "acme", "a", "c1", 1).await;
    let (uid, e) = (a.uid.clone(), a.epoch);
    let r = format!("named/acme/{uid}/s1.tar");
    let claim = |stale: Duration| {
        let (s, uid, r) = (&s, uid.clone(), r.clone());
        async move {
            match s
                .claim_named("acme", "a", &uid, e, "s1", &r, stale)
                .await
                .unwrap()
                .0
            {
                NamedClaim::Reserved(token) => token,
                other => panic!("{other:?}"),
            }
        }
    };
    let old = claim(Duration::from_secs(900)).await;
    // The first router stalls past the stale window; a second claims the same name.
    let new = claim(Duration::ZERO).await;
    assert_ne!(old, new);
    assert!(
        s.finish_named("acme", "a", &uid, "s1", 1, false, false, &old)
            .await
            .unwrap()
            .is_none(),
        "the late upload is not recorded"
    );
    assert_eq!(
        s.release_named("acme", &uid, "s1", &old).await.unwrap(),
        None,
        "the late give-up drops nothing"
    );
    let done = s
        .finish_named("acme", "a", &uid, "s1", 42, true, false, &new)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.size, 42);
    assert_eq!(
        s.release_named("acme", &uid, "s1", &new).await.unwrap(),
        None,
        "a recorded snapshot is no claim to release"
    );
    assert_eq!(s.named_snapshots("acme", &uid).await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_renewal_records_the_chunks_free_warm_slots() {
    let Some(s) = store().await else { return };
    let mut r = reg("c1", 8);
    r.warm = serde_json::json!({"t/c": 3});
    s.renew_chunk(&r, Duration::from_secs(10)).await.unwrap();
    let rows = s.chunks().await.unwrap();
    assert_eq!(rows[0].warm, serde_json::json!({"t/c": 3}));
    r.warm = serde_json::json!({});
    s.renew_chunk(&r, Duration::from_secs(10)).await.unwrap();
    assert_eq!(
        s.chunks().await.unwrap()[0].warm,
        serde_json::json!({}),
        "the latest renewal wins"
    );
}

#[tokio::test]
async fn recorded_steps_are_kept_until_their_frames_expire_and_read_per_agent() {
    let Some(s) = store().await else {
        return;
    };
    let today = chrono::Utc::now().date_naive();
    let day = |d: i64| {
        (today + chrono::Duration::days(d))
            .format("%Y-%m-%d")
            .to_string()
    };
    let hash = "0123456789abcdef0123456789abcdef";
    let step = |seq: i64, after: Option<String>| {
        let mut e = jentry("rec", "desk", "u-desk", seq);
        e.kind = "display_step".into();
        e.detail = match after {
            Some(d) => serde_json::json!({"after": {"id": format!("{d}.{hash}")}}),
            None => serde_json::json!({}),
        };
        e
    };
    let batch = vec![
        step(1, Some(day(-1))),
        step(2, Some(day(0))),
        step(3, Some(day(30))),
        step(4, None),
        jentry("rec", "desk", "u-desk", 5),
    ];
    assert_eq!(s.insert_journal(&batch, "default").await.unwrap(), 5);
    let mut other = step(1, Some(day(30)));
    other.uid = "u-old".into();
    other.cluster_uid = Some("cluster-u-old".into());
    s.insert_journal(&[other], "default").await.unwrap();

    s.prune_journal(Duration::ZERO, &[]).await.unwrap();
    let kept: Vec<i64> = s
        .display_steps("rec", "desk", "cluster-u-desk", 0, 100)
        .await
        .unwrap()
        .iter()
        .map(|e| e.seq)
        .collect();
    assert_eq!(
        kept,
        [2, 3, 4],
        "expired and ordinary entries go, live steps stay"
    );
    let old = s
        .display_steps("rec", "desk", "cluster-u-old", 0, 100)
        .await
        .unwrap();
    assert_eq!(old.len(), 1, "another incarnation's steps are its own");
}

#[tokio::test]
async fn a_stopping_chunk_hands_on_an_agent_whose_final_state_is_recorded() {
    let Some(s) = store().await else { return };
    let ttl = Duration::from_secs(10);
    s.renew_chunk(&reg("c1", 8), ttl).await.unwrap();
    // The chunk suspends on its own: the store still says Running.
    let a = running(&s, "acme", "a", "c1", 1).await;
    let b = running(&s, "acme", "b", "c1", 1).await;
    assert!(snapshot(&s, &a, 5, "local:a/5").await.recorded);
    assert!(snapshot(&s, &b, 5, "local:b/5").await.recorded);
    s.want_snapshot(&fence(&b, 6), &b.pool).await.unwrap();
    assert!(
        !s.release_stopped(&fence(&a, 5), &a.pool).await.unwrap(),
        "only from a stopping chunk"
    );
    let stopping = ChunkRegistration {
        stopping: true,
        ..reg("c1", 8)
    };
    let assigned = s.renew_chunk(&stopping, ttl).await.unwrap();
    assert_eq!(assigned.len(), 2, "the lease alone hands nothing on");
    let c1 = &s.chunks().await.unwrap()[0];
    assert!(c1.stopping);
    assert_eq!(
        c1.state, "active",
        "routers that predate stopping still route to it"
    );
    assert_eq!(
        s.place(&agent("acme", "new", 1), "c1").await.unwrap(),
        Placed::NoRoom,
        "nothing new lands on a stopping chunk"
    );

    assert!(
        !s.release_stopped(&fence(&a, 4), &a.pool).await.unwrap(),
        "an older snapshot is never its final state"
    );
    assert!(
        !s.release_stopped(&fence(&b, 5), &b.pool).await.unwrap(),
        "a newer upload is still under way"
    );
    assert!(s.release_stopped(&fence(&a, 5), &a.pool).await.unwrap());
    let got = s.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(
        got.chunk_id, None,
        "wakes on another chunk at its next call"
    );
    assert_eq!(got.phase, Phase::Suspended);
    assert_eq!(
        got.epoch,
        a.epoch + 1,
        "the stopping chunk's copy is fenced off"
    );
    assert_eq!(got.snapshot_ref.as_deref(), Some("local:a/5"));
    assert!(
        !s.release_stopped(&fence(&a, 5), &a.pool).await.unwrap(),
        "once"
    );
    assert_eq!(
        s.agent("acme", "b")
            .await
            .unwrap()
            .unwrap()
            .chunk_id
            .as_deref(),
        Some("c1")
    );

    // The same id back, not stopping (a chunk that rejoins as itself), takes placements again.
    s.renew_chunk(&reg("c1", 8), ttl).await.unwrap();
    assert!(!s.chunks().await.unwrap()[0].stopping);
    assert!(matches!(
        s.place(&agent("acme", "new", 1), "c1").await.unwrap(),
        Placed::Created(_)
    ));
}

#[tokio::test]
async fn release_takes_only_the_exact_current_snapshot_of_the_placement() {
    let Some(s) = store().await else { return };
    let ttl = Duration::from_secs(10);
    s.renew_chunk(&reg("c1", 8), ttl).await.unwrap();
    let stopping = ChunkRegistration {
        stopping: true,
        ..reg("c1", 8)
    };
    let a = running(&s, "acme", "a", "c1", 1).await;
    let lost = running(&s, "acme", "l", "c1", 1).await;
    // A backup at the seq a suspend would have: not the agent's state, so never a release.
    let b = fence(&a, 7);
    assert!(
        s.record_snapshot(&b, &a.pool, "local:a/7", false, false)
            .await
            .unwrap()
            .recorded
    );
    s.renew_chunk(&stopping, ttl).await.unwrap();
    assert!(!s.release_stopped(&b, &a.pool).await.unwrap(), "a backup");
    assert!(snapshot(&s, &a, 8, "local:a/8").await.recorded);
    let wrong_uid = SnapshotFence {
        uid: "someone-else".into(),
        ..fence(&a, 8)
    };
    assert!(
        !s.release_stopped(&wrong_uid, &a.pool).await.unwrap(),
        "another uid"
    );
    let wrong_epoch = SnapshotFence {
        epoch: a.epoch + 1,
        ..fence(&a, 8)
    };
    assert!(
        !s.release_stopped(&wrong_epoch, &a.pool).await.unwrap(),
        "another epoch"
    );
    assert!(
        !s.release_stopped(&fence(&a, 8), "other-pool")
            .await
            .unwrap(),
        "another pool"
    );
    assert!(snapshot(&s, &lost, 8, "local:l/8").await.recorded);
    s.exec_for_tests("update agents set phase = 'Lost' where name = 'l'", &[])
        .await
        .unwrap();
    assert!(
        !s.release_stopped(&fence(&lost, 8), &lost.pool)
            .await
            .unwrap(),
        "a Lost agent"
    );
    assert!(s.release_stopped(&fence(&a, 8), &a.pool).await.unwrap());
}

#[tokio::test]
async fn a_draining_chunk_stays_draining_through_a_stopping_renewal() {
    let Some(s) = store().await else { return };
    let ttl = Duration::from_secs(10);
    s.renew_chunk(&reg("c1", 8), ttl).await.unwrap();
    assert!(s.drain_chunk("c1").await.unwrap());
    let stopping = ChunkRegistration {
        stopping: true,
        ..reg("c1", 8)
    };
    s.renew_chunk(&stopping, ttl).await.unwrap();
    assert_eq!(s.chunks().await.unwrap()[0].state, "draining");
    s.renew_chunk(&reg("c1", 8), ttl).await.unwrap();
    assert_eq!(
        s.chunks().await.unwrap()[0].state,
        "draining",
        "a renewal never undoes a scaler's drain"
    );
}

#[tokio::test]
async fn a_stopping_chunk_that_runs_out_of_time_is_lost_like_any_other() {
    let Some(s) = store().await else { return };
    let stopping = ChunkRegistration {
        stopping: true,
        ..reg("c1", 8)
    };
    s.renew_chunk(&reg("c1", 8), Duration::from_secs(10))
        .await
        .unwrap();
    running(&s, "acme", "a", "c1", 1).await;
    s.renew_chunk(&stopping, Duration::from_millis(1))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        s.lapsed_chunks(Duration::from_millis(10)).await.unwrap(),
        vec!["c1".to_string()]
    );
    let report = s.mark_chunk_lost("c1", NOW).await.unwrap();
    assert_eq!(
        report.lost, 1,
        "its unsnapshotted agent waits as Lost, as before"
    );
    assert_eq!(s.chunks().await.unwrap()[0].state, "lost");
}
