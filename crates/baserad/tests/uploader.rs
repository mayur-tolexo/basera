#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use basera_cluster::*;
use basera_server::agents::{SnapshotSink, SuspendedAgent};
use basera_snapshot::{LocalStore, SnapshotRef, SnapshotStore};
use baserad::snapshots::Uploader;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

static DB: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const KEY: &str = "router-key-for-uploader-tests-0123456789";

async fn store() -> Option<Arc<PgStore>> {
    let dsn = std::env::var("BASERA_TEST_PG").ok()?;
    let store = Arc::new(PgStore::connect(&dsn).await.unwrap());
    store.migrate().await.unwrap();
    store.reset_for_tests().await.unwrap();
    Some(store)
}

/// The agent's row, placed on chunk c1 of the default pool.
async fn placed(store: &PgStore) -> AgentRow {
    store
        .renew_chunk(
            &ChunkRegistration {
                warm_wanted: serde_json::json!({}),
                stopping: false,
                id: "c1".into(),
                pool: "default".into(),
                endpoint: "c1:1".into(),
                labels: serde_json::json!({}),
                capacity: ChunkCapacity {
                    cpu_millis: 4000,
                    memory_bytes: 8 << 30,
                    cpu_overcommit: 1.0,
                    disk: None,
                    devices: Default::default(),
                },
                warm: serde_json::json!({}),
            },
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    let a = NewAgent {
        tenant: "acme".into(),
        name: "a".into(),
        uid: "cluster-uid-1".into(),
        pool: "default".into(),
        spec: serde_json::json!({}),
        need: Need {
            cpu_millis: 100,
            memory_bytes: 1 << 20,
            disk_bytes: 0,
            devices: Default::default(),
        },
    };
    match store.place(&a, "c1").await.unwrap() {
        Placed::Created(row) => row,
        other => panic!("{other:?}"),
    }
}

/// A router on `l` with a local snapshot store in `snaps`.
async fn router(store: Arc<PgStore>, snaps: &Path, l: tokio::net::TcpListener) {
    let snapshots: Arc<dyn SnapshotStore> =
        Arc::new(LocalStore::new(snaps).with_signing(basera_router::pools::blob_key(KEY)));
    router_with(store, Some(snapshots), l).await
}

async fn router_with(
    store: Arc<PgStore>,
    snapshots: Option<Arc<dyn SnapshotStore>>,
    l: tokio::net::TcpListener,
) {
    let r = basera_router::Router::new(
        store,
        basera_router::RouterConfig {
            router_key: KEY.into(),
            snapshots,
            refresh: Duration::from_secs(60),
            default_need: Need::default(),
            token_cache_ttl: Duration::from_secs(1),
            lost_after: Duration::from_secs(60),
            forget_lost_after: Duration::from_secs(3600),
            move_after: Duration::from_secs(3600),
            rescue_retention: Duration::from_secs(3600),
            release_suspended_after: Duration::ZERO,
            snapshot_gc_every: Duration::ZERO,
            snapshot_gc_grace: Duration::from_secs(3600),
            controller_every: Duration::from_secs(60),
            stale_start_after: Duration::from_secs(600),
            event_sinks: vec![],
            event_retention: Duration::from_secs(86400),
            plugins: basera_router::plugins::Plugins::default(),
            scale_every: Duration::from_secs(60),
            kube: None,
            scale_secret: None,
            audit: false,
            cluster_name: "basera".into(),
            capacity_wait: Duration::from_secs(0),
            preview_domain: None,
            chunk_retry: Duration::ZERO,
        },
    )
    .await
    .unwrap();
    r.refresh_chunks().await.unwrap();
    tokio::spawn(async move { axum::serve(l, basera_router::api(r)).await.unwrap() });
}

fn client(base: &str) -> RouterClient {
    RouterClient::new(
        base,
        "default",
        &basera_router::pools::pool_secret(KEY, "default"),
    )
    .unwrap()
}

fn suspended(ws: &Path, row: &AgentRow, uid: &str) -> SuspendedAgent {
    SuspendedAgent {
        tenant: "acme".into(),
        name: "a".into(),
        uid: "local-uid".into(),
        epoch: Some(row.epoch),
        cluster_uid: Some(uid.into()),
        workspace: ws.to_path_buf(),
        checkpoint: None,
        layer: None,
    }
}

async fn wait_for_ref(store: &PgStore) -> Option<String> {
    for _ in 0..100 {
        if let Some(r) = store
            .agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .snapshot_ref
        {
            return Some(r);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    None
}

#[tokio::test]
async fn suspend_uploads_through_the_router_and_records() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let row = placed(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::write(ws.join("notes.txt"), "kept").unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    router(store.clone(), &dir.path().join("snaps"), l).await;
    let up = Uploader::new(client(&base), dir.path().join("exports"), None);
    // A root agent's installs go with it.
    let layer = dir.path().join("upper");
    std::fs::create_dir_all(layer.join("usr/local/bin")).unwrap();
    std::fs::write(layer.join("usr/local/bin/tool"), "tool-v1").unwrap();
    up.suspended(SuspendedAgent {
        layer: Some(layer),
        ..suspended(&ws, &row, &row.uid)
    });
    let r = wait_for_ref(&store).await.expect("recorded");
    assert!(r.contains("tenants/acme/a/"), "{r}");
    let tar = dir.path().join("got.tar");
    LocalStore::new(dir.path().join("snaps"))
        .get(&SnapshotRef(r), &tar)
        .await
        .unwrap();
    let out = dir.path().join("out");
    basera_snapshot::unpack(&tar, &out).unwrap();
    assert_eq!(
        std::fs::read_to_string(out.join("workspace/notes.txt")).unwrap(),
        "kept"
    );
    assert_eq!(
        std::fs::read_to_string(out.join("upper/usr/local/bin/tool")).unwrap(),
        "tool-v1"
    );
}

#[tokio::test]
async fn a_keyed_chunk_uploads_its_snapshot_encrypted_for_the_cluster_agent() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let row = placed(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::write(ws.join("notes.txt"), "secret").unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    router(store.clone(), &dir.path().join("snaps"), l).await;
    let keys = basera_snapshot::Keyring {
        current: Some(basera_snapshot::Key::from_file_contents(&[9; 32]).unwrap()),
        ..Default::default()
    };
    let up = Uploader::new(
        client(&base),
        dir.path().join("exports"),
        Some(keys.clone()),
    );
    up.suspended(suspended(&ws, &row, &row.uid));
    let r = wait_for_ref(&store).await.expect("recorded");
    let tar = dir.path().join("got.tar");
    LocalStore::new(dir.path().join("snaps"))
        .get(&SnapshotRef(r), &tar)
        .await
        .unwrap();
    let raw = std::fs::read(&tar).unwrap();
    assert_eq!(&raw[..4], b"BSN1");
    assert!(!raw.windows(6).any(|w| w == b"secret"), "no plaintext");
    let out = dir.path().join("out");
    assert!(
        basera_snapshot::unpack_sealed(&tar, &out, Some((&keys, "acme/local-uid"))).is_err(),
        "bound to the cluster uid, not the chunk's own"
    );
    basera_snapshot::unpack_sealed(&tar, &out, Some((&keys, "acme/cluster-uid-1"))).unwrap();
    assert_eq!(
        std::fs::read_to_string(out.join("workspace/notes.txt")).unwrap(),
        "secret"
    );
}

#[tokio::test]
async fn suspend_succeeds_while_the_router_is_down() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let row = placed(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    // The router's port is known but nothing listens yet.
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    let up = Uploader::new(
        client(&format!("http://{addr}")),
        dir.path().join("exports"),
        None,
    )
    .with_backoff(Duration::from_millis(50));
    let t = Instant::now();
    up.suspended(suspended(&ws, &row, &row.uid));
    assert!(
        t.elapsed() < Duration::from_millis(50),
        "the suspend never waits for the upload"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    let l = tokio::net::TcpListener::bind(addr).await.unwrap();
    router(store.clone(), &dir.path().join("snaps"), l).await;
    assert!(wait_for_ref(&store).await.is_some());
}

#[tokio::test]
async fn a_snapshot_of_another_uid_is_never_recorded() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let row = placed(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    router(store.clone(), &dir.path().join("snaps"), l).await;
    let up = Uploader::new(client(&base), dir.path().join("exports"), None);
    up.suspended(suspended(&ws, &row, "an-older-agent-of-the-same-name"));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        store
            .agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .snapshot_ref,
        None
    );
    assert!(
        std::fs::read_dir(dir.path().join("exports"))
            .map(|d| d.count() == 0)
            .unwrap_or(true),
        "nothing left in exports"
    );
}

#[tokio::test]
async fn without_a_snapshot_store_nothing_waits() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let row = placed(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    router_with(store.clone(), None, l).await;
    let up = Uploader::new(client(&base), dir.path().join("exports"), None);
    up.suspended(suspended(&ws, &row, &row.uid));
    // The upload gives up at once, and the agent never waits for a snapshot.
    baserad::snapshots::drain(Duration::from_secs(5)).await;
    let now = store.agent("acme", "a").await.unwrap().unwrap();
    assert!(!now.snapshot_pending);
    assert_eq!(now.snapshot_ref, None);
}

#[tokio::test]
async fn drain_waits_for_uploads() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let row = placed(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::write(ws.join("f"), vec![1u8; 4 << 20]).unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    router(store.clone(), &dir.path().join("snaps"), l).await;
    let up = Uploader::new(client(&base), dir.path().join("exports"), None);
    up.suspended(suspended(&ws, &row, &row.uid));
    baserad::snapshots::drain(Duration::from_secs(10)).await;
    // Done when drain returns, without polling.
    assert!(
        store
            .agent("acme", "a")
            .await
            .unwrap()
            .unwrap()
            .snapshot_ref
            .is_some()
    );
}

#[tokio::test]
async fn a_backup_is_recorded_as_the_durable_copy_but_not_the_latest_state() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let row = placed(&store).await;
    store
        .set_phase("acme", "a", &[Phase::Starting], Phase::Running, false)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::write(ws.join("notes.txt"), "running").unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    router(store.clone(), &dir.path().join("snaps"), l).await;
    let up = Uploader::new(client(&base), dir.path().join("exports"), None);
    let got = up.backup(suspended(&ws, &row, &row.uid), now_ms()).await;
    assert_eq!(got, basera_server::agents::BackupOutcome::Recorded);
    assert!(wait_for_ref(&store).await.is_some());
    // Suspended now, but its copy is from before: a scale-down must not release it from that.
    store
        .set_phase("acme", "a", &[Phase::Running], Phase::Suspended, true)
        .await
        .unwrap();
    assert!(store.releasable_chunks().await.unwrap().is_empty());
    // An agent the cluster moved on from takes no backup.
    let stale = SuspendedAgent {
        epoch: Some(row.epoch - 1),
        ..suspended(&ws, &row, &row.uid)
    };
    assert_eq!(
        up.backup(stale, now_ms()).await,
        basera_server::agents::BackupOutcome::Skipped
    );
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

async fn chunk_of(store: &PgStore) -> Option<String> {
    store.agent("acme", "a").await.unwrap().unwrap().chunk_id
}

/// Placed and started, as a running agent's row is.
async fn running(store: &PgStore) -> AgentRow {
    placed(store).await;
    store
        .set_phase("acme", "a", &[Phase::Starting], Phase::Running, false)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn a_stopping_chunk_hands_an_agent_on_once_its_last_suspend_is_recorded() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let row = running(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    router(store.clone(), &dir.path().join("snaps"), l).await;
    let c = client(&base);
    let up = Uploader::new(c.clone(), dir.path().join("exports"), None);

    // Suspended and recorded before the stop: handed on by the sweep after the stop's suspends.
    up.suspended(suspended(&ws, &row, &row.uid));
    wait_for_ref(&store).await.expect("recorded");
    baserad::snapshots::drain(Duration::from_secs(5)).await;
    let stopping = ChunkRegistration {
        warm_wanted: serde_json::json!({}),
        stopping: true,
        id: "c1".into(),
        pool: "default".into(),
        endpoint: "c1:1".into(),
        labels: serde_json::json!({}),
        capacity: ChunkCapacity {
            cpu_millis: 4000,
            memory_bytes: 8 << 30,
            cpu_overcommit: 1.0,
            disk: None,
            devices: Default::default(),
        },
        warm: serde_json::json!({}),
    };
    c.renew(&stopping, Duration::from_secs(30)).await.unwrap();
    up.begin_stop();
    assert_eq!(
        chunk_of(&store).await.as_deref(),
        Some("c1"),
        "not before the sweep"
    );
    up.release_settled().await;
    assert_eq!(chunk_of(&store).await, None);
}

#[tokio::test]
async fn a_stopping_chunk_hands_an_agent_on_as_its_upload_is_recorded() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let row = running(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    router(store.clone(), &dir.path().join("snaps"), l).await;
    let c = client(&base);
    let reg = |stopping| ChunkRegistration {
        warm_wanted: serde_json::json!({}),
        stopping,
        id: "c1".into(),
        pool: "default".into(),
        endpoint: "c1:1".into(),
        labels: serde_json::json!({}),
        capacity: ChunkCapacity {
            cpu_millis: 4000,
            memory_bytes: 8 << 30,
            cpu_overcommit: 1.0,
            disk: None,
            devices: Default::default(),
        },
        warm: serde_json::json!({}),
    };
    c.renew(&reg(true), Duration::from_secs(30)).await.unwrap();
    let up = Uploader::new(c.clone(), dir.path().join("exports"), None);
    up.begin_stop();
    // The stop's suspend: once recorded, the agent is handed on without waiting for the rest.
    up.suspended(suspended(&ws, &row, &row.uid));
    for _ in 0..100 {
        if chunk_of(&store).await.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let a = store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(a.chunk_id, None);
    assert_eq!(a.epoch, row.epoch + 1);
    assert!(a.snapshot_ref.is_some());
}

fn stopping_reg() -> ChunkRegistration {
    ChunkRegistration {
        warm_wanted: serde_json::json!({}),
        stopping: true,
        id: "c1".into(),
        pool: "default".into(),
        endpoint: "c1:1".into(),
        labels: serde_json::json!({}),
        capacity: ChunkCapacity {
            cpu_millis: 4000,
            memory_bytes: 8 << 30,
            cpu_overcommit: 1.0,
            disk: None,
            devices: Default::default(),
        },
        warm: serde_json::json!({}),
    }
}

/// An uploader on a running agent whose suspend is recorded, its chunk stopping.
async fn recorded_then_stopping(
    store: &Arc<PgStore>,
    dir: &Path,
    resume_between: bool,
) -> (Uploader, AgentRow) {
    let row = running(store).await;
    let ws = dir.join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    router(store.clone(), &dir.join("snaps"), l).await;
    let c = client(&base);
    let up = Uploader::new(c.clone(), dir.join("exports"), None);
    up.suspended(suspended(&ws, &row, &row.uid));
    if resume_between {
        // A call resumes it here while its upload is still under way.
        assert!(up.starting("acme", "a"));
    }
    wait_for_ref(store).await.expect("recorded");
    baserad::snapshots::drain(Duration::from_secs(5)).await;
    c.renew(&stopping_reg(), Duration::from_secs(30))
        .await
        .unwrap();
    up.begin_stop();
    (up, row)
}

#[tokio::test]
async fn an_agent_resumed_after_its_suspend_is_never_handed_on_from_it() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let dir = tempfile::tempdir().unwrap();
    let (up, _) = recorded_then_stopping(&store, dir.path(), true).await;
    up.release_settled().await;
    assert_eq!(
        chunk_of(&store).await.as_deref(),
        Some("c1"),
        "its writes after that suspend would be lost"
    );
}

#[tokio::test]
async fn an_agent_still_running_here_is_never_handed_on() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let dir = tempfile::tempdir().unwrap();
    let (up, row) = recorded_then_stopping(&store, dir.path(), false).await;
    // A shutdown that timed out: the agent runs although its last suspend here is recorded.
    up.on_live(Arc::new(|_, _| true));
    up.release_settled().await;
    assert_eq!(chunk_of(&store).await.as_deref(), Some("c1"));
    // The stop suspends it after all: that suspend, once recorded, hands it on.
    up.on_live(Arc::new(|_, _| false));
    let ws = dir.path().join("ws");
    up.suspended(suspended(&ws, &row, &row.uid));
    for _ in 0..100 {
        if chunk_of(&store).await.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(chunk_of(&store).await, None);
}

#[tokio::test]
async fn a_handed_on_agent_may_not_start_here_again() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let dir = tempfile::tempdir().unwrap();
    let (up, _) = recorded_then_stopping(&store, dir.path(), false).await;
    up.release_settled().await;
    assert_eq!(chunk_of(&store).await, None);
    assert!(!up.starting("acme", "a"));
    assert!(up.starting("acme", "other"));
}

#[tokio::test]
async fn a_suspend_recorded_after_the_agent_woke_leaves_a_frozen_agent_its_room() {
    let _lock = DB.lock().await;
    let Some(store) = store().await else { return };
    let row = placed(&store).await;
    store
        .set_phase("acme", "a", &[Phase::Starting], Phase::Paused, false)
        .await
        .unwrap()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    router(store.clone(), &dir.path().join("snaps"), l).await;
    let up = Uploader::new(client(&base), dir.path().join("exports"), None);
    // Woken before its upload even starts: the test runtime runs the upload only at the next await.
    up.suspended(suspended(&ws, &row, &row.uid));
    assert!(up.starting("acme", "a"));
    wait_for_ref(&store).await.expect("recorded");
    assert_eq!(
        store.agent("acme", "a").await.unwrap().unwrap().phase,
        Phase::Paused
    );
    up.suspended(suspended(&ws, &row, &row.uid));
    for _ in 0..100 {
        if store.agent("acme", "a").await.unwrap().unwrap().phase == Phase::Suspended {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("a suspend of the frozen agent gives its room back");
}
