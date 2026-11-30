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
        id: id.into(),
        pool: "default".into(),
        endpoint: format!("{id}:7878"),
        labels: serde_json::json!({}),
        capacity: ChunkCapacity {
            cpu_millis: 4000,
            memory_bytes: mem_gib << 30,
            cpu_overcommit: 1.0,
        },
    }
}

fn agent(tenant: &str, name: &str, mem_gib: i64) -> NewAgent {
    NewAgent {
        tenant: tenant.into(),
        name: name.into(),
        uid: uuid::Uuid::now_v7().to_string(),
        spec: serde_json::json!({"state": "Running"}),
        need: Need {
            cpu_millis: 500,
            memory_bytes: mem_gib << 30,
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
    };
    s.put_token(&t).await.unwrap();
    assert_eq!(s.token("abc").await.unwrap().unwrap().tenant, "acme");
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
