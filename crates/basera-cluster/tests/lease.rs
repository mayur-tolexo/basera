#![allow(clippy::unwrap_used)]
use basera_cluster::*;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// Tests share one database: each holds this lock for its whole run.
static DB: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn reg(id: &str) -> ChunkRegistration {
    ChunkRegistration {
        warm_wanted: serde_json::json!({}),
        stopping: false,
        id: id.into(),
        pool: "default".into(),
        endpoint: "x:1".into(),
        labels: serde_json::json!({}),
        capacity: ChunkCapacity {
            cpu_millis: 1000,
            memory_bytes: 1 << 30,
            cpu_overcommit: 1.0,
            disk: None,
            devices: Default::default(),
        },
        warm: serde_json::json!({}),
    }
}

#[derive(Debug)]
struct FailingStore;

#[async_trait::async_trait]
impl Renew for FailingStore {
    async fn renew(
        &self,
        _: &ChunkRegistration,
        _: Duration,
    ) -> Result<Vec<Assignment>, StoreError> {
        Err(StoreError::Unavailable("down".into()))
    }
}

fn direct(s: &Arc<PgStore>) -> Arc<dyn Renew> {
    Arc::new(StoreRenew(s.clone()))
}

#[tokio::test]
async fn renews_and_fences_when_the_store_is_gone() {
    let Ok(dsn) = std::env::var("BASERA_TEST_PG") else {
        return;
    };
    let _lock = DB.lock().await;
    let s = Arc::new(PgStore::connect(&dsn).await.unwrap());
    s.migrate().await.unwrap();
    s.reset_for_tests().await.unwrap();
    let lease = ChunkLease::start(
        direct(&s),
        reg("lease-1"),
        Duration::from_millis(50),
        Duration::from_millis(300),
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    let c = s
        .chunks()
        .await
        .unwrap()
        .into_iter()
        .find(|c| c.id == "lease-1")
        .unwrap();
    assert!(c.lease_until > chrono::Utc::now());
    assert!(!lease.fenced.load(Ordering::SeqCst));

    let lease2 = ChunkLease::start(
        Arc::new(FailingStore),
        reg("lease-2"),
        Duration::from_millis(50),
        Duration::from_millis(300),
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !lease2.fenced.load(Ordering::SeqCst),
        "not before the lease could lapse"
    );
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(lease2.fenced.load(Ordering::SeqCst));
}

/// A store that never answers (a black-holed connection).
#[derive(Debug)]
struct HangingStore;

#[async_trait::async_trait]
impl Renew for HangingStore {
    async fn renew(
        &self,
        _: &ChunkRegistration,
        _: Duration,
    ) -> Result<Vec<Assignment>, StoreError> {
        std::future::pending().await
    }
}

#[tokio::test]
async fn a_hanging_store_fences_before_the_lease_can_lapse() {
    let lease = ChunkLease::start(
        Arc::new(HangingStore),
        reg("hang"),
        Duration::from_millis(50),
        Duration::from_millis(300),
    );
    // The store would expire the lease at 300 ms; the chunk must already be fenced by then.
    tokio::time::sleep(Duration::from_millis(290)).await;
    assert!(
        lease.fenced.load(Ordering::SeqCst),
        "fenced before the lease could lapse"
    );
}

#[tokio::test]
async fn renewals_report_the_chunks_assignments() {
    let Ok(dsn) = std::env::var("BASERA_TEST_PG") else {
        return;
    };
    let _lock = DB.lock().await;
    let s = Arc::new(PgStore::connect(&dsn).await.unwrap());
    s.migrate().await.unwrap();
    s.reset_for_tests().await.unwrap();
    s.renew_chunk(&reg("lease-3"), Duration::from_secs(10))
        .await
        .unwrap();
    let a = NewAgent {
        tenant: "acme".into(),
        name: "a".into(),
        uid: "u".into(),
        pool: "default".into(),
        spec: serde_json::json!({}),
        need: Need {
            cpu_millis: 1,
            memory_bytes: 1,
            disk_bytes: 0,
            devices: Default::default(),
        },
    };
    s.place(&a, "lease-3").await.unwrap();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = seen.clone();
    let on: OnAssigned = Arc::new(move |got: Vec<Assignment>| sink.lock().unwrap().push(got));
    let _lease = ChunkLease::start_with(
        direct(&s),
        reg("lease-3"),
        Duration::from_millis(50),
        Duration::from_millis(300),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        Some(on),
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    let seen = seen.lock().unwrap();
    assert!(!seen.is_empty());
    assert_eq!(
        seen[0],
        vec![Assignment {
            tenant: "acme".into(),
            name: "a".into(),
            uid: "u".into(),
            epoch: 1,
            durable: false,
        }]
    );
}

/// Renews once, then can't reach the cluster; says how long the cluster waits.
#[derive(Debug, Default)]
struct CutOff {
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl Renew for CutOff {
    async fn renew(
        &self,
        _: &ChunkRegistration,
        _: Duration,
    ) -> Result<Vec<Assignment>, StoreError> {
        match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(vec![]),
            _ => Err(StoreError::Unavailable("cut off".into())),
        }
    }

    fn give_up_after(&self) -> Option<Duration> {
        Some(Duration::from_millis(1000))
    }
}

#[tokio::test]
async fn a_chunk_cut_off_past_the_clusters_patience_stops_its_agents_once_and_early() {
    let fired = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = fired.clone();
    let hooks = LeaseHooks {
        on_cut_off: Some(Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
        })),
        ..Default::default()
    };
    let _lease = ChunkLease::start_hooked(
        Arc::new(CutOff::default()),
        reg("cut-off"),
        Duration::from_millis(50),
        Duration::from_millis(200),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hooks,
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(fired.load(Ordering::SeqCst), 0, "not yet");
    // Before the cluster's 1 s, with time left to checkpoint.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(fired.load(Ordering::SeqCst), 1, "once");
}

/// Can't reach the cluster on renewals 2 to 30, then can again.
#[derive(Debug, Default)]
struct Outage {
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl Renew for Outage {
    async fn renew(
        &self,
        _: &ChunkRegistration,
        _: Duration,
    ) -> Result<Vec<Assignment>, StoreError> {
        match self.calls.fetch_add(1, Ordering::SeqCst) {
            1..=30 => Err(StoreError::Unavailable("cut off".into())),
            _ => Ok(vec![Assignment {
                tenant: "t".into(),
                name: "a".into(),
                uid: "u".into(),
                epoch: 1,
                durable: false,
            }]),
        }
    }

    fn give_up_after(&self) -> Option<Duration> {
        Some(Duration::from_millis(600))
    }
}

#[tokio::test]
async fn a_chunk_back_after_a_cut_off_hears_what_it_still_holds() {
    let back = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (cut, sink) = (
        Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        back.clone(),
    );
    let count = cut.clone();
    let hooks = LeaseHooks {
        on_cut_off: Some(Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
        })),
        on_back: Some(Arc::new(move |a: Vec<Assignment>| {
            sink.lock().unwrap().push(a)
        })),
        ..Default::default()
    };
    let _lease = ChunkLease::start_hooked(
        Arc::new(Outage::default()),
        reg("outage"),
        Duration::from_millis(30),
        Duration::from_millis(200),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hooks,
    );
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(cut.load(Ordering::SeqCst), 1);
    let back = back.lock().unwrap();
    assert_eq!(back.len(), 1, "once, on the first renewal back");
    assert_eq!(back[0][0].name, "a");
}

/// Records whether each renewal said the chunk was stopping.
#[derive(Debug, Default)]
struct Recording(std::sync::Mutex<Vec<bool>>);

#[async_trait::async_trait]
impl Renew for Recording {
    async fn renew(
        &self,
        reg: &ChunkRegistration,
        _: Duration,
    ) -> Result<Vec<Assignment>, StoreError> {
        self.0.lock().unwrap().push(reg.stopping);
        Ok(Vec::new())
    }
}

#[tokio::test]
async fn a_stopping_chunk_says_so_at_once() {
    let store = Arc::new(Recording::default());
    let stop = Arc::new(StopSignal::default());
    // A long interval: only the stop signal can bring a renewal sooner.
    ChunkLease::start_hooked(
        store.clone(),
        reg("stop-1"),
        Duration::from_secs(60),
        Duration::from_secs(120),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        LeaseHooks {
            stop: Some(stop.clone()),
            ..Default::default()
        },
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(*store.0.lock().unwrap(), [false]);
    stop.stop();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(*store.0.lock().unwrap(), [false, true]);
}
