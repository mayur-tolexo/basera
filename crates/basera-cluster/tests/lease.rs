#![allow(clippy::unwrap_used)]
use basera_cluster::*;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

fn reg(id: &str) -> ChunkRegistration {
    ChunkRegistration {
        id: id.into(),
        pool: "default".into(),
        endpoint: "x:1".into(),
        labels: serde_json::json!({}),
        capacity: ChunkCapacity {
            cpu_millis: 1000,
            memory_bytes: 1 << 30,
            cpu_overcommit: 1.0,
        },
    }
}

#[derive(Debug)]
struct FailingStore;

fn down<T>() -> Result<T, StoreError> {
    Err(StoreError::Unavailable("down".into()))
}

#[async_trait::async_trait]
impl ClusterStore for FailingStore {
    async fn migrate(&self) -> Result<(), StoreError> {
        down()
    }
    async fn renew_chunk(&self, _: &ChunkRegistration, _: Duration) -> Result<(), StoreError> {
        down()
    }
    async fn chunks(&self) -> Result<Vec<ChunkRow>, StoreError> {
        down()
    }
    async fn agent(&self, _: &str, _: &str) -> Result<Option<AgentRow>, StoreError> {
        down()
    }
    async fn agents(&self, _: &str) -> Result<Vec<AgentRow>, StoreError> {
        down()
    }
    async fn place(&self, _: &NewAgent, _: &str) -> Result<Placed, StoreError> {
        down()
    }
    async fn set_phase(
        &self,
        _: &str,
        _: &str,
        _: &[Phase],
        _: Phase,
        _: bool,
    ) -> Result<Option<AgentRow>, StoreError> {
        down()
    }
    async fn reserve_again(&self, _: &str, _: &str) -> Result<bool, StoreError> {
        down()
    }
    async fn update_spec(
        &self,
        _: &str,
        _: &str,
        _: &serde_json::Value,
        _: Need,
    ) -> Result<(), StoreError> {
        down()
    }
    async fn delete_agent(&self, _: &str, _: &str) -> Result<bool, StoreError> {
        down()
    }
    async fn put_shared(&self, _: &SharedObject) -> Result<(), StoreError> {
        down()
    }
    async fn delete_shared(&self, _: &str, _: &str, _: &str) -> Result<bool, StoreError> {
        down()
    }
    async fn shared(&self) -> Result<Vec<SharedObject>, StoreError> {
        down()
    }
    async fn token(&self, _: &str) -> Result<Option<TokenRow>, StoreError> {
        down()
    }
    async fn put_token(&self, _: &TokenRow) -> Result<(), StoreError> {
        down()
    }
    async fn tokens(&self) -> Result<Vec<TokenRow>, StoreError> {
        down()
    }
    async fn revoke_token(&self, _: &str) -> Result<bool, StoreError> {
        down()
    }
    async fn listen_agents(&self) -> Result<tokio::sync::mpsc::Receiver<String>, StoreError> {
        down()
    }
}

#[tokio::test]
async fn renews_and_fences_when_the_store_is_gone() {
    let Ok(dsn) = std::env::var("BASERA_TEST_PG") else {
        return;
    };
    let s = Arc::new(PgStore::connect(&dsn).await.unwrap());
    s.migrate().await.unwrap();
    s.reset_for_tests().await.unwrap();
    let lease = ChunkLease::start(
        s.clone(),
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

/// A store that never answers (a black-holed connection), for renewals only.
#[derive(Debug)]
struct HangingStore;

#[async_trait::async_trait]
impl ClusterStore for HangingStore {
    async fn migrate(&self) -> Result<(), StoreError> {
        down()
    }
    async fn renew_chunk(&self, _: &ChunkRegistration, _: Duration) -> Result<(), StoreError> {
        std::future::pending().await
    }
    async fn chunks(&self) -> Result<Vec<ChunkRow>, StoreError> {
        down()
    }
    async fn agent(&self, _: &str, _: &str) -> Result<Option<AgentRow>, StoreError> {
        down()
    }
    async fn agents(&self, _: &str) -> Result<Vec<AgentRow>, StoreError> {
        down()
    }
    async fn place(&self, _: &NewAgent, _: &str) -> Result<Placed, StoreError> {
        down()
    }
    async fn set_phase(
        &self,
        _: &str,
        _: &str,
        _: &[Phase],
        _: Phase,
        _: bool,
    ) -> Result<Option<AgentRow>, StoreError> {
        down()
    }
    async fn reserve_again(&self, _: &str, _: &str) -> Result<bool, StoreError> {
        down()
    }
    async fn update_spec(
        &self,
        _: &str,
        _: &str,
        _: &serde_json::Value,
        _: Need,
    ) -> Result<(), StoreError> {
        down()
    }
    async fn delete_agent(&self, _: &str, _: &str) -> Result<bool, StoreError> {
        down()
    }
    async fn put_shared(&self, _: &SharedObject) -> Result<(), StoreError> {
        down()
    }
    async fn delete_shared(&self, _: &str, _: &str, _: &str) -> Result<bool, StoreError> {
        down()
    }
    async fn shared(&self) -> Result<Vec<SharedObject>, StoreError> {
        down()
    }
    async fn token(&self, _: &str) -> Result<Option<TokenRow>, StoreError> {
        down()
    }
    async fn put_token(&self, _: &TokenRow) -> Result<(), StoreError> {
        down()
    }
    async fn tokens(&self) -> Result<Vec<TokenRow>, StoreError> {
        down()
    }
    async fn revoke_token(&self, _: &str) -> Result<bool, StoreError> {
        down()
    }
    async fn listen_agents(&self) -> Result<tokio::sync::mpsc::Receiver<String>, StoreError> {
        down()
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
