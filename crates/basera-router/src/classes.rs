//! AgentClasses as creates look them up, kept in memory for a short while instead of read from
//! the store on every create.

use basera_cluster::{SharedObject, StoreError};
use serde_json::Value;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::Instant;

/// How shared AgentClasses are stored.
pub const CLASS_KIND: &str = "basera.dev/v1alpha1/agentclasses";

/// The AgentClasses every router serves, loaded with one store read and kept for `ttl`. Loads are
/// single-flight: creates that arrive while one runs wait for it. A class written through this
/// router invalidates the cache; one written through another router is seen once the cache is
/// older than `ttl`. A class that doesn't exist is cached as missing for as long: creates that
/// name none look up "default", which most clusters don't define.
#[derive(Debug)]
pub struct ClassCache {
    ttl: Duration,
    state: tokio::sync::Mutex<State>,
    /// Loads finished, so a create can tell one ran while it waited.
    loads: AtomicU64,
}

#[derive(Debug, Default)]
struct State {
    loaded: Option<Instant>,
    /// By class name: (tenant, object body).
    by_name: HashMap<String, Vec<(String, Value)>>,
    /// Why the last load failed, until one succeeds.
    failed: Option<StoreError>,
}

impl State {
    /// `tenant`'s class `name`, else another tenant's.
    fn find(&self, tenant: &str, name: &str) -> Option<Value> {
        let found = self.by_name.get(name)?;
        found
            .iter()
            .find(|(t, _)| t == tenant)
            .or_else(|| found.first())
            .map(|(_, body)| body.clone())
    }

    fn fill(&mut self, all: Vec<SharedObject>) {
        self.by_name.clear();
        for o in all.into_iter().filter(|o| o.kind == CLASS_KIND) {
            self.by_name
                .entry(o.name)
                .or_default()
                .push((o.tenant, o.body));
        }
        self.loaded = Some(Instant::now());
    }
}

impl ClassCache {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            state: Default::default(),
            loads: AtomicU64::new(0),
        }
    }

    /// The class `name` for an agent of `tenant`, reading every shared object with `load` when
    /// the cache is stale.
    pub async fn get<F, Fut>(
        &self,
        tenant: &str,
        name: &str,
        load: F,
    ) -> Result<Option<Value>, StoreError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<Vec<SharedObject>, StoreError>>,
    {
        let seen = self.loads.load(Ordering::Acquire);
        let mut s = self.state.lock().await;
        // A load failed while this create waited: fail with it rather than wait out another.
        if self.loads.load(Ordering::Acquire) != seen
            && let Some(e) = &s.failed
        {
            return Err(copy(e));
        }
        if !s.loaded.is_some_and(|at| at.elapsed() < self.ttl) {
            let loaded = load().await;
            self.loads.fetch_add(1, Ordering::Release);
            match loaded {
                Ok(all) => {
                    s.failed = None;
                    s.fill(all);
                }
                Err(e) => {
                    s.failed = Some(copy(&e));
                    return Err(e);
                }
            }
        }
        Ok(s.find(tenant, name))
    }

    /// Every class as (tenant, name, body), loading them when the cache is stale.
    pub async fn all<F, Fut>(&self, load: F) -> Result<Vec<(String, String, Value)>, StoreError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<Vec<SharedObject>, StoreError>>,
    {
        let mut s = self.state.lock().await;
        if !s.loaded.is_some_and(|at| at.elapsed() < self.ttl) {
            let loaded = load().await;
            self.loads.fetch_add(1, Ordering::Release);
            match loaded {
                Ok(all) => {
                    s.failed = None;
                    s.fill(all);
                }
                Err(e) => {
                    s.failed = Some(copy(&e));
                    return Err(e);
                }
            }
        }
        Ok(s.by_name
            .iter()
            .flat_map(|(name, v)| {
                v.iter()
                    .map(move |(tenant, body)| (tenant.clone(), name.clone(), body.clone()))
            })
            .collect())
    }

    /// Drops what the cache holds: a class changed through this router.
    pub async fn invalidate(&self) {
        let mut s = self.state.lock().await;
        s.loaded = None;
    }
}

fn copy(e: &StoreError) -> StoreError {
    match e {
        StoreError::Unavailable(m) => StoreError::Unavailable(m.clone()),
        StoreError::Conflict(m) => StoreError::Conflict(m.clone()),
        StoreError::Other(m) => StoreError::Other(m.clone()),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use serde_json::json;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    fn class(tenant: &str, name: &str, cpu: &str) -> SharedObject {
        SharedObject {
            kind: CLASS_KIND.into(),
            tenant: tenant.into(),
            name: name.into(),
            body: json!({"spec": {"resources": {"cpu": cpu}}}),
            version: 1,
        }
    }

    /// A loader that counts its calls and returns what `store` holds at the time.
    fn loader(
        store: Arc<std::sync::Mutex<Vec<SharedObject>>>,
        loads: Arc<AtomicUsize>,
    ) -> impl Fn() -> std::future::Ready<Result<Vec<SharedObject>, StoreError>> {
        move || {
            loads.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(store.lock().unwrap().clone()))
        }
    }

    fn cpu(v: Option<Value>) -> String {
        v.unwrap()["spec"]["resources"]["cpu"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    #[tokio::test(start_paused = true)]
    async fn creates_share_one_read_until_it_is_stale() {
        let store = Arc::new(std::sync::Mutex::new(vec![class("acme", "py", "1")]));
        let loads = Arc::new(AtomicUsize::new(0));
        let load = loader(store.clone(), loads.clone());
        let c = ClassCache::new(Duration::from_secs(2));
        for _ in 0..50 {
            assert_eq!(cpu(c.get("acme", "py", &load).await.unwrap()), "1");
        }
        assert_eq!(
            loads.load(Ordering::SeqCst),
            1,
            "one read for a burst of creates"
        );

        *store.lock().unwrap() = vec![class("acme", "py", "2")];
        assert_eq!(
            cpu(c.get("acme", "py", &load).await.unwrap()),
            "1",
            "within the ttl"
        );
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(
            cpu(c.get("acme", "py", &load).await.unwrap()),
            "2",
            "stale: read again"
        );
        assert_eq!(loads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_class_this_router_wrote_is_seen_at_once() {
        let store = Arc::new(std::sync::Mutex::new(vec![class("acme", "py", "1")]));
        let loads = Arc::new(AtomicUsize::new(0));
        let load = loader(store.clone(), loads.clone());
        let c = ClassCache::new(Duration::from_secs(60));
        c.get("acme", "py", &load).await.unwrap();
        *store.lock().unwrap() = vec![class("acme", "py", "2")];
        c.invalidate().await;
        assert_eq!(cpu(c.get("acme", "py", &load).await.unwrap()), "2");
    }

    #[tokio::test(start_paused = true)]
    async fn a_missing_class_is_cached_too() {
        // Most creates name no class, and "default" need not exist: those must not read the store.
        let store = Arc::new(std::sync::Mutex::new(vec![class("acme", "py", "1")]));
        let loads = Arc::new(AtomicUsize::new(0));
        let load = loader(store.clone(), loads.clone());
        let c = ClassCache::new(Duration::from_secs(2));
        for _ in 0..50 {
            assert!(c.get("acme", "default", &load).await.unwrap().is_none());
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        // Another router adds it: seen once the cache is stale.
        store.lock().unwrap().push(class("acme", "default", "4"));
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(cpu(c.get("acme", "default", &load).await.unwrap()), "4");
    }

    #[tokio::test(start_paused = true)]
    async fn creates_queued_behind_a_failed_read_fail_with_it() {
        // The store is down and each read waits out the pool: queued creates must not retry in turn.
        let loads = Arc::new(AtomicUsize::new(0));
        let c = Arc::new(ClassCache::new(Duration::from_secs(2)));
        let started = Instant::now();
        let tasks: Vec<_> = (0..10)
            .map(|_| {
                let (c, loads) = (c.clone(), loads.clone());
                tokio::spawn(async move {
                    c.get("acme", "py", || {
                        loads.fetch_add(1, Ordering::SeqCst);
                        async {
                            tokio::time::sleep(Duration::from_secs(5)).await;
                            Err::<Vec<SharedObject>, _>(StoreError::Unavailable("down".into()))
                        }
                    })
                    .await
                })
            })
            .collect();
        for t in tasks {
            assert!(t.await.unwrap().is_err());
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        assert!(started.elapsed() < Duration::from_secs(6));

        // The next create after it tries again.
        let store = Arc::new(std::sync::Mutex::new(vec![class("acme", "py", "1")]));
        let load = loader(store, loads.clone());
        assert_eq!(cpu(c.get("acme", "py", &load).await.unwrap()), "1");
    }

    #[tokio::test(start_paused = true)]
    async fn the_callers_tenant_comes_first() {
        let store = Arc::new(std::sync::Mutex::new(vec![
            class("platform", "py", "1"),
            class("acme", "py", "2"),
        ]));
        let load = loader(store, Arc::new(AtomicUsize::new(0)));
        let c = ClassCache::new(Duration::from_secs(60));
        assert_eq!(cpu(c.get("acme", "py", &load).await.unwrap()), "2");
        assert_eq!(
            cpu(c.get("other", "py", &load).await.unwrap()),
            "1",
            "else any tenant's"
        );
    }
}
