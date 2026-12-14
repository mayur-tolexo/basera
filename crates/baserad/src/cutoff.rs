//! What a chunk does when it can't renew its lease for nearly as long as the cluster waits
//! before waking its agents elsewhere (RFC-0009): it suspends every agent that might wake
//! elsewhere, so two copies never run, and starts those still assigned to it again on its first
//! renewal back. Only an agent the last renewal said has no durable copy, and that recorded none
//! since, keeps running: it can't move, it fails in place.

use basera_cluster::Assignment;
use basera_server::agents::AgentManager;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use tokio::task::JoinHandle;

/// The agents a cut-off stops and starts.
#[async_trait::async_trait]
pub trait Pausable: Send + Sync + std::fmt::Debug {
    /// Suspends every running agent but those in `keep`; returns those it suspended, as
    /// (tenant, name).
    async fn suspend_except(
        &self,
        reason: &str,
        keep: &[(String, String)],
    ) -> Vec<(String, String)>;
    async fn resume_local(&self, tenant: &str, name: &str);
}

#[async_trait::async_trait]
impl Pausable for AgentManager {
    async fn suspend_except(
        &self,
        reason: &str,
        keep: &[(String, String)],
    ) -> Vec<(String, String)> {
        AgentManager::suspend_except(self, reason, keep).await
    }
    async fn resume_local(&self, tenant: &str, name: &str) {
        AgentManager::resume_local(self, tenant, name).await
    }
}

type Stopped = Vec<(String, String)>;

#[derive(Debug, Clone)]
pub struct CutOff(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    agents: Arc<dyn Pausable>,
    /// Agents the last renewal said have no durable copy, less those that recorded one since.
    /// Any other agent, one placed here after that renewal included, may run elsewhere.
    no_copy: Mutex<HashSet<(String, String)>>,
    /// The suspend under way or done, which a return waits for before it starts anything.
    suspending: Mutex<Option<JoinHandle<Stopped>>>,
}

impl CutOff {
    pub fn new(agents: Arc<dyn Pausable>) -> Self {
        Self(Arc::new(Inner {
            agents,
            no_copy: Mutex::default(),
            suspending: Mutex::default(),
        }))
    }

    /// What a renewal said this chunk holds.
    pub fn assigned(&self, assigned: &[Assignment]) {
        if let Ok(mut n) = self.0.no_copy.lock() {
            *n = assigned
                .iter()
                .filter(|a| !a.durable)
                .map(|a| (a.tenant.clone(), a.name.clone()))
                .collect();
        }
    }

    /// A snapshot or backup of agent `name` was recorded: it has a durable copy now.
    pub fn recorded(&self, tenant: &str, name: &str) {
        if let Ok(mut n) = self.0.no_copy.lock() {
            n.remove(&(tenant.to_owned(), name.to_owned()));
        }
    }

    /// The lease gave up: suspends every agent that might wake elsewhere, in the background.
    pub fn cut_off(&self) {
        let agents = self.0.agents.clone();
        let keep: Stopped = self
            .0
            .no_copy
            .lock()
            .map(|n| n.iter().cloned().collect())
            .unwrap_or_default();
        let task = tokio::spawn(async move {
            let done = agents
                .suspend_except("cut off from the cluster", &keep)
                .await;
            tracing::warn!(
                agents = done.len(),
                "suspended the agents the cluster may run elsewhere soon"
            );
            done
        });
        if let Ok(mut s) = self.0.suspending.lock() {
            *s = Some(task);
        }
    }

    /// The first renewal back: once the suspend has finished, starts the agents it stopped that
    /// `assigned` still gives this chunk.
    pub fn back(&self, assigned: Vec<Assignment>) -> JoinHandle<()> {
        let task = self.0.suspending.lock().ok().and_then(|mut s| s.take());
        let agents = self.0.agents.clone();
        tokio::spawn(async move {
            let Some(task) = task else { return };
            let stopped = task.await.unwrap_or_default();
            for (tenant, name) in stopped {
                if assigned
                    .iter()
                    .any(|a| a.tenant == tenant && a.name == name)
                {
                    agents.resume_local(&tenant, &name).await;
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// Runs `kept`, `moved`, `bare`, `late` and `saved`.
    #[derive(Debug, Default)]
    struct Fake {
        resumed: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl Pausable for Fake {
        async fn suspend_except(
            &self,
            _: &str,
            keep: &[(String, String)],
        ) -> Vec<(String, String)> {
            // Checkpoints take a while: a renewal can come back meanwhile.
            tokio::time::sleep(Duration::from_millis(200)).await;
            ["kept", "moved", "bare", "late", "saved"]
                .iter()
                .map(|n| ("t".to_string(), n.to_string()))
                .filter(|a| !keep.contains(a))
                .collect()
        }
        async fn resume_local(&self, _: &str, name: &str) {
            self.resumed.lock().unwrap().push(name.into());
        }
    }

    fn assigned(name: &str, durable: bool) -> Assignment {
        Assignment {
            tenant: "t".into(),
            name: name.into(),
            uid: format!("u-{name}"),
            epoch: 1,
            durable,
        }
    }

    #[tokio::test]
    async fn a_cut_off_stops_all_that_might_move_and_back_starts_them_once_the_suspend_is_done() {
        let fake = Arc::new(Fake::default());
        let c = CutOff::new(fake.clone());
        // `bare` has no copy elsewhere: it fails in place, never runs twice. `late` was placed
        // here after the last renewal, and `saved` recorded a copy since: both might move.
        c.assigned(&[
            assigned("kept", true),
            assigned("moved", true),
            assigned("bare", false),
            assigned("saved", false),
        ]);
        c.recorded("t", "saved");
        c.cut_off();
        c.back(vec![
            assigned("kept", true),
            assigned("bare", false),
            assigned("late", true),
            assigned("saved", true),
        ])
        .await
        .unwrap();
        assert_eq!(
            *fake.resumed.lock().unwrap(),
            ["kept", "late", "saved"],
            "what it stopped and still holds; `bare` was never stopped, `moved` is gone"
        );
        // A later renewal starts nothing more.
        c.back(vec![assigned("kept", true)]).await.unwrap();
        assert_eq!(fake.resumed.lock().unwrap().len(), 3);
    }
}
