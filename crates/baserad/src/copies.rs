//! A chunk's local copies of agents the cluster no longer assigns to it (RFC-0009). Each is
//! kept, deleted, or uploaded as a named snapshot and then deleted, as its router decides; a
//! router that can't say (one older than RFC-0009) keeps them all. Every report lists all of
//! them, so an agent waiting for a copy the chunk no longer has stops waiting.

use basera_cluster::{Assignment, LocalCopy, RescueClaim, RouterClient, StoreError, Verdict};
use basera_server::agents::{AgentManager, Unassigned};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// A copy younger than this is left alone: a create's cluster row exists before its copy here.
const GRACE: Duration = Duration::from_secs(10);
/// How often the router hears the full list without a new copy in it, and how long a failed
/// rescue waits for another try; renewals come every 2 s.
const ASK_AGAIN: Duration = Duration::from_secs(60);

type Key = (String, String, String);

/// What the router decides about copies.
#[async_trait::async_trait]
pub trait Judge: Send + Sync + std::fmt::Debug {
    /// `copies` is every unassigned copy the chunk holds.
    async fn verdicts(&self, chunk: &str, copies: &[LocalCopy])
    -> Result<Vec<Verdict>, StoreError>;
    async fn rescue(
        &self,
        chunk: &str,
        copy: &LocalCopy,
    ) -> Result<Option<RescueClaim>, StoreError>;
    async fn rescued(
        &self,
        chunk: &str,
        copy: &LocalCopy,
        claim: &RescueClaim,
        out: &Value,
    ) -> Result<bool, StoreError>;
}

#[async_trait::async_trait]
impl Judge for RouterClient {
    async fn verdicts(
        &self,
        chunk: &str,
        copies: &[LocalCopy],
    ) -> Result<Vec<Verdict>, StoreError> {
        RouterClient::verdicts(self, chunk, copies).await
    }
    async fn rescue(
        &self,
        chunk: &str,
        copy: &LocalCopy,
    ) -> Result<Option<RescueClaim>, StoreError> {
        RouterClient::rescue(self, chunk, copy).await
    }
    async fn rescued(
        &self,
        chunk: &str,
        copy: &LocalCopy,
        claim: &RescueClaim,
        out: &Value,
    ) -> Result<bool, StoreError> {
        let size = out["size"].as_i64().unwrap_or_default();
        let memory = out["memory"].as_bool().unwrap_or_default();
        let sealed = out["sealed"].as_bool().unwrap_or_default();
        RouterClient::rescued(self, chunk, copy, claim, size, memory, sealed).await
    }
}

/// The copies this chunk holds.
#[async_trait::async_trait]
pub trait Holder: Send + Sync + std::fmt::Debug {
    /// `None` when they can't be listed.
    async fn unassigned(&self, assigned: &[(String, String, String)]) -> Option<Vec<LocalCopy>>;
    /// Deletes `copy` if it is still that copy (uid and epoch).
    async fn drop_copy(&self, copy: &LocalCopy) -> bool;
    /// Uploads `copy` to `url`; what the router records.
    async fn upload_copy(
        &self,
        copy: &LocalCopy,
        url: &str,
        grant: Option<&str>,
    ) -> Result<Value, String>;
}

fn unassigned(c: &LocalCopy) -> Unassigned {
    Unassigned {
        tenant: c.tenant.clone(),
        name: c.name.clone(),
        uid: c.uid.clone(),
        epoch: c.epoch,
    }
}

#[async_trait::async_trait]
impl Holder for AgentManager {
    async fn unassigned(&self, assigned: &[(String, String, String)]) -> Option<Vec<LocalCopy>> {
        let copies = AgentManager::unassigned(self, assigned, GRACE).await?;
        Some(
            copies
                .into_iter()
                .map(|u| LocalCopy {
                    tenant: u.tenant,
                    name: u.name,
                    uid: u.uid,
                    epoch: u.epoch,
                })
                .collect(),
        )
    }
    async fn drop_copy(&self, copy: &LocalCopy) -> bool {
        self.drop_local(&unassigned(copy)).await
    }
    async fn upload_copy(
        &self,
        copy: &LocalCopy,
        url: &str,
        grant: Option<&str>,
    ) -> Result<Value, String> {
        self.rescue_to(&unassigned(copy), url, grant)
            .await
            .map_err(|e| e.1.message)
    }
}

#[derive(Debug, Clone)]
pub struct Copies(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    judge: Arc<dyn Judge>,
    chunk: String,
    holder: Arc<dyn Holder>,
    /// The copies the router last heard about, and when.
    reported: Mutex<(HashSet<Key>, Option<Instant>)>,
    /// Copies whose rescue failed, and when to try again.
    retry: Mutex<HashMap<Key, Instant>>,
    /// One round at a time: a rescue can outlast many renewals.
    busy: tokio::sync::Mutex<()>,
}

fn key(c: &LocalCopy) -> Key {
    (c.tenant.clone(), c.name.clone(), c.uid.clone())
}

impl Copies {
    pub fn new(router: RouterClient, chunk: String, agents: Arc<AgentManager>) -> Self {
        Self::with(Arc::new(router), chunk, agents)
    }

    pub fn with(judge: Arc<dyn Judge>, chunk: String, holder: Arc<dyn Holder>) -> Self {
        Self(Arc::new(Inner {
            judge,
            chunk,
            holder,
            reported: Mutex::default(),
            retry: Mutex::default(),
            busy: tokio::sync::Mutex::new(()),
        }))
    }

    /// Settles every local copy the cluster's latest `assigned` list leaves out.
    pub async fn settle(&self, assigned: Vec<Assignment>) {
        let Ok(_one) = self.0.busy.try_lock() else {
            return;
        };
        let pairs: Vec<(String, String, String)> = assigned
            .into_iter()
            .map(|a| (a.tenant, a.name, a.uid))
            .collect();
        let Some(copies) = self.0.holder.unassigned(&pairs).await else {
            return;
        };
        let now = Instant::now();
        let keys: HashSet<Key> = copies.iter().map(key).collect();
        let retry_due = self.0.retry.lock().is_ok_and(|mut r| {
            r.retain(|k, _| keys.contains(k));
            r.values().any(|t| *t <= now)
        });
        let due = self.0.reported.lock().is_ok_and(|mut reported| {
            let due = retry_due
                || reported.1.is_none_or(|t| now - t >= ASK_AGAIN)
                || !keys.is_subset(&reported.0);
            if due {
                *reported = (keys, Some(now));
            }
            due
        });
        if !due {
            return;
        }
        let verdicts = match self.0.judge.verdicts(&self.0.chunk, &copies).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(error = %e, copies = copies.len(), "can't settle copies the cluster moved: keeping them");
                return;
            }
        };
        // Drops first, while the verdicts are fresh: a rescue can take minutes.
        let judged: Vec<(&LocalCopy, Verdict)> = copies.iter().zip(verdicts).collect();
        for (c, _) in judged.iter().filter(|(_, v)| *v == Verdict::Drop) {
            if self.0.holder.drop_copy(c).await {
                tracing::info!(agent = %c.name, tenant = %c.tenant, "dropped a copy of an agent the cluster deleted or moved on from");
            }
        }
        for (c, _) in judged.iter().filter(|(_, v)| *v == Verdict::Rescue) {
            let waiting = self
                .0
                .retry
                .lock()
                .is_ok_and(|r| r.get(&key(c)).is_some_and(|t| *t > now));
            if !waiting
                && !self.rescue(c).await
                && let Ok(mut r) = self.0.retry.lock()
            {
                r.insert(key(c), Instant::now() + ASK_AGAIN);
            }
        }
    }

    /// Uploads copy `c` as a named snapshot of its agent and then deletes it; false when it was
    /// kept for a later try.
    async fn rescue(&self, c: &LocalCopy) -> bool {
        let claim = match self.0.judge.rescue(&self.0.chunk, c).await {
            Ok(Some(claim)) => claim,
            // No longer wanted: the next round's verdict says what to do with it.
            Ok(None) => return true,
            Err(e) => {
                tracing::warn!(agent = %c.name, error = %e, "can't rescue a newer copy yet: keeping it");
                return false;
            }
        };
        let out = match self
            .0
            .holder
            .upload_copy(c, &claim.url, claim.multipart.as_deref())
            .await
        {
            Ok(out) => out,
            Err(e) => {
                tracing::warn!(agent = %c.name, error = %e, "could not upload a newer copy: keeping it");
                return false;
            }
        };
        match self.0.judge.rescued(&self.0.chunk, c, &claim, &out).await {
            Ok(true) => {
                tracing::warn!(agent = %c.name, tenant = %c.tenant, snapshot = %claim.snapshot, "kept a copy newer than the backup the agent woke from, as a named snapshot");
                self.0.holder.drop_copy(c).await;
                true
            }
            Ok(false) => true,
            Err(e) => {
                tracing::warn!(agent = %c.name, error = %e, "could not record a rescued copy: keeping it");
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn copy(name: &str) -> LocalCopy {
        LocalCopy {
            tenant: "t".into(),
            name: name.into(),
            uid: format!("u-{name}"),
            epoch: 1,
        }
    }

    /// Answers from a script, and records what it was asked.
    #[derive(Debug, Default)]
    struct FakeJudge {
        verdicts: Mutex<Option<Result<Vec<Verdict>, String>>>,
        asked: Mutex<Vec<Vec<String>>>,
        claim_fails: std::sync::atomic::AtomicBool,
        rescued: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl Judge for FakeJudge {
        async fn verdicts(
            &self,
            _: &str,
            copies: &[LocalCopy],
        ) -> Result<Vec<Verdict>, StoreError> {
            self.asked
                .lock()
                .unwrap()
                .push(copies.iter().map(|c| c.name.clone()).collect());
            match self.verdicts.lock().unwrap().clone() {
                Some(Ok(v)) => Ok(v),
                Some(Err(e)) => Err(StoreError::Other(e)),
                None => Ok(vec![Verdict::Keep; copies.len()]),
            }
        }
        async fn rescue(&self, _: &str, c: &LocalCopy) -> Result<Option<RescueClaim>, StoreError> {
            if self.claim_fails.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(StoreError::Unavailable("down".into()));
            }
            Ok(Some(RescueClaim {
                url: format!("http://store/{}", c.name),
                snapshot: "rescued-1".into(),
                claim: "k".into(),
                multipart: None,
            }))
        }
        async fn rescued(
            &self,
            _: &str,
            c: &LocalCopy,
            _: &RescueClaim,
            _: &Value,
        ) -> Result<bool, StoreError> {
            self.rescued.lock().unwrap().push(c.name.clone());
            Ok(true)
        }
    }

    /// Holds copies; logs drops and uploads in order.
    #[derive(Debug, Default)]
    struct FakeHolder {
        copies: Mutex<Vec<LocalCopy>>,
        log: Mutex<Vec<String>>,
        unreadable: std::sync::atomic::AtomicBool,
    }

    #[async_trait::async_trait]
    impl Holder for FakeHolder {
        async fn unassigned(&self, _: &[(String, String, String)]) -> Option<Vec<LocalCopy>> {
            if self.unreadable.load(std::sync::atomic::Ordering::SeqCst) {
                return None;
            }
            Some(self.copies.lock().unwrap().clone())
        }
        async fn drop_copy(&self, c: &LocalCopy) -> bool {
            self.log.lock().unwrap().push(format!("drop {}", c.name));
            self.copies.lock().unwrap().retain(|x| x.name != c.name);
            true
        }
        async fn upload_copy(
            &self,
            c: &LocalCopy,
            _: &str,
            _: Option<&str>,
        ) -> Result<Value, String> {
            self.log.lock().unwrap().push(format!("upload {}", c.name));
            Ok(serde_json::json!({"size": 1}))
        }
    }

    fn setup(names: &[&str]) -> (Arc<FakeJudge>, Arc<FakeHolder>, Copies) {
        let judge = Arc::new(FakeJudge::default());
        let holder = Arc::new(FakeHolder::default());
        *holder.copies.lock().unwrap() = names.iter().map(|n| copy(n)).collect();
        let c = Copies::with(judge.clone(), "c1".into(), holder.clone());
        (judge, holder, c)
    }

    #[tokio::test]
    async fn drops_come_before_rescues_and_a_rescued_copy_goes_after_its_upload() {
        let (judge, holder, copies) = setup(&["a", "x"]);
        *judge.verdicts.lock().unwrap() = Some(Ok(vec![Verdict::Rescue, Verdict::Drop]));
        copies.settle(vec![]).await;
        assert_eq!(
            *holder.log.lock().unwrap(),
            ["drop x", "upload a", "drop a"],
            "a stale drop never waits behind a long rescue"
        );
        assert_eq!(*judge.rescued.lock().unwrap(), ["a"]);
    }

    #[tokio::test]
    async fn every_report_lists_all_copies_and_comes_again_only_later_or_for_a_new_one() {
        let (judge, holder, copies) = setup(&["k"]);
        copies.settle(vec![]).await;
        copies.settle(vec![]).await;
        assert_eq!(*judge.asked.lock().unwrap(), [vec!["k".to_string()]]);
        holder.copies.lock().unwrap().push(copy("n"));
        copies.settle(vec![]).await;
        assert_eq!(
            judge.asked.lock().unwrap()[1],
            ["k", "n"],
            "a new copy: the whole list again, not just it"
        );
        assert!(holder.log.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_chunk_with_no_copies_still_says_so_and_one_that_cant_list_them_says_nothing() {
        let (judge, holder, copies) = setup(&[]);
        copies.settle(vec![]).await;
        assert_eq!(*judge.asked.lock().unwrap(), [Vec::<String>::new()]);
        let (judge, holder2, copies) = setup(&["a"]);
        holder2
            .unreadable
            .store(true, std::sync::atomic::Ordering::SeqCst);
        copies.settle(vec![]).await;
        assert!(judge.asked.lock().unwrap().is_empty());
        assert!(holder.log.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_queued_rescue_stays_in_every_report_while_another_uploads() {
        let (judge, holder, copies) = setup(&["a", "b"]);
        *judge.verdicts.lock().unwrap() = Some(Ok(vec![Verdict::Rescue, Verdict::Rescue]));
        judge
            .claim_fails
            .store(true, std::sync::atomic::Ordering::SeqCst);
        copies.settle(vec![]).await;
        assert_eq!(judge.asked.lock().unwrap()[0], ["a", "b"]);
        assert_eq!(holder.copies.lock().unwrap().len(), 2, "both kept");
        judge
            .claim_fails
            .store(false, std::sync::atomic::Ordering::SeqCst);
        copies.settle(vec![]).await;
        assert_eq!(
            judge.asked.lock().unwrap().len(),
            1,
            "a failed rescue waits before it is tried again"
        );
    }

    #[tokio::test]
    async fn without_an_answer_or_a_claim_everything_stays() {
        let (judge, holder, copies) = setup(&["a", "b"]);
        *judge.verdicts.lock().unwrap() = Some(Err("404 not_found".into()));
        copies.settle(vec![]).await;
        assert!(holder.log.lock().unwrap().is_empty(), "an older router");
        let (judge, holder, copies) = setup(&["a"]);
        *judge.verdicts.lock().unwrap() = Some(Ok(vec![Verdict::Rescue]));
        judge
            .claim_fails
            .store(true, std::sync::atomic::Ordering::SeqCst);
        copies.settle(vec![]).await;
        assert!(
            holder.log.lock().unwrap().is_empty(),
            "no claim, no upload, no drop"
        );
        assert_eq!(holder.copies.lock().unwrap().len(), 1);
    }
}
