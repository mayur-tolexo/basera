//! An agent's interpreter contexts (RFC-0006), shared by both runtimes: each context has its own
//! lock, so contexts run side by side, its own working directory, last memory figure and
//! generation.

use basera_platform::{InterpreterContext, MAX_CONTEXTS, PlatformError};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// No kernel running, in [`Context::kernel_id`] and [`Context::memory`].
const NONE: u64 = u64::MAX;

/// What a checkpoint keeps of a context besides its kernel.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Saved {
    pub cwd: PathBuf,
    /// Unix milliseconds when the context was made.
    pub epoch: u64,
    /// Interpreters it has lost.
    pub losses: u64,
}

/// One context: its kernel `K`, started on its first cell, behind the context's own lock.
pub struct Context<K> {
    pub slot: Arc<tokio::sync::Mutex<Option<K>>>,
    /// The running kernel's control id, readable without the lock, so a busy context can be
    /// ended.
    kernel_id: AtomicU64,
    pub cwd: PathBuf,
    memory: AtomicU64,
    epoch: u64,
    losses: AtomicU64,
}

impl<K> std::fmt::Debug for Context<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Context")
            .field("cwd", &self.cwd)
            .field("kernel_id", &self.kernel_id)
            .finish_non_exhaustive()
    }
}

impl<K> Context<K> {
    fn new(saved: Saved, kernel: Option<K>) -> Self {
        Self {
            slot: Arc::new(tokio::sync::Mutex::new(kernel)),
            kernel_id: AtomicU64::new(NONE),
            cwd: saved.cwd,
            memory: AtomicU64::new(NONE),
            epoch: saved.epoch,
            losses: AtomicU64::new(saved.losses),
        }
    }

    pub fn started(&self, id: u64) {
        self.kernel_id.store(id, Ordering::SeqCst);
    }

    /// The running kernel's id, now forgotten with its state, if there was one.
    pub fn lose_kernel(&self) -> Option<u64> {
        let id = Some(self.kernel_id.swap(NONE, Ordering::SeqCst)).filter(|id| *id != NONE);
        if id.is_some() {
            self.losses.fetch_add(1, Ordering::SeqCst);
        }
        id
    }

    /// `<epoch>.<losses>`: changes whenever the context loses its state, including when it is
    /// made again after the agent restarts.
    pub fn generation(&self) -> String {
        format!("{}.{}", self.epoch, self.losses.load(Ordering::SeqCst))
    }

    fn saved(&self) -> Saved {
        Saved {
            cwd: self.cwd.clone(),
            epoch: self.epoch,
            losses: self.losses.load(Ordering::SeqCst),
        }
    }

    pub fn ran(&self, memory: Option<u64>) {
        self.memory.store(memory.unwrap_or(NONE), Ordering::SeqCst);
    }

    fn info(&self, id: &str) -> InterpreterContext {
        let m = self.memory.load(Ordering::SeqCst);
        InterpreterContext {
            id: id.to_owned(),
            busy: self.slot.try_lock().is_err(),
            cwd: self.cwd.clone(),
            memory_bytes: (m != NONE).then_some(m),
            generation: self.generation(),
        }
    }
}

type Map<K> = HashMap<String, Arc<Context<K>>>;

/// A runtime's contexts for one agent.
pub struct Contexts<K>(Arc<tokio::sync::Mutex<Map<K>>>);

/// Every context held still until dropped: no cell running, none starting, none made.
pub struct Quiet<K> {
    map: tokio::sync::OwnedMutexGuard<Map<K>>,
    _slots: Vec<tokio::sync::OwnedMutexGuard<Option<K>>>,
}

impl<K> std::fmt::Debug for Quiet<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Quiet")
    }
}

impl<K> Quiet<K> {
    /// Each context's name, kernel id (if running) and the rest of what a checkpoint keeps.
    pub fn snapshot(&self) -> Vec<(String, Option<u64>, Saved)> {
        self.map
            .iter()
            .map(|(id, c)| {
                let k = c.kernel_id.load(Ordering::SeqCst);
                (id.clone(), (k != NONE).then_some(k), c.saved())
            })
            .collect()
    }
}

impl<K> std::fmt::Debug for Contexts<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Contexts")
    }
}

impl<K> Default for Contexts<K> {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::Mutex::new(HashMap::new())))
    }
}

impl<K> Contexts<K> {
    /// The context `name`, made in the workspace if it doesn't exist and the cap allows.
    pub async fn get(&self, name: &str) -> Result<Arc<Context<K>>, PlatformError> {
        let mut map = self.0.lock().await;
        if let Some(c) = map.get(name) {
            return Ok(c.clone());
        }
        Self::add(&mut map, name, PathBuf::from("/workspace"))
    }

    /// Makes `name`, starting in `cwd`; `Exists` if it does.
    pub async fn create(&self, name: &str, cwd: PathBuf) -> Result<(), PlatformError> {
        let mut map = self.0.lock().await;
        if map.contains_key(name) {
            return Err(PlatformError::Exists(format!(
                "interpreter context {name:?} exists"
            )));
        }
        Self::add(&mut map, name, cwd).map(|_| ())
    }

    fn add(map: &mut Map<K>, name: &str, cwd: PathBuf) -> Result<Arc<Context<K>>, PlatformError> {
        if map.len() >= MAX_CONTEXTS {
            return Err(PlatformError::Exhausted(format!(
                "an agent has at most {MAX_CONTEXTS} interpreter contexts; delete one first"
            )));
        }
        let saved = Saved {
            cwd,
            epoch: now_ms(),
            losses: 0,
        };
        let c = Arc::new(Context::new(saved, None));
        map.insert(name.to_owned(), c.clone());
        Ok(c)
    }

    pub async fn find(&self, name: &str) -> Option<Arc<Context<K>>> {
        self.0.lock().await.get(name).cloned()
    }

    pub async fn remove(&self, name: &str) {
        self.0.lock().await.remove(name);
    }

    pub async fn list(&self) -> Vec<InterpreterContext> {
        let mut out: Vec<InterpreterContext> = self
            .0
            .lock()
            .await
            .iter()
            .map(|(id, c)| c.info(id))
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Waits for every running cell to end, then holds all contexts still, so a checkpoint
    /// never catches an interpreter mid-cell.
    pub async fn quiesce(&self) -> Quiet<K> {
        let map = self.0.clone().lock_owned().await;
        let mut slots = Vec::with_capacity(map.len());
        for c in map.values() {
            slots.push(c.slot.clone().lock_owned().await);
        }
        Quiet { map, _slots: slots }
    }

    /// Puts back a context after a restore, with its kernel `(id, K)` if that runs on.
    pub async fn restore(&self, name: String, saved: Saved, kernel: Option<(u64, K)>) {
        let id = kernel.as_ref().map(|(id, _)| *id);
        let c = Context::new(saved, kernel.map(|(_, k)| k));
        if let Some(id) = id {
            c.started(id);
        }
        self.0.lock().await.insert(name, Arc::new(c));
    }

    pub async fn clear(&self) {
        self.0.lock().await.clear();
    }
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// The working directory for a new context: inside the workspace, as commands' are.
pub fn context_cwd(cwd: Option<&Path>) -> Result<PathBuf, PlatformError> {
    crate::light::resolve_cwd(cwd)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[tokio::test]
    async fn contexts_are_capped_named_once_and_listed() {
        let c: Contexts<()> = Contexts::default();
        c.create("nb", PathBuf::from("/workspace/sub"))
            .await
            .unwrap();
        assert!(matches!(
            c.create("nb", PathBuf::from("/workspace")).await,
            Err(PlatformError::Exists(_))
        ));
        for i in 0..MAX_CONTEXTS - 1 {
            c.get(&format!("c{i}")).await.unwrap();
        }
        assert!(matches!(
            c.get("more").await,
            Err(PlatformError::Exhausted(_))
        ));
        assert!(
            c.get("nb").await.is_ok(),
            "an existing one is still found at the cap"
        );
        let nb = c.find("nb").await.unwrap();
        nb.ran(Some(42));
        let list = c.list().await;
        let info = list.iter().find(|i| i.id == "nb").unwrap();
        assert_eq!((info.memory_bytes, info.busy), (Some(42), false));
        assert_eq!(info.cwd, Path::new("/workspace/sub"));
        let _held = nb.slot.lock().await;
        assert!(c.list().await.iter().find(|i| i.id == "nb").unwrap().busy);
    }

    #[tokio::test]
    async fn quiesce_waits_for_running_cells_and_holds_new_ones() {
        let c: Arc<Contexts<()>> = Arc::new(Contexts::default());
        let ctx = c.get("default").await.unwrap();
        let cell = ctx.slot.clone().lock_owned().await;
        let quiet = tokio::spawn({
            let c = c.clone();
            async move { c.quiesce().await.snapshot().len() }
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!quiet.is_finished(), "waits for the running cell");
        drop(cell);
        assert_eq!(quiet.await.unwrap(), 1);
        let held = c.quiesce().await;
        let made = tokio::spawn({
            let c = c.clone();
            async move { c.get("new").await.is_ok() }
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!made.is_finished(), "no context is made meanwhile");
        drop(held);
        assert!(made.await.unwrap());
    }

    #[tokio::test]
    async fn the_generation_changes_only_when_state_is_lost_and_survives_a_snapshot() {
        let c: Contexts<()> = Contexts::default();
        let ctx = c.get("default").await.unwrap();
        let first = ctx.generation();
        assert_eq!(ctx.lose_kernel(), None);
        assert_eq!(ctx.generation(), first, "nothing to lose without a kernel");
        ctx.started(7);
        assert_eq!(ctx.lose_kernel(), Some(7));
        assert_eq!(ctx.lose_kernel(), None, "lost once");
        let second = ctx.generation();
        assert_ne!(second, first);
        ctx.started(8);
        let (name, kernel, saved) = c.quiesce().await.snapshot().pop().unwrap();
        assert_eq!(kernel, Some(8));
        let back: Contexts<()> = Contexts::default();
        back.restore(name, saved, Some((8, ()))).await;
        assert_eq!(back.list().await[0].generation, second);
        c.clear().await;
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let again = c.get("default").await.unwrap().generation();
        assert_ne!(again, first, "made again after a restart");
    }
}
