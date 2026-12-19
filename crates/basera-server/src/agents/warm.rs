//! Warm pools (RFC-0005): sandboxes of an AgentClass booted ahead of time, so creating an agent
//! of that class claims a running one instead of booting it.
//!
//! A slot is planned and booted exactly as an agent's sandbox would be, under a uid chosen for
//! it. Creating an eligible agent gives the agent that uid (`promise`), so every path keyed by
//! the uid (workspace, egress and ports sockets, the runtime's own state) is already the agent's;
//! its start then takes the slot (`take`) instead of booting.

use super::{AgentManager, ApiErr, DeviceHold, Live, Reservation, START_TIMEOUT, egress};
use basera_api::{AgentClassSpec, AgentSpec, Resources};
use basera_platform::{AgentRef, Isolator, ResourceLimits, SandboxSpec, WorkerId};
use basera_policy::{Layer, Layers};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// A sandbox's plan: what `plan_sandbox` worked out before it boots.
pub(super) struct Planned {
    pub layers: Layers,
    pub effective: Layer,
    pub resources: ResourceLimits,
    pub reservation: Reservation,
    pub devices: DeviceHold,
    pub idle: Duration,
    pub suspend_after: Duration,
    pub restart: basera_api::RestartPolicy,
    pub image_status: Option<String>,
    pub base_env: Vec<String>,
    pub gateway_env: Vec<String>,
    pub gateway: Option<egress::Gateway>,
    pub grants: egress::Grants,
    pub workspace: PathBuf,
    pub applied: Resources,
    pub sandbox: SandboxSpec,
    pub agent_ref: AgentRef,
    /// The agent the egress gateway's decisions are journalled as; a slot learns it on claim.
    pub journal_name: Arc<Mutex<String>>,
}

/// A booted, unclaimed sandbox of one tenant's class.
pub(super) struct Slot {
    pub tenant: String,
    pub class: String,
    pub uid: String,
    pub runtime: Arc<dyn Isolator>,
    pub worker: WorkerId,
    pub plan: Planned,
    pub can_freeze: bool,
}

/// The slots of every pool on this daemon.
#[derive(Default)]
pub(super) struct Pools {
    /// Unclaimed slots by (tenant, class).
    free: Mutex<HashMap<(String, String), Vec<Slot>>>,
    /// Slots given to an agent being created, by uid, until its start takes them.
    promised: Mutex<HashMap<String, Slot>>,
    /// Slots booting now, by (tenant, class).
    booting: Mutex<HashMap<(String, String), usize>>,
    /// Wakes the refill loop as soon as a slot is promised, instead of at its next tick.
    pub wake: tokio::sync::Notify,
    /// Wakes starts waiting for a booting slot to give up its room.
    booted: tokio::sync::Notify,
    /// When a slot was last promised: refills wait for a burst to pause.
    last_promise: Mutex<Option<tokio::time::Instant>>,
    /// Every slot's uid from its boot until it is claimed or stopped: its files are in use
    /// though no agent has the uid yet.
    held: Mutex<std::collections::HashSet<String>>,
}

impl Pools {
    /// A free slot's uid for a new agent of (tenant, class), set aside for it.
    pub fn promise(&self, tenant: &str, class: &str) -> Option<String> {
        let slot = self
            .free
            .lock()
            .ok()?
            .get_mut(&(tenant.to_owned(), class.to_owned()))?
            .pop()?;
        let uid = slot.uid.clone();
        self.promised.lock().ok()?.insert(uid.clone(), slot);
        if let Ok(mut t) = self.last_promise.lock() {
            *t = Some(tokio::time::Instant::now());
        }
        self.wake.notify_one();
        Some(uid)
    }

    /// How long until no slot has been promised for `quiet`; `None` once that is so.
    pub fn calm_in(&self, quiet: Duration) -> Option<Duration> {
        let last = (*self.last_promise.lock().ok()?)?;
        quiet.checked_sub(last.elapsed()).filter(|d| !d.is_zero())
    }

    /// Whether `uid` is a slot's, booting, free or promised.
    pub fn holds(&self, uid: &str) -> bool {
        self.held.lock().is_ok_and(|h| h.contains(uid))
    }

    fn hold(&self, uid: &str, held: bool) {
        if let Ok(mut h) = self.held.lock() {
            if held {
                h.insert(uid.to_owned());
            } else {
                h.remove(uid);
            }
        }
    }

    /// Gives back a promised slot whose agent was not created after all.
    pub fn unpromise(&self, uid: &str) {
        let Some(slot) = self.promised.lock().ok().and_then(|mut p| p.remove(uid)) else {
            return;
        };
        if let Ok(mut f) = self.free.lock() {
            f.entry((slot.tenant.clone(), slot.class.clone()))
                .or_default()
                .push(slot);
        }
    }

    /// The slot promised to `uid`, for its start to claim.
    pub fn take(&self, uid: &str) -> Option<Slot> {
        self.promised.lock().ok()?.remove(uid)
    }

    /// Free plus booting slots of (tenant, class).
    fn count(&self, key: &(String, String)) -> usize {
        let free = self
            .free
            .lock()
            .map(|f| f.get(key).map_or(0, Vec::len))
            .unwrap_or(0);
        let booting = self
            .booting
            .lock()
            .map(|b| b.get(key).copied().unwrap_or(0))
            .unwrap_or(0);
        free + booting
    }

    fn any_booting(&self) -> bool {
        self.booting
            .lock()
            .map(|b| b.values().any(|n| *n > 0))
            .unwrap_or(false)
    }

    /// Free slots of every pool.
    fn free_total(&self) -> usize {
        self.free
            .lock()
            .map(|f| f.values().map(Vec::len).sum())
            .unwrap_or(0)
    }

    /// Free slots by `warm_key`, as a chunk reports them to routers.
    pub fn free_counts(&self) -> serde_json::Value {
        let Ok(f) = self.free.lock() else {
            return serde_json::json!({});
        };
        let m: serde_json::Map<String, serde_json::Value> = f
            .iter()
            .filter(|(_, v)| !v.is_empty())
            .map(|((t, c), v)| (basera_api::warm_key(t, c), v.len().into()))
            .collect();
        serde_json::Value::Object(m)
    }

    /// Takes up to `n` free slots of (tenant, class) out of the pool, newest first.
    fn remove(&self, key: &(String, String), n: usize) -> Vec<Slot> {
        let Ok(mut f) = self.free.lock() else {
            return Vec::new();
        };
        let Some(v) = f.get_mut(key) else {
            return Vec::new();
        };
        let keep = v.len().saturating_sub(n);
        v.split_off(keep)
    }

    /// Takes one free slot of any pool out, to make room for an agent that can't claim one.
    pub fn evict_one(&self) -> Option<Slot> {
        let mut f = self.free.lock().ok()?;
        f.values_mut().find_map(Vec::pop)
    }

    /// Every slot, free or promised, out of the pools: at shutdown.
    pub fn drain_all(&self) -> Vec<Slot> {
        let mut out: Vec<Slot> = self
            .free
            .lock()
            .map(|mut f| f.drain().flat_map(|(_, v)| v).collect())
            .unwrap_or_default();
        if let Ok(mut p) = self.promised.lock() {
            out.extend(p.drain().map(|(_, s)| s));
        }
        out
    }

    fn pool_keys(&self) -> Vec<(String, String)> {
        self.free
            .lock()
            .map(|f| f.keys().cloned().collect())
            .unwrap_or_default()
    }
}

/// Whether a class with `placement` can have agents on a chunk with `labels`; outside a cluster
/// (`None`) placement doesn't apply.
fn placed_here(
    placement: Option<&basera_api::kinds::Placement>,
    labels: Option<&std::collections::BTreeMap<String, String>>,
) -> bool {
    match (placement, labels) {
        (Some(p), Some(l)) => p.selector.iter().all(|(k, v)| l.get(k) == Some(v)),
        _ => true,
    }
}

/// How many slots refill at once: the configured cap, or with 0 one per CPU (at most 16), so a
/// pool a burst emptied comes back fast without starving the node.
fn refill_room(configured: usize, cpus: Option<usize>) -> usize {
    match configured {
        0 => cpus.unwrap_or(2).clamp(1, 16),
        n => n,
    }
}

impl AgentManager {
    /// For a new agent with `spec` in `tenant`: the uid of a warm slot set aside for it, if its
    /// class keeps a pool and the agent can use one. The caller creates the agent with that uid,
    /// or gives the slot back with `unpromise_warm`.
    pub async fn promise_warm(&self, tenant: &str, spec: &serde_json::Value) -> Option<String> {
        let spec: AgentSpec = serde_json::from_value(spec.clone()).ok()?;
        let class = self.get(tenant, "AgentClass", &spec.class).await.ok()??;
        let class: AgentClassSpec = serde_json::from_value(class.spec).ok()?;
        if !spec.takes_warm_slot(&class) {
            return None;
        }
        self.warm.promise(tenant, &spec.class)
    }

    /// Free warm slots by `basera_api::warm_key`, for the cluster lease.
    pub fn warm_counts(&self) -> serde_json::Value {
        self.warm.free_counts()
    }

    pub fn unpromise_warm(&self, uid: &str) {
        self.warm.unpromise(uid);
    }

    /// Makes `slot` agent `name`'s running sandbox. `None` when the slot can't serve this agent
    /// any more (the tenant's policy or the class's display changed since it booted, or it died):
    /// it is stopped, and the caller starts the agent normally.
    pub(super) async fn claim_slot(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        spec: &AgentSpec,
        class: &AgentClassSpec,
        mut slot: Slot,
    ) -> Option<Result<Arc<Live>, ApiErr>> {
        let current = self.layers_for(tenant, spec, class).await.ok();
        // From the runtime's exit watch, in memory: a claim in a burst runs no runtime command.
        let alive = slot
            .runtime
            .exited(&slot.worker)
            .is_none_or(|rx| !*rx.borrow());
        // A display is fixed at boot: a class that gained or resized one since needs a new slot.
        let same_display = slot.plan.sandbox.display == spec.display(class);
        if current.as_ref() != Some(&slot.plan.layers) || !alive || !same_display {
            self.discard_slot(slot).await;
            return None;
        }
        // The agent's own durations; everything else came from the class, as the boot did.
        slot.plan.idle = spec
            .idle_timeout
            .as_deref()
            .or(class.idle_timeout.as_deref())
            .and_then(super::parse_duration)
            .unwrap_or(self.cfg.default_idle);
        slot.plan.suspend_after = spec
            .suspend_after
            .as_deref()
            .or(class.suspend_after.as_deref())
            .and_then(super::parse_duration)
            .unwrap_or(self.cfg.default_suspend_after);
        if let Err(e) = slot.runtime.foreground(&slot.worker).await {
            tracing::warn!(agent = %name, error = %e, "warm slot kept its background CPU priority");
        }
        slot.plan.sandbox.background = false;
        self.warm.hold(uid, false);
        crate::metrics::get().warm_claims.inc();
        Some(
            self.finish_planned(
                tenant,
                name,
                uid,
                slot.runtime,
                slot.worker,
                slot.plan,
                slot.can_freeze,
                spec,
            )
            .await,
        )
    }

    /// Stops a slot and frees what it held.
    pub(super) async fn discard_slot(&self, slot: Slot) {
        let _ = slot.runtime.stop(&slot.worker).await;
        self.remove_files(&slot.tenant, &slot.uid).await;
        self.warm.hold(&slot.uid, false);
        drop(slot.plan.reservation);
        if let Ok(mut r) = self.reserved.lock() {
            r.remove(&slot.uid);
        }
    }

    /// Frees a slot's room for an agent that can't claim one; true when one was freed. With
    /// none free but some booting, waits for one to finish booting and frees that.
    pub(super) async fn evict_warm(&self) -> bool {
        let deadline = tokio::time::Instant::now() + START_TIMEOUT;
        loop {
            let booted = self.warm.booted.notified();
            if let Some(slot) = self.warm.evict_one() {
                self.discard_slot(slot).await;
                return true;
            }
            if !self.warm.any_booting() || tokio::time::timeout_at(deadline, booted).await.is_err()
            {
                return false;
            }
        }
    }

    /// Stops every slot: at shutdown.
    pub(super) async fn stop_warm(&self) {
        for slot in self.warm.drain_all() {
            self.discard_slot(slot).await;
        }
    }

    /// Brings every pool to its class's `warmPool`: boots missing slots, at most
    /// `cfg.warm_concurrency` at once, and stops slots beyond the size.
    pub(super) async fn fill_warm(self: &Arc<Self>) {
        let store = self.store.clone();
        let Ok(Ok(classes)) =
            tokio::task::spawn_blocking(move || store.list_kind(basera_api::GROUP, "AgentClass"))
                .await
        else {
            return;
        };
        let mut wanted: HashMap<(String, String), (usize, AgentClassSpec)> = HashMap::new();
        for c in classes {
            let Ok(spec) = serde_json::from_value::<AgentClassSpec>(c.spec) else {
                continue;
            };
            let size = spec.warm_pool.unwrap_or(0) as usize;
            // A slot can't be given devices once booted, so such a class keeps no pool.
            let devices = spec
                .resources
                .as_ref()
                .is_some_and(|r| !r.accelerators.is_empty());
            if size == 0
                || devices
                || !placed_here(spec.placement.as_ref(), self.cfg.labels.as_ref())
            {
                continue;
            }
            let tenant = c.metadata.tenant.clone().unwrap_or_default();
            wanted.insert((tenant, c.metadata.name.clone()), (size, spec));
        }
        // Pools whose class went away or shrank give back their extra slots.
        for key in self.warm.pool_keys() {
            let size = wanted.get(&key).map_or(0, |(n, _)| *n);
            let have = self.warm.count(&key);
            if have > size {
                for slot in self.warm.remove(&key, have - size) {
                    self.discard_slot(slot).await;
                }
            }
        }
        crate::metrics::get()
            .warm_slots
            .set(self.warm.free_total() as i64);
        let cpus = self
            .cfg
            .capacity
            .map(|c| (c.cpu_millis / 1000) as usize)
            .or_else(|| std::thread::available_parallelism().ok().map(|n| n.get()));
        let room = refill_room(self.cfg.warm_concurrency, cpus);
        let booting: usize = self
            .warm
            .booting
            .lock()
            .map(|b| b.values().sum())
            .unwrap_or(0);
        let mut budget = room.saturating_sub(booting);
        for (key, (size, class)) in wanted {
            while budget > 0 && self.warm.count(&key) < size {
                budget -= 1;
                if let Ok(mut b) = self.warm.booting.lock() {
                    *b.entry(key.clone()).or_default() += 1;
                }
                let me = self.clone();
                let (key, class) = (key.clone(), class.clone());
                tokio::spawn(async move {
                    match me.boot_slot(&key.0, &key.1, &class).await {
                        Ok(slot) => {
                            if let Ok(mut f) = me.warm.free.lock() {
                                f.entry(key.clone()).or_default().push(slot);
                            }
                        }
                        Err(e) => {
                            tracing::debug!(class = %key.1, error = %e.1.message, "warm slot did not boot")
                        }
                    }
                    // Free before no longer booting, so a waiting start always finds one or the other.
                    if let Ok(mut b) = me.warm.booting.lock()
                        && let Some(n) = b.get_mut(&key)
                    {
                        *n = n.saturating_sub(1);
                    }
                    me.warm.booted.notify_waiters();
                });
            }
        }
    }

    /// Boots one slot of `class` in `tenant`, planned as an agent of that class with no
    /// settings of its own. Its uid is held from the start, so the janitor leaves its files.
    async fn boot_slot(
        &self,
        tenant: &str,
        class_name: &str,
        class: &AgentClassSpec,
    ) -> Result<Slot, ApiErr> {
        let (runtime, rc) = self.runtime_of(class).await?;
        let caps = runtime.capabilities();
        if caps.unavailable.is_some() || caps.isolation == basera_core::Isolation::AccessControl {
            return Err(ApiErr::invalid(
                "this class's runtime can't keep a warm pool",
                vec![],
            ));
        }
        let uid = uuid::Uuid::now_v7().to_string();
        let name = format!("warm-{}", &uid[uid.len() - 12..]);
        self.warm.hold(&uid, true);
        let booted = async {
            let spec: AgentSpec = serde_json::from_value(serde_json::json!({"class": class_name}))
                .map_err(ApiErr::internal)?;
            let mut plan = self
                .plan_sandbox(tenant, &name, &uid, &spec, class, &rc, &caps, false)
                .await?;
            plan.sandbox.background = true;
            let worker = tokio::time::timeout(
                START_TIMEOUT,
                runtime.create(&plan.agent_ref, &plan.workspace, &plan.sandbox),
            )
            .await
            .map_err(|_| ApiErr::internal("the warm sandbox did not start in time"))?
            .map_err(ApiErr::internal)?;
            Ok((worker, plan))
        }
        .await;
        let (worker, plan) = match booted {
            Ok(b) => b,
            Err(e) => {
                self.remove_files(tenant, &uid).await;
                self.warm.hold(&uid, false);
                return Err(e);
            }
        };
        Ok(Slot {
            tenant: tenant.to_owned(),
            class: class_name.to_owned(),
            uid,
            runtime,
            worker,
            plan,
            can_freeze: caps.freeze,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{placed_here, refill_room};

    #[test]
    fn a_pool_is_kept_only_where_its_class_may_be_placed() {
        let p: basera_api::kinds::Placement =
            serde_json::from_value(serde_json::json!({"selector": {"accel": "gpu"}})).unwrap();
        let gpu = [("accel".to_owned(), "gpu".to_owned())].into();
        let none = Default::default();
        assert!(placed_here(Some(&p), Some(&gpu)));
        assert!(!placed_here(Some(&p), Some(&none)));
        assert!(placed_here(Some(&p), None), "a single daemon");
        assert!(placed_here(None, Some(&none)), "no placement");
    }

    #[test]
    fn refills_boot_one_slot_per_cpu_unless_capped() {
        assert_eq!(refill_room(0, Some(4)), 4, "auto: the node's CPUs");
        assert_eq!(refill_room(0, Some(64)), 16, "auto stays bounded");
        assert_eq!(refill_room(0, None), 2, "CPUs unknown");
        assert_eq!(refill_room(3, Some(32)), 3, "a set value is the cap");
    }
}
