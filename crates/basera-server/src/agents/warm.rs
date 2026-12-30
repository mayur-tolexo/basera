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
    /// The image came from the cache for a memory restore though its policy is `Always`: a
    /// fresh start instead must plan again.
    pub pull_skipped: bool,
    pub base_env: Vec<String>,
    pub gateway_env: Vec<String>,
    pub gateway: Option<egress::Gateway>,
    pub grants: egress::Grants,
    pub routes: super::route::Routes,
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
    /// The snapshot it was restored from (its reference), for a class with `warmFrom`.
    pub source: Option<String>,
    /// Its processes from that snapshot, followed again once an agent claims it.
    pub procs: Vec<super::procs::Saved>,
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
    /// The snapshot each class with `warmFrom` restores its slots from now, by (tenant, class):
    /// a slot from another is never handed out.
    sources: Mutex<HashMap<(String, String), Source>>,
    /// Last claim per pool and whether it idled; used only without a router's split.
    claims: Mutex<HashMap<(String, String), Claims>>,
    /// Last claim or miss per pool in Unix ms, so routers can idle a class pool-wide.
    wanted_at: Mutex<HashMap<(String, String), i64>>,
    /// This chunk's share per `warm_key` from its router; `None` keeps whole pools.
    shares: Mutex<Option<HashMap<String, u32>>>,
}

#[derive(Debug, Clone, Copy)]
struct Claims {
    last: std::time::Instant,
    idle: bool,
    /// The class's spec when the window started: an edit starts a new one.
    spec: u64,
}

/// A new agent that could take a slot of its class's pool, and the slot it got, if any.
#[derive(Debug)]
pub struct WarmPromise {
    pub class: String,
    pub uid: Option<String>,
}

/// How long a chunk trusts a class's resolved source before a refill asks its router again:
/// every chunk asks. A daemon on its own reads its store each refill.
const SOURCE_TTL: Duration = Duration::from_secs(15);
/// After a class's source can't be had or restored, refills wait this long, doubling to
/// [`MAX_SOURCE_BACKOFF`]: each attempt downloads the whole snapshot.
const FIRST_SOURCE_BACKOFF: Duration = Duration::from_secs(5);
const MAX_SOURCE_BACKOFF: Duration = Duration::from_secs(300);

/// A class's warm source as refills see it.
#[derive(Debug, Clone, Default)]
struct Source {
    sref: Option<String>,
    checked: Option<std::time::Instant>,
    retry_at: Option<std::time::Instant>,
    backoff: Duration,
}

impl Source {
    /// Whether refills may try the class now.
    fn ready(&self, now: std::time::Instant) -> bool {
        self.retry_at.is_none_or(|t| now >= t)
    }

    /// Whether the resolved source is recent enough to use without asking again.
    fn fresh(&self, now: std::time::Instant) -> bool {
        self.sref.is_some() && self.checked.is_some_and(|c| now < c + SOURCE_TTL)
    }

    fn failed(&mut self, now: std::time::Instant) {
        self.backoff = if self.backoff.is_zero() {
            FIRST_SOURCE_BACKOFF
        } else {
            (self.backoff * 2).min(MAX_SOURCE_BACKOFF)
        };
        self.retry_at = Some(now + self.backoff);
    }

    fn resolved(&mut self, sref: String, now: std::time::Instant) {
        self.sref = Some(sref);
        self.checked = Some(now);
    }

    /// A slot booted from `sref`, the newest the class has seen: slots from it are kept.
    fn booted(&mut self, sref: String, now: std::time::Instant) {
        self.resolved(sref, now);
        self.backoff = Duration::ZERO;
        self.retry_at = None;
    }
}

impl Pools {
    fn source(&self, key: &(String, String)) -> Option<String> {
        self.sources.lock().ok()?.get(key)?.sref.clone()
    }

    fn with_source<T>(
        &self,
        key: &(String, String),
        f: impl FnOnce(&mut Source) -> T,
    ) -> Option<T> {
        let mut s = self.sources.lock().ok()?;
        Some(f(s.entry(key.clone()).or_default()))
    }

    /// Takes the free slots of `key` that came from another snapshot than `current`.
    fn stale(&self, key: &(String, String), current: Option<&str>) -> Vec<Slot> {
        let Ok(mut f) = self.free.lock() else {
            return Vec::new();
        };
        let Some(slots) = f.get_mut(key) else {
            return Vec::new();
        };
        let (keep, old): (Vec<_>, Vec<_>) = slots
            .drain(..)
            .partition(|s| s.source.as_deref() == current);
        *slots = keep;
        old
    }
}

impl Pools {
    /// A free slot's uid for a new agent of (tenant, class), set aside for it.
    pub fn promise(&self, tenant: &str, class: &str) -> Option<String> {
        let key = (tenant.to_owned(), class.to_owned());
        let slot = self.free.lock().ok()?.get_mut(&key)?.pop()?;
        let uid = slot.uid.clone();
        self.promised.lock().ok()?.insert(uid.clone(), slot);
        if let Ok(mut t) = self.last_promise.lock() {
            *t = Some(tokio::time::Instant::now());
        }
        self.wake.notify_one();
        Some(uid)
    }

    /// A create of (tenant, class) that could have used a slot found none: the pool is wanted.
    pub fn missed(&self, tenant: &str, class: &str) {
        if self.claimed(&(tenant.to_owned(), class.to_owned())) {
            self.wake.notify_one();
        }
    }

    /// Records a claim (or a miss) of `key` now; true when the pool was idle.
    fn claimed(&self, key: &(String, String)) -> bool {
        if let Ok(mut w) = self.wanted_at.lock() {
            w.insert(key.clone(), super::usage::now_ms());
        }
        let Ok(mut c) = self.claims.lock() else {
            return false;
        };
        let now = std::time::Instant::now();
        let e = c.entry(key.clone()).or_insert(Claims {
            last: now,
            idle: false,
            spec: 0,
        });
        let was = e.idle;
        (e.last, e.idle) = (now, false);
        was
    }

    /// A pool first seen, or whose class changed, starts its window now.
    fn idle_for(
        &self,
        key: &(String, String),
        spec: u64,
        after: Duration,
        now: std::time::Instant,
    ) -> bool {
        let Ok(mut c) = self.claims.lock() else {
            return false;
        };
        let e = c.entry(key.clone()).or_insert(Claims {
            last: now,
            idle: false,
            spec,
        });
        if e.spec != spec {
            *e = Claims {
                last: now,
                idle: false,
                spec,
            };
        }
        e.idle = e.idle || now.saturating_duration_since(e.last) >= after;
        e.idle
    }

    fn is_idle(&self, key: &(String, String)) -> bool {
        self.claims
            .lock()
            .is_ok_and(|c| c.get(key).is_some_and(|c| c.idle))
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
            // An idle pool's last slots, booted before it went idle, draw no creates here.
            .filter(|(k, v)| !v.is_empty() && !self.is_idle(k) && self.share(k) != Some(0))
            .map(|((t, c), v)| (basera_api::warm_key(t, c), v.len().into()))
            .collect();
        serde_json::Value::Object(m)
    }

    /// When each pool was last wanted, by `warm_key`, as a chunk reports it to routers.
    pub fn wanted_counts(&self) -> serde_json::Value {
        let Ok(w) = self.wanted_at.lock() else {
            return serde_json::json!({});
        };
        let m: serde_json::Map<String, serde_json::Value> = w
            .iter()
            .map(|((t, c), ms)| (basera_api::warm_key(t, c), (*ms).into()))
            .collect();
        serde_json::Value::Object(m)
    }

    /// Takes the router's split from a lease answer; true when it changed.
    fn set_shares(&self, shares: Option<HashMap<String, u32>>) -> bool {
        let Ok(mut s) = self.shares.lock() else {
            return false;
        };
        let changed = *s != shares;
        *s = shares;
        changed
    }

    /// This chunk's share of `key`'s pool: `None` outside a split pool.
    fn share(&self, key: &(String, String)) -> Option<u32> {
        let s = self.shares.lock().ok()?;
        let shares = s.as_ref()?;
        Some(
            shares
                .get(&basera_api::warm_key(&key.0, &key.1))
                .copied()
                .unwrap_or(0),
        )
    }

    fn split(&self) -> bool {
        self.shares.lock().is_ok_and(|s| s.is_some())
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

fn spec_hash(class: &AgentClassSpec) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    serde_json::to_string(class)
        .unwrap_or_default()
        .hash(&mut h);
    h.finish()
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

/// A pool short of slots at a refill.
struct Want<K> {
    key: K,
    short: usize,
    /// Its slots are restored from a snapshot.
    restores: bool,
}

/// Which pools boot a slot now, one per pool in turn so none waits on another. Restored slots
/// boot slowly, so while the node keeps any blank pool they hold at most half of `room` (at
/// least one), and the blank pools still refill while a snapshot downloads.
fn plan_boots<K: Clone>(
    room: usize,
    booting: usize,
    restoring: usize,
    wants: &[Want<K>],
) -> Vec<K> {
    let mut budget = room.saturating_sub(booting);
    let mut restore_budget = if wants.iter().any(|w| !w.restores) {
        (room / 2).max(1).saturating_sub(restoring)
    } else {
        budget
    };
    let mut short: Vec<usize> = wants.iter().map(|w| w.short).collect();
    let mut plan = Vec::new();
    let mut progressed = true;
    while budget > 0 && progressed {
        progressed = false;
        for (w, n) in wants.iter().zip(short.iter_mut()) {
            if budget == 0 {
                break;
            }
            if *n == 0 || (w.restores && restore_budget == 0) {
                continue;
            }
            *n -= 1;
            budget -= 1;
            if w.restores {
                restore_budget -= 1;
            }
            plan.push(w.key.clone());
            progressed = true;
        }
    }
    plan
}

impl AgentManager {
    /// For a new agent with `spec` in `tenant`, if its class keeps a pool and the agent can use
    /// one: the uid of a free slot set aside for it, if any. The caller creates the agent with
    /// that uid, or gives the slot back with `unpromise_warm`.
    pub async fn promise_warm(
        &self,
        tenant: &str,
        spec: &serde_json::Value,
    ) -> Option<WarmPromise> {
        let spec: AgentSpec = serde_json::from_value(spec.clone()).ok()?;
        let class = self.get(tenant, "AgentClass", &spec.class).await.ok()??;
        let class: AgentClassSpec = serde_json::from_value(class.spec).ok()?;
        if !spec.takes_warm_slot(&class) {
            return None;
        }
        let uid = self.warm.promise(tenant, &spec.class);
        Some(WarmPromise {
            class: spec.class,
            uid,
        })
    }

    /// Only creates count: updating an agent is neither a claim nor a miss.
    pub fn warm_created(&self, tenant: &str, class: &str, got_slot: bool) {
        // By the class, not the slot: the agent's start may already have taken it.
        if got_slot {
            self.warm.claimed(&(tenant.to_owned(), class.to_owned()));
        } else {
            self.warm.missed(tenant, class);
        }
    }

    /// Free warm slots by `basera_api::warm_key`, for the cluster lease.
    pub fn warm_counts(&self) -> serde_json::Value {
        self.warm.free_counts()
    }

    /// When each pool was last wanted, by `basera_api::warm_key`, for the cluster lease.
    pub fn warm_wanted(&self) -> serde_json::Value {
        self.warm.wanted_counts()
    }

    /// A changed split wakes the refill.
    pub fn set_warm_shares(&self, shares: Option<serde_json::Value>) {
        let shares = shares.map(|v| {
            v.as_object()
                .map(|m| {
                    m.iter()
                        .filter_map(|(k, n)| Some((k.clone(), u32::try_from(n.as_u64()?).ok()?)))
                        .collect()
                })
                .unwrap_or_default()
        });
        if self.warm.set_shares(shares) {
            self.warm.wake.notify_one();
        }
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
        // A slot restored from a snapshot saved again, or deleted, since: not this state.
        let key = (tenant.to_owned(), spec.class.clone());
        // A slot booted before the class gained or lost `warmFrom` is neither.
        let same_source = slot.source.is_some() == class.warm_from.is_some()
            && (slot.source.is_none() || slot.source == self.warm.source(&key));
        if current.as_ref() != Some(&slot.plan.layers) || !alive || !same_display || !same_source {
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
        let procs = std::mem::take(&mut slot.procs);
        let fresh = slot.source.is_none();
        let live = self
            .finish_planned(
                tenant,
                name,
                uid,
                slot.runtime,
                slot.worker,
                slot.plan,
                slot.can_freeze,
                spec,
            )
            .await;
        if let Ok(l) = &live {
            self.reattach_procs(l, procs, &spec.command);
            if fresh {
                self.start_command(l, spec).await;
            }
        }
        Some(live)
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
        // A class that leaves and comes back starts a new window.
        if let Ok(mut c) = self.warm.claims.lock() {
            c.retain(|k, _| wanted.contains_key(k));
        }
        if let Ok(mut w) = self.warm.wanted_at.lock() {
            w.retain(|k, _| wanted.contains_key(k));
        }
        self.named
            .retain_warm(|k| wanted.get(k).is_some_and(|(_, c)| c.warm_from.is_some()));
        let now = std::time::Instant::now();
        let split = self.warm.split();
        if split {
            // In a split pool the routers size each class here and decide when it is idle.
            for (key, (size, _)) in wanted.iter_mut() {
                *size = self.warm.share(key).unwrap_or(0) as usize;
            }
            if let Ok(mut c) = self.warm.claims.lock() {
                c.clear();
            }
        }
        // A pool idle past its class's `warmIdleAfter` is left out, so its free slots stop below.
        wanted.retain(|key, (size, class)| {
            if split {
                return *size > 0;
            }
            match class
                .warm_idle_after
                .as_deref()
                .and_then(super::parse_duration)
            {
                Some(after) => !self.warm.idle_for(key, spec_hash(class), after, now),
                None => {
                    if let Ok(mut c) = self.warm.claims.lock() {
                        c.remove(key);
                    }
                    true
                }
            }
        });
        // A class restoring from a snapshot learns which one it is now; slots from an older one
        // go, and one whose snapshot can't be had or restored waits out its backoff.
        let mut unsourced = std::collections::HashSet::new();
        for (key, (_, class)) in &wanted {
            let Some(from) = &class.warm_from else {
                if let Ok(mut s) = self.warm.sources.lock() {
                    s.remove(key);
                }
                for slot in self.warm.stale(key, None) {
                    self.discard_slot(slot).await;
                }
                continue;
            };
            let src = self
                .warm
                .with_source(key, |s| s.clone())
                .unwrap_or_default();
            if !src.ready(now) {
                unsourced.insert(key.clone());
                continue;
            }
            let current = if self.cfg.router.is_some() && src.fresh(now) {
                src.sref
            } else {
                match self.warm_source(&key.0, &key.1, from).await {
                    Ok(w) => {
                        self.warm
                            .with_source(key, |s| s.resolved(w.sref.clone(), now));
                        Some(w.sref)
                    }
                    Err(e) => {
                        tracing::warn!(class = %key.1, error = %e.1.message, "warm source unavailable: no slots restored");
                        crate::metrics::get().warm_source_errors.inc();
                        self.warm.with_source(key, |s| s.failed(now));
                        unsourced.insert(key.clone());
                        continue;
                    }
                }
            };
            for slot in self.warm.stale(key, current.as_deref()) {
                self.discard_slot(slot).await;
            }
        }
        wanted.retain(|k, _| !unsourced.contains(k));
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
        let (booting, restoring) = self
            .warm
            .booting
            .lock()
            .map(|b| {
                let restores = |k: &(String, String)| {
                    wanted.get(k).is_some_and(|(_, c)| c.warm_from.is_some())
                };
                let all = b.values().sum();
                let restoring = b.iter().filter(|(k, _)| restores(k)).map(|(_, n)| n).sum();
                (all, restoring)
            })
            .unwrap_or((0, 0));
        let wants: Vec<_> = wanted
            .iter()
            .map(|(key, (size, class))| Want {
                key: key.clone(),
                short: size.saturating_sub(self.warm.count(key)),
                restores: class.warm_from.is_some(),
            })
            .collect();
        for key in plan_boots(room, booting, restoring, &wants) {
            let Some((_, class)) = wanted.get(&key) else {
                continue;
            };
            if let Ok(mut b) = self.warm.booting.lock() {
                *b.entry(key.clone()).or_default() += 1;
            }
            let me = self.clone();
            let class = class.clone();
            tokio::spawn(async move {
                match me.boot_slot(&key.0, &key.1, &class).await {
                    Ok(slot) => {
                        if let Some(sref) = slot.source.clone() {
                            me.warm
                                .with_source(&key, |s| s.booted(sref, std::time::Instant::now()));
                        }
                        if let Ok(mut f) = me.warm.free.lock() {
                            f.entry(key.clone()).or_default().push(slot);
                        }
                    }
                    // A slot from a snapshot that didn't restore waits before the next
                    // download.
                    Err(e) if class.warm_from.is_some() => {
                        tracing::warn!(class = %key.1, error = %e.1.message, "warm slot not restored from its snapshot");
                        crate::metrics::get().warm_source_errors.inc();
                        me.warm
                            .with_source(&key, |s| s.failed(std::time::Instant::now()));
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
            // A saved state is put in place before planning, as a start over a snapshot does.
            let source = match &class.warm_from {
                Some(from) => {
                    let w = self.warm_source(tenant, class_name, from).await?;
                    let src = self.fetch_warm(tenant, class_name, &uid, &w).await?;
                    self.install_warm(tenant, &uid, &src).await?;
                    Some(w.sref)
                }
                None => None,
            };
            let r = super::limits(class.resources.as_ref(), spec.resources.as_ref())?;
            self.check_disk(self.memory_need(&r))?;
            let ckpt = self.checkpoint_dir(tenant, &uid);
            let restore = source.is_some()
                && ckpt.exists()
                && caps.checkpoint == basera_core::Checkpoint::Memory;
            let mut plan = self
                .plan_sandbox(
                    tenant, &name, &uid, &spec, class, &rc, &caps, false, restore,
                )
                .await?;
            plan.sandbox.background = true;
            // The claimer keeps it, so not the placeholder name.
            plan.sandbox.hostname = Some(basera_platform::short_hostname(&uid));
            if restore && let Some(m) = super::read_parked_memory(&ckpt) {
                self.fit_checkpoint(&uid, &mut plan, m);
            }
            if restore {
                super::read_names(&ckpt, plan.gateway.as_ref());
            }
            let started = if restore {
                runtime.restore(&plan.agent_ref, &plan.workspace, &plan.sandbox, &ckpt)
            } else {
                runtime.create(&plan.agent_ref, &plan.workspace, &plan.sandbox)
            };
            let worker = tokio::time::timeout(START_TIMEOUT, started)
                .await
                .map_err(|_| ApiErr::internal("the warm sandbox did not start in time"))?
                .map_err(ApiErr::internal)?;
            let procs = if restore {
                let kept = super::read_parked(&ckpt);
                let _ = std::fs::remove_dir_all(&ckpt);
                kept
            } else {
                Vec::new()
            };
            Ok((worker, plan, source, procs))
        }
        .await;
        let (worker, plan, source, procs) = match booted {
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
            source,
            procs,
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
    fn a_warm_source_backs_off_and_is_asked_again_only_when_stale() {
        use super::{FIRST_SOURCE_BACKOFF, MAX_SOURCE_BACKOFF, SOURCE_TTL, Source};
        let t0 = std::time::Instant::now();
        let mut s = Source::default();
        assert!(s.ready(t0) && !s.fresh(t0));
        s.resolved("r@1".into(), t0);
        assert!(s.fresh(t0 + SOURCE_TTL / 2));
        assert!(!s.fresh(t0 + SOURCE_TTL), "asked again once stale");
        s.failed(t0);
        assert!(!s.ready(t0 + FIRST_SOURCE_BACKOFF / 2));
        assert!(s.ready(t0 + FIRST_SOURCE_BACKOFF));
        for _ in 0..20 {
            s.failed(t0);
        }
        assert_eq!(s.backoff, MAX_SOURCE_BACKOFF, "capped");
        s.booted("r@2".into(), t0);
        assert!(s.ready(t0), "a restored slot clears it");
        assert_eq!(
            s.sref.as_deref(),
            Some("r@2"),
            "and its source is the current one"
        );
    }

    #[test]
    fn restored_slots_take_at_most_half_the_refill_and_pools_take_turns() {
        use super::{Want, plan_boots};
        let want = |key: &'static str, short, restores| Want {
            key,
            short,
            restores,
        };
        // A big restored pool listed first still leaves room for the blank ones.
        let wants = [
            want("desk", 8, true),
            want("a", 3, false),
            want("b", 1, false),
        ];
        assert_eq!(
            plan_boots(4, 0, 0, &wants),
            ["desk", "a", "b", "desk"],
            "one each in turn; restores capped at 2 of 4"
        );
        // Restores in flight hold their half: the rest goes to blank pools only.
        assert_eq!(plan_boots(4, 2, 2, &wants), ["a", "b"]);
        // A full blank pool keeps its half, ready for when a claim empties it.
        assert_eq!(
            plan_boots(4, 0, 0, &[want("desk", 8, true), want("a", 0, false)]),
            ["desk", "desk"]
        );
        // With no blank pool, restores use the whole room.
        assert_eq!(
            plan_boots(4, 0, 0, &[want("desk", 8, true)]),
            ["desk", "desk", "desk", "desk"]
        );
        // A refill of one still restores.
        assert_eq!(
            plan_boots(1, 0, 0, &[want("desk", 2, true), want("a", 0, false)]),
            ["desk"]
        );
        assert!(plan_boots(4, 4, 0, &wants).is_empty(), "no room");
    }

    #[test]
    fn a_split_pool_keeps_its_share_and_reports_when_it_was_wanted() {
        use super::Pools;
        use std::collections::HashMap;
        let p = Pools::default();
        let key = ("t".to_owned(), "c".to_owned());
        assert_eq!(p.share(&key), None, "no split: the class's whole warmPool");
        assert!(p.set_shares(Some(HashMap::from([("t/c".to_owned(), 2)]))));
        assert!(
            !p.set_shares(Some(HashMap::from([("t/c".to_owned(), 2)]))),
            "unchanged"
        );
        assert_eq!(p.share(&key), Some(2));
        assert_eq!(
            p.share(&("t".into(), "other".into())),
            Some(0),
            "left out: none"
        );
        assert_eq!(p.wanted_counts(), serde_json::json!({}));
        let before = super::super::usage::now_ms();
        p.missed("t", "c");
        let at = p.wanted_counts()["t/c"].as_i64().unwrap();
        assert!(at >= before, "a miss is reported");
        assert!(p.set_shares(None));
        assert_eq!(p.share(&key), None);
    }

    #[test]
    fn a_pool_idles_after_its_window_and_a_claim_keeps_it_or_rearms_it() {
        use super::Pools;
        use std::time::{Duration, Instant};
        let p = Pools::default();
        let key = ("t".to_owned(), "c".to_owned());
        let after = Duration::from_secs(60);
        let t0 = Instant::now();
        assert!(
            !p.idle_for(&key, 1, after, t0),
            "a pool first seen starts its window"
        );
        assert!(!p.idle_for(&key, 1, after, t0 + after / 2));
        assert!(!p.claimed(&key), "it wasn't idle");
        let t1 = Instant::now();
        assert!(
            !p.idle_for(&key, 1, after, t1 + after - Duration::from_secs(1)),
            "a claim restarts the window"
        );
        assert!(p.idle_for(&key, 1, after, t1 + after));
        assert!(p.is_idle(&key));
        assert!(
            p.idle_for(&key, 1, after * 10, t1 + after),
            "it stays idle while its class is unchanged"
        );
        assert!(
            !p.idle_for(&key, 2, after, t1 + after),
            "an edit to the class starts a new window"
        );
        assert!(p.idle_for(&key, 2, after, t1 + after * 3));
        p.missed("t", "c");
        assert!(!p.is_idle(&key), "a create that missed re-arms it");
        assert!(!p.idle_for(&key, 2, after, Instant::now()));
    }

    #[test]
    fn refills_boot_one_slot_per_cpu_unless_capped() {
        assert_eq!(refill_room(0, Some(4)), 4, "auto: the node's CPUs");
        assert_eq!(refill_room(0, Some(64)), 16, "auto stays bounded");
        assert_eq!(refill_room(0, None), 2, "CPUs unknown");
        assert_eq!(refill_room(3, Some(32)), 3, "a set value is the cap");
    }
}
