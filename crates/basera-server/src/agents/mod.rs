//! Runs agents: starts an agent's sandbox on first use, parks it when idle, scrubs it when it is
//! deleted, and records every lifecycle change in the agent's status and journal.
//!
//! There is no warm pool for the Light tier: starting a sandbox measured 7.5 ms p50, so an
//! agent is started on demand by the first call that needs it (RFC-0001 F5's "claim a worker"
//! collapses to "create one").

pub(crate) mod control;
#[cfg(target_os = "linux")]
mod disk;
pub mod display;
pub(crate) mod display_marks;
pub(crate) mod display_shape;
pub mod egress;
pub mod files;
mod housekeeping;
pub mod interpreters;
mod named;
pub mod procs;
pub(crate) mod recording;
mod recovery;
pub mod route;
pub mod sealed;
mod space;
pub mod tools;
pub mod transparent;
pub mod usage;
mod warm;

use crate::error::ApiErr;
use crate::handlers::check_phase;
use axum::http::StatusCode;
use basera_api::{
    AgentClassSpec, AgentSpec, AgentStatus, GROUP, Object, PolicySpec, Resources, RuntimeClassSpec,
};
use basera_core::{
    AgentName, DesiredState, ImagePullPolicy, Isolation, Phase, PolicyLayer, PolicyLayers, TenantId,
};
use basera_platform::{AgentRef, Isolator, ResourceLimits, SandboxSpec, WorkerId};
use basera_policy::{Layer, Layers};
use basera_store::{BatchItem, EVENT_APPLIED, EVENT_DELETED, Key, NewEvent, Store};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const AGENT: &str = "Agent";
pub const CONTROLLER: &str = "controller";
pub const START_TIMEOUT: Duration = Duration::from_secs(30);
/// How often warm pools are brought back to size.
const WARM_EVERY: Duration = Duration::from_millis(500);
/// Long enough for a burst's first commands to run before its slots are replaced.
pub const WARM_QUIET: Duration = Duration::from_millis(250);

#[derive(Clone)]
pub struct AgentsConfig {
    pub state_dir: PathBuf,
    /// The only tenant allowed on access-control runtimes (F10).
    pub owner_tenant: Option<TenantId>,
    /// Drivers by name, as `RuntimeClass.spec.driver` refers to them.
    pub runtimes: HashMap<String, Arc<dyn Isolator>>,
    pub reap_every: Duration,
    pub default_idle: Duration,
    /// How long a frozen agent keeps its memory before a full suspend.
    pub default_suspend_after: Duration,
    /// How often a running agent's files are backed up when its class doesn't say; `None`
    /// takes none. Only a cluster chunk (with a `snapshot_sink`) takes backups.
    pub default_backup_every: Option<Duration>,
    pub journal_sync: JournalSync,
    /// Where `spec.image` may come from, and how big it may be.
    pub images: basera_image::ImagePolicy,
    /// What this node may hand out to running agents; `None` admits everything.
    pub capacity: Option<Capacity>,
    /// Told about every suspend, so a cluster can keep a durable copy (wired by `baserad`).
    pub snapshot_sink: Option<Arc<dyn SnapshotSink>>,
    /// The router this chunk talks to: relative snapshot URLs are its own. `None` outside a
    /// cluster.
    pub router: Option<String>,
    /// Where a single daemon keeps each suspended agent's snapshot. `None` keeps none; a
    /// cluster chunk leaves it `None` and uses `snapshot_sink`.
    pub snapshots: Option<Arc<dyn basera_snapshot::SnapshotStore>>,
    /// Exposed ports answer at `<slug>.<preview_domain>`; `None` serves them by path only.
    pub preview_domain: Option<String>,
    /// Seals env values in snapshot records; without it records keep only their names.
    pub snapshot_secret: Option<sealed::SnapshotSecret>,
    /// Encrypts snapshots and opens encrypted ones (RFC-0008); `None` writes them in the clear.
    pub snapshot_keys: Option<basera_snapshot::Keyring>,
    /// The root filesystem of root agents that name no image.
    pub root_image: Option<String>,
    /// The operator's own `policy.net` presets.
    pub presets: basera_policy::Presets,
    /// Warm slots booted at once while filling pools (RFC-0005); 0: the node's CPU count.
    pub warm_concurrency: usize,
    /// How long claims must pause before a pool refills ([`WARM_QUIET`] in the daemon).
    pub warm_quiet: Duration,
    /// The most a root agent may write outside its workspace, unless `spec.resources.rootDisk`
    /// says otherwise: its upper layer lives on an image of this size. 0: no limit.
    pub root_disk: u64,
    /// A cluster chunk's labels: a class placed off this chunk keeps no warm pool here. `None`
    /// outside a cluster, where placement doesn't apply.
    pub labels: Option<std::collections::BTreeMap<String, String>>,
    /// The devices agents may ask for (RFC-0007); `None` refuses every agent that asks.
    pub accelerators: Option<Arc<basera_platform::Inventory>>,
    /// Watches (`files/watch`) one agent may have open at once.
    pub max_watches: usize,
    /// The upstream proxies `spec.egressRoutes` may name.
    pub upstreams: route::Upstreams,
    /// The longest a watch stays open, and how long one that names no timeout does.
    pub watch_timeout: Duration,
    /// The most pipe attaches and port tunnels one agent may have open at once.
    pub max_streams: usize,
    /// The most live views of its display one agent may have open at once.
    pub display_views: usize,
    /// How long a live view stays open without input.
    pub display_view_idle: Duration,
    /// Where an agent's browser serves Chrome DevTools on its loopback (`devtools/...`).
    pub devtools_port: u16,
    /// CPU one agent's display may spend on OCR in any minute; more answer `429`.
    pub display_ocr_cpu: Duration,
    /// How deep under its directory a recursive watch follows directories.
    pub watch_max_depth: usize,
    /// Keeps the state dir's disk from filling; `None` never checks it.
    pub disk: Option<DiskGuard>,
}

/// [`AgentsConfig::max_watches`] in the daemon unless configured.
pub const MAX_WATCHES: usize = 32;
/// [`AgentsConfig::watch_timeout`] in the daemon unless configured.
pub const WATCH_TIMEOUT: Duration = Duration::from_secs(3600);
/// [`AgentsConfig::watch_max_depth`] in the daemon unless configured.
pub const WATCH_MAX_DEPTH: usize = 256;

/// [`AgentsConfig::max_streams`] in the daemon unless configured.
pub const MAX_STREAMS: usize = 64;
/// [`AgentsConfig::display_views`] in the daemon unless configured.
pub const DISPLAY_VIEWS: usize = 2;
/// [`AgentsConfig::display_view_idle`] in the daemon unless configured.
pub const DISPLAY_VIEW_IDLE: Duration = Duration::from_secs(30 * 60);
/// [`AgentsConfig::devtools_port`] in the daemon unless configured: Chrome's usual one.
pub const DEVTOOLS_PORT: u16 = 9222;
/// [`AgentsConfig::display_ocr_cpu`] in the daemon unless configured: a quarter of a core.
pub const DISPLAY_OCR_CPU: Duration = Duration::from_secs(15);
/// How long a suspend, delete or snapshot waits for the streams it ends to close.
const STREAMS_WAIT: Duration = Duration::from_secs(3);

/// [`AgentsConfig::root_disk`] in the daemon unless configured.
pub const ROOT_DISK: u64 = 10 << 30;
/// A root agent's upper-layer image is `disks/<tenant>/<uid>` plus this.
const ROOT_IMAGE_SUFFIX: &str = ".root.ext4";

pub use basera_core::cluster::{EPOCH_LABEL, UID_LABEL};
pub use housekeeping::{
    JanitorConfig, JanitorReport, Record, RestoreReport, RestoreRequest, Skipped, Warning,
    snapshot_key,
};
pub use named::{ForkSource, check_snapshot_name, fork_snapshot_name};
pub use recovery::Unassigned;
pub use space::{
    DISK_FLOOR, DISK_FLOOR_PERCENT, DISK_OVERCOMMIT, DiskGuard, DiskReport, DiskSpace, statvfs,
};

/// A suspended agent's state on this node, for whoever keeps snapshots; for a backup, a
/// running one's files.
#[derive(Debug, Clone)]
pub struct SuspendedAgent {
    pub tenant: String,
    pub name: String,
    pub uid: String,
    /// From `EPOCH_LABEL`; `None` for an agent no router placed.
    pub epoch: Option<i64>,
    /// From `UID_LABEL`: the agent's uid in the cluster, which fences its snapshots.
    pub cluster_uid: Option<String>,
    pub workspace: PathBuf,
    pub checkpoint: Option<PathBuf>,
    /// A root agent's upper layer: what it installed outside its workspace.
    pub layer: Option<PathBuf>,
}

/// Receives suspends. Must not block: the suspend has already happened and won't wait.
pub trait SnapshotSink: Send + Sync + std::fmt::Debug {
    fn suspended(&self, agent: SuspendedAgent);
    /// Agent `name` is about to start here; false refuses it (it was handed to another chunk).
    fn starting(&self, tenant: &str, name: &str) -> bool {
        let _ = (tenant, name);
        true
    }
    /// Uploads a backup of a running agent's files (RFC-0009), ranked as taken at `taken_ms`
    /// (Unix milliseconds), before its files were read. Without an override none is kept.
    fn backup(
        &self,
        agent: SuspendedAgent,
        taken_ms: i64,
    ) -> futures_util::future::BoxFuture<'static, BackupOutcome> {
        let _ = (agent, taken_ms);
        Box::pin(async { BackupOutcome::Failed("this node keeps no backups".into()) })
    }
    /// Where class `class`'s warm slots in `tenant` are restored from, through the cluster's
    /// routers. Without an override there is none here: a single daemon reads its own store.
    fn warm_source(
        &self,
        tenant: &str,
        class: &str,
    ) -> futures_util::future::BoxFuture<'static, Result<Option<WarmUrl>, String>> {
        let _ = (tenant, class);
        Box::pin(async { Ok(None) })
    }
    /// Uploads recorded frames (id, file) of agent `name`, placed at cluster uid `uid` and
    /// `epoch`, to the cluster's store. Without an override they stay on this node.
    fn upload_frames(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        epoch: i64,
        frames: Vec<(String, PathBuf)>,
    ) -> futures_util::future::BoxFuture<'static, Result<(), String>> {
        let _ = (tenant, name, uid, epoch, frames);
        Box::pin(async { Ok(()) })
    }
}

/// A download of a class's warm source: its URL (relative to the router), which save of the
/// snapshot it is, and the source agent's uid when the snapshot is sealed for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WarmUrl {
    pub url: String,
    pub snapshot: String,
    pub sealed_for: Option<String>,
}

/// How a backup upload ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackupOutcome {
    /// Recorded: it is the agent's durable copy now.
    Recorded,
    /// Not wanted: the agent moved or was deleted, or a newer snapshot was recorded.
    Skipped,
    Failed(String),
}

/// A node's share of the machine for agents, and how its agents count against it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Capacity {
    pub cpu_millis: u64,
    pub memory_bytes: u64,
    /// CPU handed out may exceed `cpu_millis` by this factor; memory never does.
    pub cpu_overcommit: f64,
    /// What an agent without `resources` counts as.
    pub default_cpu_millis: u64,
    pub default_memory_bytes: u64,
}

/// A node's capacity and what its running agents hold, as `GET /capacity` reports it.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CapacityReport {
    pub node: String,
    pub cpu_millis: u64,
    pub memory_bytes: u64,
    pub cpu_overcommit: f64,
    pub reserved_cpu_millis: u64,
    pub reserved_memory_bytes: u64,
    pub agents: usize,
    /// Each accelerator class: devices free, used and unavailable, and any condition.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub accelerators: Vec<basera_platform::accelerator::ClassStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk: Option<DiskReport>,
}

type Reservations = Arc<Mutex<HashMap<String, (u64, u64)>>>;

/// Held while an agent starts; dropped without `keep`, it gives the reservation back.
struct Reservation {
    all: Reservations,
    uid: String,
    kept: bool,
}

impl Reservation {
    fn keep(mut self) {
        self.kept = true;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if !self.kept
            && let Ok(mut r) = self.all.lock()
        {
            r.remove(&self.uid);
        }
    }
}

/// Devices reserved for a starting agent; dropped without `keep`, the agent holds what it held
/// before again (a sandbox from before a restart may still have those).
pub(super) struct DeviceHold {
    inventory: Option<Arc<basera_platform::Inventory>>,
    uid: String,
    pub held: basera_platform::Held,
    previous: Option<basera_platform::Held>,
    kept: bool,
}

impl DeviceHold {
    fn none(uid: &str) -> Self {
        Self {
            inventory: None,
            uid: uid.to_owned(),
            held: Default::default(),
            previous: None,
            kept: false,
        }
    }

    fn keep(mut self) {
        self.kept = true;
    }
}

impl Drop for DeviceHold {
    fn drop(&mut self) {
        if let (false, Some(inv)) = (self.kept || self.held.is_empty(), &self.inventory) {
            inv.put_back(&self.uid, self.previous.take());
        }
    }
}

/// The answer to an agent whose devices this node can't give it.
fn accelerators_unavailable(why: impl Into<String>) -> ApiErr {
    ApiErr::new(StatusCode::CONFLICT, "accelerators_unavailable", why)
}

/// What a suspend journals for an agent that keeps only its files because it holds devices.
const FILES_ONLY: &str =
    "agents with accelerators suspend with their files only: device memory isn't checkpointed";

/// When a tool call's journal entries must be on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum JournalSync {
    /// Before the call answers: nothing a caller saw can be lost.
    #[default]
    Always,
    /// In the background, batched over this window: calls don't wait for the disk, and a crash
    /// can lose about that much journal.
    Interval(Duration),
    /// Tool calls aren't journalled at all; phase changes still are. For a platform in front
    /// that keeps its own audit trail.
    Off,
}

impl std::fmt::Debug for AgentsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentsConfig")
            .field("state_dir", &self.state_dir)
            .field("runtimes", &self.runtimes.keys().collect::<Vec<_>>())
            .field("snapshots", &self.snapshots)
            .finish()
    }
}

#[derive(Debug, Clone, Copy)]
struct Park {
    since: Instant,
    /// Set when its owner froze it: calls stay refused, and this replaces the agent's own
    /// `suspend_after`.
    owner: Option<Duration>,
}

impl Park {
    fn idle() -> Self {
        Self {
            since: Instant::now(),
            owner: None,
        }
    }
}

/// A running agent.
pub struct Live {
    pub uid: String,
    pub tenant: String,
    pub name: String,
    pub runtime: Arc<dyn Isolator>,
    pub worker: WorkerId,
    pub layers: Layers,
    pub effective: Layer,
    pub workspace: PathBuf,
    /// The image's and class's environment, then the agent's own (replaced when its spec
    /// changes), then the gateway's, which nothing may override.
    env: Env,
    /// What the sandbox has now, as written in specs; `spec.resources` can be ahead of it.
    applied: Mutex<Resources>,
    limits: Mutex<ResourceLimits>,
    /// The root image as `reference@digest`; `None` for the host's directories.
    pub image: Option<String>,
    pub procs: procs::Table,
    /// What the sandbox was started with, so it can be restored in place.
    sandbox: SandboxSpec,
    /// Bumped when the sandbox is checkpointed and restored in place, so the watcher of the
    /// sandbox it replaced doesn't take that stop for a death.
    sandbox_gen: std::sync::atomic::AtomicU64,
    /// Stops with the agent: dropping it closes the agent's only way out.
    _gateway: Option<egress::Gateway>,
    /// What its gateway lets through; a spec change rewrites it.
    grants: egress::Grants,
    routes: route::Routes,
    idle: Duration,
    suspend_after: Duration,
    can_freeze: bool,
    restart: basera_api::RestartPolicy,
    /// Whether the sandbox is frozen, and since when. Locked to freeze or thaw, so a call
    /// never runs in a frozen sandbox.
    park: tokio::sync::Mutex<Option<Park>>,
    last_used: Mutex<Instant>,
    /// Wall-clock milliseconds of the last activity, for activity and usage.
    last_activity_ms: std::sync::atomic::AtomicI64,
    /// The counters at the last sample that judged its work; `None` until its first sample.
    last_counters: Mutex<Option<usage::Counters>>,
    /// Set while a thaw for a stream's input is on its way, so a burst of input asks once.
    waking: std::sync::atomic::AtomicBool,
    /// Terminal and pipe-attach programs running now, which a suspend ends like any process.
    programs: AtomicUsize,
    /// Unique per sandbox started on this node, so usage samples know which one they read.
    sandbox_id: u64,
    inflight: AtomicUsize,
    /// Set once the agent is being suspended, so a call its stop cuts short says why.
    pub suspending: std::sync::atomic::AtomicBool,
    /// Set once the agent is being deleted, for the same reason.
    pub deleting: std::sync::atomic::AtomicBool,
    /// Its open watches.
    pub watches: AtomicUsize,
    streams: Streams,
    /// Who may give its display input.
    pub(crate) control: Mutex<control::ControlState>,
    /// The last marked screenshot's marks, in display pixels, for clicks by mark.
    pub(crate) marks: Mutex<Option<Vec<basera_api::display::Mark>>>,
    /// The controller's token for the last screen shown; callers get a digest of it instead.
    pub(crate) shot_token: Mutex<Option<String>>,
    /// OCR CPU spent in the last minute: (when, milliseconds).
    pub(crate) ocr_cpu: Mutex<std::collections::VecDeque<(Instant, u64)>>,
    /// Its live views open now.
    pub(crate) views: AtomicUsize,
    /// Its display recording, when its spec asks for one.
    pub recorder: recording::Recorder,
}

/// The pipe attaches and port tunnels open on a sandbox: how many, and a bump each time the
/// sandbox is about to be checkpointed or stopped, which ends those open then.
#[derive(Debug)]
struct Streams {
    open: tokio::sync::watch::Sender<usize>,
    end: tokio::sync::watch::Sender<(u64, &'static str)>,
}

impl Default for Streams {
    fn default() -> Self {
        Self {
            open: tokio::sync::watch::channel(0).0,
            end: tokio::sync::watch::channel((0, "")).0,
        }
    }
}

/// One open pipe attach or port tunnel: counted against [`AgentsConfig::max_streams`], and
/// learns when it must end. Only its bytes keep the agent active.
#[derive(Debug)]
pub struct StreamSlot {
    live: Arc<Live>,
    seq: u64,
    /// A live view: counted against the agent's views, not its activity.
    view: bool,
}

impl StreamSlot {
    /// Tells when the sandbox is about to be checkpointed or stopped.
    pub fn ending(&self) -> Ending {
        Ending {
            end: self.live.streams.end.subscribe(),
            seq: self.seq,
        }
    }
}

/// When a stream must end ([`StreamSlot::ending`]).
#[derive(Debug)]
pub struct Ending {
    end: tokio::sync::watch::Receiver<(u64, &'static str)>,
    seq: u64,
}

impl Ending {
    /// Resolves, with the reason, once the stream must end; at once if it already must, so it
    /// can be raced against every wait, again and again.
    pub async fn wait(&mut self) -> &'static str {
        let seq = self.seq;
        let why = self.end.wait_for(|(n, _)| *n != seq).await.map(|v| v.1);
        match why {
            Ok(why) => why,
            Err(_) => std::future::pending().await,
        }
    }
}

impl Drop for StreamSlot {
    fn drop(&mut self) {
        self.live
            .streams
            .open
            .send_modify(|n| *n = n.saturating_sub(1));
        if self.view {
            self.live.views.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

#[derive(Debug, Default)]
struct Env {
    base: Vec<String>,
    agent: Mutex<Vec<String>>,
    gateway: Vec<String>,
}

/// `spec.env` as `KEY=VALUE`, in order.
fn agent_env(spec: &AgentSpec) -> Vec<String> {
    spec.env
        .iter()
        .filter_map(|e| e.value.as_ref().map(|v| format!("{}={v}", e.name)))
        .collect()
}

impl std::fmt::Debug for Live {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Live")
            .field("tenant", &self.tenant)
            .field("name", &self.name)
            .field("worker", &self.worker)
            .finish()
    }
}

/// Keeps an agent from being parked while a call is in flight.
#[derive(Debug)]
pub struct Busy<'a>(&'a Live);

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        self.0.touch();
        self.0.inflight.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Like [`Busy`], owning its agent: for work that outlives the call that started it, such as
/// a proxied connection's body.
#[derive(Debug)]
pub struct OwnedBusy(Arc<Live>);

impl Drop for OwnedBusy {
    fn drop(&mut self) {
        self.0.touch();
        self.0.inflight.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A terminal or pipe-attach program, counted among the agent's processes while it runs.
#[derive(Debug)]
pub struct Program(Arc<Live>);

impl Drop for Program {
    fn drop(&mut self) {
        self.0.programs.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Live {
    /// A slot for a new pipe attach or port tunnel, or `429 too_many_streams` past `max`.
    pub fn open_stream(self: &Arc<Self>, max: usize) -> Result<StreamSlot, ApiErr> {
        self.open_slot(max, None)
    }

    /// A slot for a live view of the display, or `429 too_many_views` past `views` of them. It
    /// doesn't keep the agent active: only the view's input does.
    pub fn open_view(self: &Arc<Self>, max: usize, views: usize) -> Result<StreamSlot, ApiErr> {
        let taken = self
            .views
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                (n < views).then_some(n + 1)
            })
            .is_ok();
        if !taken {
            return Err(ApiErr::new(
                StatusCode::TOO_MANY_REQUESTS,
                "too_many_views",
                format!("agent {} already has {views} live views open", self.name),
            ));
        }
        // Counted from here: dropping the slot, or failing to make one, gives it back.
        let r = self.open_slot(max, Some(()));
        if r.is_err() {
            self.views.fetch_sub(1, Ordering::SeqCst);
        }
        r
    }

    fn open_slot(self: &Arc<Self>, max: usize, view: Option<()>) -> Result<StreamSlot, ApiErr> {
        self.stopping()?;
        let mut taken = false;
        self.streams.open.send_if_modified(|n| {
            taken = *n < max;
            if taken {
                *n += 1;
            }
            taken
        });
        if !taken {
            return Err(ApiErr::new(
                StatusCode::TOO_MANY_REQUESTS,
                "too_many_streams",
                format!(
                    "agent {} already has {max} pipe attaches and port tunnels open",
                    self.name
                ),
            ));
        }
        let mut slot = StreamSlot {
            live: self.clone(),
            seq: self.streams.end.borrow().0,
            view: false,
        };
        // Again once counted: a stop that began meanwhile may have ended streams before this one.
        self.stopping()?;
        // A view's count is the slot's to give back only once the slot is made.
        slot.view = view.is_some();
        Ok(slot)
    }

    /// Refuses a new stream on an agent being suspended or deleted.
    fn stopping(&self) -> Result<(), ApiErr> {
        if self.deleting.load(Ordering::SeqCst) {
            return Err(ApiErr::not_found(format!(
                "agent {} was deleted",
                self.name
            )));
        }
        if self.suspending.load(Ordering::SeqCst) {
            return Err(ApiErr::new(
                StatusCode::CONFLICT,
                "agent_suspended",
                format!("agent {} is being suspended", self.name),
            ));
        }
        Ok(())
    }

    /// Ends the open pipe attaches and port tunnels, saying `why`, and waits a little for them
    /// to close: their programs and connections can't outlive the sandbox they reach into.
    pub(crate) async fn end_streams(&self, why: &'static str) {
        // Always, so a stream counted just after this reads its end too.
        self.streams.end.send_modify(|(n, w)| {
            *n += 1;
            *w = why;
        });
        let mut open = self.streams.open.subscribe();
        let _ = tokio::time::timeout(STREAMS_WAIT, open.wait_for(|n| *n == 0)).await;
    }

    /// The environment new commands get.
    pub fn env(&self) -> Vec<String> {
        let mut env = self.env.base.clone();
        if let Ok(a) = self.env.agent.lock() {
            env.extend(a.iter().cloned());
        }
        env.extend(self.env.gateway.iter().cloned());
        env
    }

    fn set_agent_env(&self, env: Vec<String>) {
        if let Ok(mut a) = self.env.agent.lock() {
            *a = env;
        }
    }

    #[cfg(test)]
    pub(crate) fn busy_count(&self) -> usize {
        self.inflight.load(Ordering::SeqCst)
    }

    pub(crate) fn program(self: &Arc<Self>) -> Program {
        self.programs.fetch_add(1, Ordering::SeqCst);
        Program(self.clone())
    }

    pub fn busy_owned(self: &Arc<Self>) -> OwnedBusy {
        self.inflight.fetch_add(1, Ordering::SeqCst);
        self.touch();
        OwnedBusy(self.clone())
    }

    /// Marks the agent active now: a call, bytes on a stream, or work a sample saw.
    pub fn touch(&self) {
        if let Ok(mut t) = self.last_used.lock() {
            *t = Instant::now();
        }
        self.last_activity_ms
            .store(usage::now_ms(), Ordering::Relaxed);
    }

    /// [`Self::touch`] for bytes on an open stream: at most once a second, so it stays an
    /// atomic load per chunk.
    pub(crate) fn active(&self) {
        // Within half the idle timeout too, so a stream that keeps moving is never idle.
        let every = (self.idle.as_millis() / 2).min(1000) as u64;
        let last = self.last_activity_ms.load(Ordering::Relaxed);
        if usage::now_ms().abs_diff(last) >= every {
            self.touch();
        }
    }

    /// Whether the sandbox worked since the last sample that could tell, by `now`'s counters;
    /// `None` when this sample can't tell yet.
    fn worked(&self, now: usage::Counters, cpu_millis: u64) -> Option<bool> {
        let mut last = self.last_counters.lock().ok()?;
        let Some(prev) = last.as_ref() else {
            // The first sample of this sandbox: its start already counted as activity.
            *last = Some(now);
            return None;
        };
        // An agent that idles within a second is judged on shorter windows.
        let window = (self.idle / 2).min(Duration::from_secs(1));
        let w = usage::worked(prev, &now, cpu_millis, window)?;
        *last = Some(now);
        Some(w)
    }

    fn runs_programs(&self) -> bool {
        self.procs.busy() > 0 || self.programs.load(Ordering::SeqCst) > 0
    }

    /// Whether a suspend would end a process it runs: it has one and can't keep its memory.
    fn would_lose_processes(&self) -> bool {
        !self.keeps_memory() && self.runs_programs()
    }

    /// Bytes `(rx, tx)` through the agent's egress gateway since this sandbox started.
    pub fn traffic(&self) -> (u64, u64) {
        self._gateway
            .as_ref()
            .map(|g| g.traffic.totals())
            .unwrap_or_default()
    }

    pub fn busy(&self) -> Busy<'_> {
        self.inflight.fetch_add(1, Ordering::SeqCst);
        self.touch();
        Busy(self)
    }

    /// Whether a suspend keeps its memory: its runtime checkpoints and it holds no devices.
    fn keeps_memory(&self) -> bool {
        self.runtime.capabilities().checkpoint == basera_core::Checkpoint::Memory
            && self.sandbox.accelerators.is_empty()
    }

    fn idle_for(&self) -> Duration {
        self.last_used
            .lock()
            .map(|t| t.elapsed())
            .unwrap_or_default()
    }
}

/// One write for an agent the server resolved, never one a caller named.
enum Write {
    Event {
        tenant: String,
        name: String,
        uid: String,
        event_type: &'static str,
        principal: String,
        payload: Value,
    },
    Status {
        tenant: String,
        name: String,
        status: Value,
    },
}

struct Entry {
    /// `None` is a flush: acknowledged once everything queued before it is durable.
    write: Option<Write>,
    /// Signalled once the write is durable; `None` for writes nobody waits on.
    done: Option<tokio::sync::oneshot::Sender<()>>,
}

/// Group commit for an agent's journal entries and status changes: writes that arrive while a
/// batch is being committed go into the next one, so concurrent calls share one transaction
/// and one fsync, and all writes keep their order. A caller that waits still waits until its
/// write is durable, which is what makes "journalled before it runs" hold.
#[derive(Clone)]
struct Journal {
    tx: tokio::sync::mpsc::Sender<Entry>,
    sync: JournalSync,
}

const JOURNAL_BATCH: usize = 256;

impl Journal {
    fn start(store: Arc<Store>, sync: JournalSync) -> Self {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Entry>(4096);
        spawn_critical("journal", async move {
            while let Some(first) = rx.recv().await {
                // Nobody waits in interval mode, so gathering a window costs no caller anything;
                // whatever queued meanwhile is then written in full, so the delay stays one window.
                let interval = matches!(sync, JournalSync::Interval(_));
                if let JournalSync::Interval(window) = sync
                    && first.write.is_some()
                {
                    tokio::time::sleep(window).await;
                }
                let mut pending = vec![first];
                while interval || pending.len() < JOURNAL_BATCH {
                    match rx.try_recv() {
                        Ok(e) => pending.push(e),
                        Err(_) => break,
                    }
                }
                let mut rest = pending.into_iter().peekable();
                while rest.peek().is_some() {
                    let batch: Vec<Entry> = rest.by_ref().take(JOURNAL_BATCH).collect();
                    let store = store.clone();
                    let (writes, acks): (Vec<_>, Vec<_>) =
                        batch.into_iter().map(|e| (e.write, e.done)).unzip();
                    let writes: Vec<Write> = writes.into_iter().flatten().collect();
                    crate::metrics::get()
                        .journal_batch
                        .observe(writes.len() as f64);
                    let committing = Instant::now();
                    let r = tokio::task::spawn_blocking(move || {
                        let items: Vec<BatchItem<'_>> = writes
                            .iter()
                            .map(|w| match w {
                                Write::Event {
                                    tenant,
                                    name,
                                    uid,
                                    event_type,
                                    principal,
                                    payload,
                                } => BatchItem::Event(NewEvent {
                                    key: Key {
                                        tenant,
                                        group: GROUP,
                                        kind: AGENT,
                                        name,
                                    },
                                    uid,
                                    event_type,
                                    principal,
                                    payload,
                                }),
                                Write::Status {
                                    tenant,
                                    name,
                                    status,
                                } => BatchItem::Status {
                                    key: Key {
                                        tenant,
                                        group: GROUP,
                                        kind: AGENT,
                                        name,
                                    },
                                    status: status.clone(),
                                    principal: CONTROLLER,
                                    check: check_phase,
                                },
                            })
                            .collect();
                        store.commit_batch(items)
                    })
                    .await;
                    crate::metrics::get()
                        .journal_commit
                        .observe(committing.elapsed().as_secs_f64());
                    match r {
                        Ok(Ok(results)) => {
                            for e in results.into_iter().filter_map(|r| r.err()) {
                                tracing::warn!(error = %e, "status update refused");
                            }
                        }
                        Ok(Err(e)) => tracing::warn!(error = %e, "journal commit failed"),
                        Err(e) => tracing::warn!(error = %e, "journal task failed"),
                    }
                    for a in acks.into_iter().flatten() {
                        let _ = a.send(());
                    }
                }
            }
        });
        Self { tx, sync }
    }

    async fn submit(&self, write: Write, wait: bool) {
        let (done, rx) = tokio::sync::oneshot::channel();
        if self
            .tx
            .send(Entry {
                write: Some(write),
                done: wait.then_some(done),
            })
            .await
            .is_ok()
            && wait
        {
            let _ = rx.await;
        }
    }

    /// Returns once everything queued so far is durable.
    async fn flush(&self) {
        let (done, rx) = tokio::sync::oneshot::channel();
        if self
            .tx
            .send(Entry {
                write: None,
                done: Some(done),
            })
            .await
            .is_ok()
        {
            let _ = rx.await;
        }
    }

    async fn append(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        event_type: &'static str,
        principal: &str,
        payload: Value,
    ) {
        let write = Write::Event {
            tenant: tenant.to_owned(),
            name: name.to_owned(),
            uid: uid.to_owned(),
            event_type,
            principal: principal.to_owned(),
            payload,
        };
        match self.sync {
            JournalSync::Off => {}
            JournalSync::Always => self.submit(write, true).await,
            JournalSync::Interval(_) => self.submit(write, false).await,
        }
    }

    /// Queues a phase change. With `wait`, returns once it is durable.
    async fn phase(
        &self,
        tenant: &str,
        name: &str,
        phase: Phase,
        worker: Option<String>,
        message: Option<String>,
        wait: bool,
    ) {
        self.status(
            tenant,
            name,
            AgentStatus {
                phase,
                worker,
                snapshot: None,
                message,
                resources: None,
                image: None,
                accelerators: None,
            },
            wait,
        )
        .await;
    }

    async fn status(&self, tenant: &str, name: &str, status: AgentStatus, wait: bool) {
        let Ok(status) = serde_json::to_value(status) else {
            return;
        };
        self.submit(
            Write::Status {
                tenant: tenant.to_owned(),
                name: name.to_owned(),
                status,
            },
            wait,
        )
        .await;
    }
}

/// A phase message as a metric label: one of the fixed reasons, never free text such as an
/// error message, which would make the label unbounded.
fn reason_label(message: Option<&str>) -> &'static str {
    match message {
        None => "",
        Some("idle") => "idle",
        Some("suspended by owner" | "frozen by owner") => "owner",
        Some("suspended to make room") => "room",
        Some("frozen too long") => "frozen_too_long",
        Some("the daemon restarted") => "restart",
        Some("thaw failed") => "thaw_failed",
        Some("daemon stopping") => "shutdown",
        Some("sandbox exited: OOMKilled") => "oom_killed",
        Some(m) if m.starts_with("sandbox exited") => "crashed",
        Some(_) => "error",
    }
}

/// A runtime's name for metric labels: its tier, `light` or `gvisor`.
// Specs name their own upstreams, so only configured ones become label values.
fn egress_via_label(via: Option<&str>, upstreams: &route::Upstreams) -> String {
    match via {
        None => "direct".into(),
        Some(v) if upstreams.contains_key(v) => v.into(),
        Some(_) => "unknown".into(),
    }
}

fn runtime_label(rt: &dyn Isolator) -> String {
    serde_json::to_value(rt.capabilities().tier)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default()
}

pub struct AgentManager {
    store: Arc<Store>,
    journal: Journal,
    cfg: AgentsConfig,
    live: Mutex<HashMap<String, Arc<Live>>>,
    /// (tenant, name) → uid of running agents, so a call to one skips the database.
    by_name: Mutex<HashMap<(String, String), String>>,
    starting: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Set for an agent deleted while its start runs, so the start stops pulling and cleans up.
    deleted_starts: Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>,
    images: basera_image::ImageStore,
    /// Itself, so a sandbox's death watcher can outlive the call that started it.
    me: std::sync::Weak<AgentManager>,
    /// Restarts after a sandbox died: (count, when), for backoff.
    restarts: Mutex<HashMap<String, (u32, Instant)>>,
    /// Agents held `Failed` by `restartPolicy: Never`, with the generation that failed.
    held: Mutex<HashMap<String, Option<i64>>>,
    /// Restarts for `restartPolicy: Always`, carried out by the background loop.
    restart_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
    restart_rx: Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<(String, String)>>>,
    /// (cpu millis, memory bytes) held by each running agent, against `cfg.capacity`.
    reserved: Reservations,
    snaps: housekeeping::Snapshots,
    /// Activity and usage per agent.
    usage: usage::Usage,
    named: named::Named,
    /// Booted sandboxes waiting for agents of their class (RFC-0005).
    warm: warm::Pools,
    /// Backups of running agents (RFC-0009).
    backups: recovery::Backups,
    /// Images pulled at start, which the janitor keeps so the first agent on one never pulls it.
    prefetched: Mutex<Vec<String>>,
    /// Agents whose owner last asked for `Frozen`, so setting them `Running` again starts them
    /// at once even after they were suspended.
    owner_frozen: Mutex<std::collections::HashSet<String>>,
    #[cfg(test)]
    after_awake: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
}

/// Runs a task the daemon can't work without. If it ever panics the process exits, so the
/// service manager restarts the daemon instead of leaving it half alive.
fn spawn_critical(
    name: &'static str,
    task: impl std::future::Future<Output = ()> + Send + 'static,
) {
    let handle = tokio::spawn(task);
    tokio::spawn(async move {
        if let Err(e) = handle.await
            && e.is_panic()
        {
            tracing::error!(
                task = name,
                "a critical task panicked; exiting so the daemon is restarted"
            );
            std::process::exit(70);
        }
    });
}

/// Runtime trace entries one agent may write to its journal each second.
const TRACE_PER_SECOND: u32 = 200;
/// Longest program, argument or address a trace entry keeps, and the most arguments: the
/// sandbox chooses them, so they bound what it can make the journal store.
const TRACE_FIELD: usize = 256;
const TRACE_ARGS: usize = 16;

fn clip(s: &mut String) {
    if s.len() > TRACE_FIELD {
        let mut end = TRACE_FIELD;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        s.truncate(end);
    }
}

fn clipped(mut ev: basera_platform::TraceEvent) -> basera_platform::TraceEvent {
    use basera_platform::TraceEvent;
    match &mut ev {
        TraceEvent::Exec { program, args, .. } => {
            clip(program);
            args.truncate(TRACE_ARGS);
            args.iter_mut().for_each(clip);
        }
        TraceEvent::Connect { program, dst, .. } => {
            clip(program);
            clip(dst);
        }
        TraceEvent::Exit { .. } | TraceEvent::Dropped { .. } => {}
    }
    ev
}

fn next_sandbox_id() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Restart backoff after the `n`th death in a row: 1 s doubling to 5 min, like a kubelet.
fn backoff(n: u32) -> Duration {
    Duration::from_secs(1u64 << n.min(9)).min(Duration::from_secs(300))
}

#[cfg(test)]
pub(crate) fn backoff_for_tests(n: u32) -> Duration {
    backoff(n)
}

fn running_as_root() -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata("/proc/self").is_ok_and(|m| m.uid() == 0)
    }
    #[cfg(not(unix))]
    {
        false
    }
}

impl std::fmt::Debug for AgentManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentManager")
            .field("cfg", &self.cfg)
            .finish()
    }
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, ApiErr> + Send + 'static,
) -> Result<T, ApiErr> {
    tokio::task::spawn_blocking(f).await?
}

pub use basera_core::quantity::{parse_cpu, parse_duration, parse_memory};

fn limits(class: Option<&Resources>, agent: Option<&Resources>) -> Result<ResourceLimits, ApiErr> {
    let cpu = agent
        .and_then(|r| r.cpu.as_deref())
        .or(class.and_then(|r| r.cpu.as_deref()));
    let mem = agent
        .and_then(|r| r.memory.as_deref())
        .or(class.and_then(|r| r.memory.as_deref()));
    let bad = |what: &str, v: &str| ApiErr::invalid(format!("cannot parse {what} {v:?}"), vec![]);
    let cpu_millis = cpu
        .map(|c| parse_cpu(c).ok_or_else(|| bad("cpu", c)))
        .transpose()?;
    let memory_bytes = mem
        .map(|m| parse_memory(m).ok_or_else(|| bad("memory", m)))
        .transpose()?;
    // Any limit brings a pid limit too, so a fork bomb hits the cgroup, not the host.
    let pids = (cpu_millis.is_some() || memory_bytes.is_some()).then_some(4096);
    Ok(ResourceLimits {
        cpu_millis,
        memory_bytes,
        pids,
    })
}

/// The resources an agent runs with: its own, else its class's, field by field.
fn effective_resources(class: Option<&Resources>, agent: Option<&Resources>) -> Resources {
    let pick =
        |f: fn(&Resources) -> Option<&String>| agent.and_then(f).or(class.and_then(f)).cloned();
    Resources {
        cpu: pick(|r| r.cpu.as_ref()),
        memory: pick(|r| r.memory.as_ref()),
        disk: pick(|r| r.disk.as_ref()),
        root_disk: pick(|r| r.root_disk.as_ref()),
        accelerators: agent
            .map(|r| &r.accelerators)
            .filter(|a| !a.is_empty())
            .or(class.map(|r| &r.accelerators))
            .cloned()
            .unwrap_or_default(),
    }
}

/// The size to give a root agent's upper-layer image: what it asks for, but never less than the
/// image it already has (a root disk never shrinks, so lowering the default can't stop agents
/// starting), and for a fresh image, room for the layer moved onto it (from before root disks,
/// or a restored snapshot) with a quarter and 64 MiB to spare.
/// Where a checkpoint keeps the agent's running processes, so a restore can follow them again.
const PARKED_PROCS: &str = "procs.json";

/// Before a checkpoint: running processes the runtime can reattach to are set aside, so their
/// commands stopping with the sandbox isn't reported as their end.
fn park_procs(live: &Live) -> Vec<procs::Saved> {
    live.procs
        .all()
        .iter()
        .filter_map(|p| {
            let s = p.save()?;
            p.parking.store(true, Ordering::SeqCst);
            Some(s)
        })
        .collect()
}

fn saved_procs(live: &Live) -> Vec<procs::Saved> {
    live.procs.all().iter().filter_map(|p| p.save()).collect()
}

/// The checkpoint failed: the processes are as they were, killed with the sandbox when
/// `stopped`, or still running and followed as before.
fn unpark_procs(live: &Live, parked: &[procs::Saved], stopped: bool) {
    for s in parked {
        if let Some(p) = live.procs.get(&s.id) {
            p.parking.store(false, Ordering::SeqCst);
            if stopped {
                p.finish(procs::State::Killed, None);
            }
        }
    }
}

/// The transparent resolver's answers, in a checkpoint: a restored agent (or a fork) keeps
/// connecting to addresses it resolved before, and those must still be named.
const EGRESS_NAMES: &str = "egress-names.json";

fn write_names(dir: &std::path::Path, gateway: Option<&egress::Gateway>) -> std::io::Result<()> {
    match gateway.and_then(|g| g.names.as_ref()) {
        Some(names) => std::fs::write(dir.join(EGRESS_NAMES), names.save()),
        None => Ok(()),
    }
}

fn read_names(dir: &std::path::Path, gateway: Option<&egress::Gateway>) {
    let Some(names) = gateway.and_then(|g| g.names.as_ref()) else {
        return;
    };
    // The map is bounded; so is what a checkpoint may hand it.
    if let Ok(f) = std::fs::File::open(dir.join(EGRESS_NAMES)) {
        let mut buf = Vec::new();
        if std::io::Read::read_to_end(&mut std::io::Read::take(f, 4 << 20), &mut buf).is_ok() {
            names.load(&buf);
        }
    }
}

/// The hostname a checkpoint's agent comes back with (a claimed slot's, not its own name).
const HOSTNAME: &str = "hostname.json";

#[derive(serde::Serialize, serde::Deserialize)]
struct SavedHostname {
    uid: String,
    hostname: String,
}

fn write_hostname(dir: &std::path::Path, uid: &str, sandbox: &SandboxSpec) -> std::io::Result<()> {
    let Some(hostname) = sandbox.hostname.clone() else {
        return Ok(());
    };
    let saved = SavedHostname {
        uid: uid.to_owned(),
        hostname,
    };
    std::fs::write(dir.join(HOSTNAME), serde_json::to_vec(&saved)?)
}

/// None for another agent's checkpoint: a fork names itself.
fn read_hostname(dir: &std::path::Path, uid: &str) -> Option<String> {
    let f = std::fs::File::open(dir.join(HOSTNAME)).ok()?;
    let mut buf = Vec::new();
    std::io::Read::read_to_end(&mut std::io::Read::take(f, 4 << 10), &mut buf).ok()?;
    let saved: SavedHostname = serde_json::from_slice(&buf).ok()?;
    (saved.uid == uid && AgentName::new(&saved.hostname).is_ok()).then_some(saved.hostname)
}

fn write_parked(dir: &std::path::Path, parked: &[procs::Saved]) -> std::io::Result<()> {
    if parked.is_empty() {
        return Ok(());
    }
    std::fs::write(dir.join(PARKED_PROCS), serde_json::to_vec(parked)?)
}

fn read_parked(dir: &std::path::Path) -> Vec<procs::Saved> {
    std::fs::read(dir.join(PARKED_PROCS))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

/// Beside a memory checkpoint: the memory it holds, and the limit and size it ran with.
const PARKED_MEMORY: &str = "memory.json";

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct ParkedMemory {
    used: u64,
    limit: Option<u64>,
    size: Option<String>,
}

fn read_parked_memory(dir: &std::path::Path) -> Option<ParkedMemory> {
    serde_json::from_slice(&std::fs::read(dir.join(PARKED_MEMORY)).ok()?).ok()
}

fn driver_err(e: std::io::Error) -> basera_platform::PlatformError {
    basera_platform::PlatformError::Driver(e.to_string())
}

fn root_disk_size(want: u64, image_len: Option<u64>, carried: u64) -> u64 {
    match image_len {
        Some(have) => want.max(have),
        None if carried > 0 => want.max(carried + carried / 4 + (64 << 20)),
        None => want,
    }
}

/// `rootDisk` in bytes, or `default` when unset; 0 is no limit.
fn root_disk_bytes(r: &Resources, default: u64) -> Result<u64, ApiErr> {
    match r.root_disk.as_deref() {
        None => Ok(default),
        Some(d) => parse_memory(d)
            .ok_or_else(|| ApiErr::invalid(format!("cannot parse rootDisk {d:?}"), vec![])),
    }
}

/// `disk` in bytes.
fn disk_bytes(r: &Resources) -> Result<Option<u64>, ApiErr> {
    r.disk
        .as_deref()
        .map(|d| {
            parse_memory(d)
                .ok_or_else(|| ApiErr::invalid(format!("cannot parse disk {d:?}"), vec![]))
        })
        .transpose()
}

/// Whether this host can enforce `spec.resources.disk`.
#[cfg(target_os = "linux")]
pub fn disk_supported() -> bool {
    disk::supported()
}

/// [`disk_supported`] on any OS: false off Linux.
pub fn disk_supported_here() -> bool {
    #[cfg(target_os = "linux")]
    return disk::supported();
    #[cfg(not(target_os = "linux"))]
    false
}

/// Sets up the workspace's size limit, or refuses where it can't be enforced.
async fn ensure_disk(workspace: PathBuf, image: PathBuf, bytes: u64) -> Result<(), ApiErr> {
    #[cfg(target_os = "linux")]
    {
        tokio::task::spawn_blocking(move || disk::ensure(&workspace, &image, bytes))
            .await
            .map_err(ApiErr::internal)?
            .map_err(|e| match e {
                disk::DiskError::Unsupported(m) => {
                    ApiErr::new(StatusCode::UNPROCESSABLE_ENTITY, "disk_unsupported", m)
                }
                disk::DiskError::Invalid(m) => ApiErr::invalid(m, vec![]),
                disk::DiskError::Failed(m) => {
                    ApiErr::new(StatusCode::SERVICE_UNAVAILABLE, "disk_failed", m)
                }
            })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (workspace, image, bytes);
        Err(ApiErr::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "disk_unsupported",
            "spec.resources.disk needs a Linux host",
        ))
    }
}

/// Managers of this process, so shutdown can flush their journals.
fn managers() -> &'static Mutex<Vec<std::sync::Weak<AgentManager>>> {
    static M: std::sync::OnceLock<Mutex<Vec<std::sync::Weak<AgentManager>>>> =
        std::sync::OnceLock::new();
    M.get_or_init(Mutex::default)
}

/// Makes every queued journal entry durable; called once the server stops taking requests.
pub async fn flush_all() {
    for m in all_managers() {
        m.journal.flush().await;
    }
}

fn all_managers() -> Vec<Arc<AgentManager>> {
    managers()
        .lock()
        .map(|m| m.iter().filter_map(std::sync::Weak::upgrade).collect())
        .unwrap_or_default()
}

/// A clean stop: running agents whose runtime keeps memory across a checkpoint (and, on a
/// cluster chunk, every running agent) are suspended in parallel within `grace`, so they come
/// back with their processes and memory, or wake elsewhere from the snapshot; then the journal
/// is flushed. Other agents keep their files as always.
pub async fn shutdown_all(grace: Duration) {
    for m in all_managers() {
        let keep: Vec<String> = m
            .live
            .lock()
            .map(|l| {
                l.values()
                    // In a cluster every agent is suspended, so its snapshot outlives this
                    // chunk; alone, only runtimes that keep memory gain from it.
                    .filter(|a| {
                        m.cfg.snapshot_sink.is_some()
                            || a.runtime.capabilities().checkpoint
                                == basera_core::Checkpoint::Memory
                    })
                    .map(|a| a.uid.clone())
                    .collect()
            })
            .unwrap_or_default();
        if !keep.is_empty() {
            tracing::info!(
                agents = keep.len(),
                "checkpointing running agents before stopping"
            );
            let all = futures_util::future::join_all(
                keep.iter().map(|uid| m.suspend(uid, "daemon stopping")),
            );
            if tokio::time::timeout(grace, all).await.is_err() {
                tracing::warn!("checkpoints did not finish within the grace period");
            }
        }
        m.stop_warm().await;
        m.journal.flush().await;
    }
}

impl AgentManager {
    pub fn new(store: Arc<Store>, cfg: AgentsConfig) -> Arc<Self> {
        let m = Self::build(store, cfg);
        if let Ok(mut all) = managers().lock() {
            all.retain(|w| w.strong_count() > 0);
            all.push(Arc::downgrade(&m));
        }
        m
    }

    fn build(store: Arc<Store>, cfg: AgentsConfig) -> Arc<Self> {
        let (restart_tx, restart_rx) = tokio::sync::mpsc::unbounded_channel();
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            restarts: Mutex::default(),
            held: Mutex::default(),
            restart_tx,
            restart_rx: Mutex::new(Some(restart_rx)),
            reserved: Arc::default(),
            journal: Journal::start(store.clone(), cfg.journal_sync),
            images: basera_image::ImageStore::new(
                cfg.state_dir.join("images"),
                cfg.images.clone(),
                running_as_root(),
            ),
            store,
            cfg,
            live: Mutex::default(),
            by_name: Mutex::default(),
            starting: Mutex::default(),
            deleted_starts: Mutex::default(),
            snaps: housekeeping::Snapshots::default(),
            usage: usage::Usage::default(),
            named: named::Named::default(),
            warm: warm::Pools::default(),
            backups: recovery::Backups::default(),
            prefetched: Mutex::default(),
            owner_frozen: Mutex::default(),
            #[cfg(test)]
            after_awake: Mutex::default(),
        })
    }

    /// How usage is sampled and exported; set before `run_background`.
    pub fn configure_usage(&self, cfg: usage::UsageConfig) {
        self.usage.configure(cfg);
    }

    /// One agent's activity and usage, sampled now if it is running. Never starts it.
    pub async fn stats(&self, tenant: &str, name: &str) -> Result<usage::AgentStats, ApiErr> {
        let uid = self
            .by_name
            .lock()
            .ok()
            .and_then(|m| m.get(&(tenant.to_owned(), name.to_owned())).cloned());
        let uid = match uid {
            Some(uid) => uid,
            None => match self.get(tenant, AGENT, name).await? {
                Some(o) => o.metadata.uid.unwrap_or_default(),
                None => return Err(ApiErr::not_found(format!("agent {name} not found"))),
            },
        };
        if let Some(l) = self.get_live(&uid) {
            self.sample(&l, true).await;
        }
        let mut stats = self.usage.stats(&uid);
        let dir = self.recording_dir(tenant, &uid);
        stats.recording_bytes = tokio::task::spawn_blocking(move || recording::size_of(&dir))
            .await
            .ok()
            .filter(|b| *b > 0);
        Ok(stats)
    }

    /// Marks a running agent active now, for code that serves it outside a tool call (a
    /// terminal, a port forward). An agent that isn't running stays as it is.
    pub fn touch(&self, tenant: &str, name: &str) {
        let uid = self
            .by_name
            .lock()
            .ok()
            .and_then(|m| m.get(&(tenant.to_owned(), name.to_owned())).cloned());
        if let Some(l) = uid.and_then(|u| self.get_live(&u)) {
            l.touch();
        }
    }

    /// Bytes in use on the agent's workspace and root disks; `None` when it has neither.
    async fn disk_in_use(&self, l: &Live) -> Option<u64> {
        #[cfg(target_os = "linux")]
        {
            let (ws, root) = (l.workspace.clone(), self.overlay_dir(&l.tenant, &l.uid));
            tokio::task::spawn_blocking(move || match (disk::used(&ws), disk::used(&root)) {
                (None, None) => None,
                (a, b) => Some(a.unwrap_or(0) + b.unwrap_or(0)),
            })
            .await
            .unwrap_or(None)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = l;
            None
        }
    }

    /// The last sample of a sandbox about to stop, so none of its usage is lost.
    async fn retire(&self, l: &Live) {
        self.sample(l, false).await;
        self.usage.stopped(&l.uid, l.sandbox_id);
    }

    /// Reads a sandbox's usage into the totals. With `if_live`, a sandbox that stopped while
    /// it was read is left out: its last sample was taken when it stopped.
    async fn sample(&self, l: &Live, if_live: bool) {
        let (stats, (rx, tx), _) = self.check_work(l).await;
        let stats = stats.unwrap_or_default();
        let disk_bytes = self.disk_in_use(l).await;
        if if_live
            && !self
                .get_live(&l.uid)
                .is_some_and(|now| std::ptr::eq(&*now, l))
        {
            return;
        }
        self.usage.record(
            &l.uid,
            &l.tenant,
            &l.name,
            usage::Sample {
                stats,
                rx,
                tx,
                disk_bytes,
                last_activity_ms: l.last_activity_ms.load(Ordering::Relaxed),
                sandbox: l.sandbox_id,
            },
        );
    }

    /// Reads a sandbox's counters and marks it active on work, a call in flight, or a process a
    /// suspend would end. The verdict is `Some(false)` only for a window long enough to tell.
    async fn check_work(
        &self,
        l: &Live,
    ) -> (
        Result<basera_platform::SandboxStats, basera_platform::PlatformError>,
        (u64, u64),
        Option<bool>,
    ) {
        let stats = l.runtime.stats(&l.worker).await;
        let (rx, tx) = l.traffic();
        let now = usage::Counters {
            at: Instant::now(),
            cpu_usec: stats.as_ref().ok().map(|s| s.cpu_usage_usec),
            rx,
            tx,
        };
        // A quiet process or a silent stream isn't activity; the CPU and bytes they move are.
        let worked = l.worked(now, self.usage.config().active_cpu_millis);
        // Without a CPU reading a running process is the only evidence of work, so it counts.
        let blind = now.cpu_usec.is_none() && l.runs_programs();
        if worked == Some(true)
            || blind
            || l.inflight.load(Ordering::SeqCst) > 0
            || l.would_lose_processes()
        {
            l.touch();
        }
        (stats, (rx, tx), worked)
    }

    /// Thaws a frozen agent before a call uses it, and marks it used, so the reaper cannot
    /// freeze it between this check and the call (freezing needs a full idle period). The call
    /// counts as in flight before the park lock is released, so an owner's freeze suspends instead.
    async fn awake(&self, l: Arc<Live>) -> Result<(Arc<Live>, OwnedBusy), ApiErr> {
        let park = l.park.lock().await;
        // Its spec, not the park, decides: a call may come before the owner's thaw is applied.
        if park.is_some_and(|p| p.owner.is_some()) {
            self.startable(&l.tenant, &l.name).await?;
        }
        let busy = l.busy_owned();
        self.thaw_locked(&l, park).await?;
        Ok((l, busy))
    }

    /// [`Self::awake`] once the park lock is held.
    async fn thaw_locked(
        &self,
        l: &Arc<Live>,
        mut park: tokio::sync::MutexGuard<'_, Option<Park>>,
    ) -> Result<(), ApiErr> {
        if park.is_some() {
            let thawing = Instant::now();
            let thawed = l.runtime.thaw(&l.worker).await;
            crate::metrics::get().start(
                &runtime_label(l.runtime.as_ref()),
                "thaw",
                thawing.elapsed(),
            );
            crate::metrics::get().transition("Running", "thaw");
            if let Err(e) = thawed {
                drop(park);
                // A caller may hold the start gate here.
                self.suspend_now(&l.uid, "thaw failed").await;
                return Err(ApiErr::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "thaw_failed",
                    e.to_string(),
                ));
            }
            *park = None;
            // The sandbox is running again. Recording that is queued, not awaited, so it shares
            // the call's own tool_call commit instead of delaying it; the queue keeps order.
            self.journal
                .phase(
                    &l.tenant,
                    &l.name,
                    Phase::Running,
                    Some(l.worker.0.clone()),
                    None,
                    false,
                )
                .await;
        }
        l.touch();
        drop(park);
        Ok(())
    }

    /// Marks input on an open stream as activity and thaws the agent if it was frozen. The
    /// input itself goes on meanwhile: a frozen sandbox holds it until the thaw.
    pub(crate) fn stream_input(self: &Arc<Self>, l: &Arc<Live>) {
        // Touched before the check: a freeze that missed the touch is seen as frozen below.
        l.active();
        // Only the agent's current sandbox: one being stopped ends its streams instead.
        if l.park.try_lock().map_or(true, |p| p.is_some())
            && self
                .get_live(&l.uid)
                .is_some_and(|now| Arc::ptr_eq(&now, l))
            && !l.waking.swap(true, Ordering::SeqCst)
        {
            // Not awaited: a snapshot can hold the park lock for minutes, and the stream must
            // still read its output and its end meanwhile.
            let (me, l) = (self.clone(), l.clone());
            tokio::spawn(async move {
                let park = l.park.lock().await;
                // Again under the lock: a suspend may have replaced the sandbox while it waited.
                // Input never thaws one its owner froze.
                if me.get_live(&l.uid).is_some_and(|now| Arc::ptr_eq(&now, &l))
                    && park.is_none_or(|p| p.owner.is_none())
                {
                    let _ = me.thaw_locked(&l, park).await;
                }
                l.waking.store(false, Ordering::SeqCst);
            });
        }
    }

    /// Freezes an idle agent in place. Skipped if a call claimed it meanwhile.
    async fn freeze(&self, l: &Arc<Live>) {
        let Ok(mut park) = l.park.try_lock() else {
            return;
        };
        if park.is_some() || l.inflight.load(Ordering::SeqCst) > 0 || l.idle_for() < l.idle {
            return;
        }
        match l.runtime.freeze(&l.worker).await {
            Ok(()) => {
                *park = Some(Park::idle());
                drop(park);
                self.set_phase(
                    &l.tenant,
                    &l.name,
                    Phase::Frozen,
                    Some(l.worker.0.clone()),
                    Some("idle".into()),
                )
                .await;
            }
            Err(e) => {
                drop(park);
                tracing::warn!(agent = %l.name, error = %e, "freeze failed; suspending instead");
                self.suspend(&l.uid, "idle").await;
            }
        }
    }

    /// Freezes agent `uid` at once if its owner still wants it frozen, for the `suspendAfter`
    /// its spec has now. One that can't be frozen is suspended instead.
    async fn owner_freeze(&self, uid: &str) {
        let Some(l) = self.get_live(uid) else { return };
        let mut park = l.park.lock().await;
        // Read under the lock, so an owner's thaw racing this one is never lost.
        let obj = match self.get(&l.tenant, AGENT, &l.name).await {
            Ok(Some(obj)) => obj,
            Ok(None) => return,
            Err(e) => {
                drop(park);
                // Its owner asked for it asleep: left running, it would hold its room for good.
                tracing::warn!(agent = %l.name, error = %e.1.message, "could not read its spec; suspending");
                return self.suspend(uid, "suspended by owner").await;
            }
        };
        let Ok(spec) = serde_json::from_value::<AgentSpec>(obj.spec.clone()) else {
            return;
        };
        if spec.state != DesiredState::Frozen
            || !self.get_live(uid).is_some_and(|now| Arc::ptr_eq(&now, &l))
        {
            return;
        }
        // A class gone since it started leaves the agent's own window or the default.
        let class = match self.get(&l.tenant, "AgentClass", &spec.class).await {
            Ok(Some(c)) => serde_json::from_value::<AgentClassSpec>(c.spec).ok(),
            _ => None,
        };
        let window = Some(self.suspend_after(&spec, class.as_ref()));
        let owned = Some(Park {
            since: Instant::now(),
            owner: window,
        });
        if let Some(p) = park.as_mut() {
            // Another edit of a frozen agent keeps its place in line; an idle freeze starts one.
            if p.owner.is_none() {
                p.since = Instant::now();
            }
            p.owner = window;
        } else {
            if l.can_freeze {
                l.end_streams("agent frozen by its owner").await;
            }
            // Frozen, a running call could never finish, nor its own deadline kill it.
            if !l.can_freeze || l.inflight.load(Ordering::SeqCst) > 0 {
                drop(park);
                return self.suspend(uid, "suspended by owner").await;
            }
            if let Err(e) = l.runtime.freeze(&l.worker).await {
                drop(park);
                tracing::warn!(agent = %l.name, error = %e, "freeze failed; suspending instead");
                return self.suspend(uid, "suspended by owner").await;
            }
            *park = owned;
        }
        drop(park);
        self.set_phase(
            &l.tenant,
            &l.name,
            Phase::Frozen,
            Some(l.worker.0.clone()),
            Some("frozen by owner".into()),
        )
        .await;
    }

    /// Thaws agent `uid` if its owner froze it and now wants it running.
    async fn owner_thaw(&self, uid: &str) {
        let Some(l) = self.get_live(uid) else { return };
        let park = l.park.lock().await;
        if park.is_some_and(|p| p.owner.is_some())
            && self.get_live(uid).is_some_and(|now| Arc::ptr_eq(&now, &l))
            && self.startable(&l.tenant, &l.name).await.is_ok()
        {
            let _ = self.thaw_locked(&l, park).await;
        }
    }

    /// Suspends this node's longest-frozen agent (of `tenant`, when given) to make room for a
    /// start. False when none is frozen.
    async fn evict_frozen(&self, tenant: Option<&str>) -> bool {
        let agents: Vec<Arc<Live>> = self
            .live
            .lock()
            .map(|l| l.values().cloned().collect())
            .unwrap_or_default();
        let oldest = agents
            .into_iter()
            .filter(|a| tenant.is_none_or(|t| a.tenant == t))
            // One a named snapshot holds is busy, not idle.
            .filter_map(|a| {
                let since = a.park.try_lock().ok()?.as_ref()?.since;
                Some((since, a))
            })
            .min_by_key(|(since, _)| *since);
        let Some((_, a)) = oldest else { return false };
        self.suspend(&a.uid, "suspended to make room").await;
        true
    }

    /// Whether suspending every agent frozen here would leave room for `r`: if not, a start
    /// that can never fit suspends none of them.
    fn frozen_make_room(&self, uid: &str, r: &ResourceLimits) -> bool {
        let Some(cap) = self.cfg.capacity else {
            return true;
        };
        let frozen: std::collections::HashSet<String> = self
            .live
            .lock()
            .map(|l| {
                l.values()
                    .filter(|a| a.park.try_lock().is_ok_and(|p| p.is_some()))
                    .map(|a| a.uid.clone())
                    .collect()
            })
            .unwrap_or_default();
        let Ok(all) = self.reserved.lock() else {
            return false;
        };
        let (cpu, mem) = all
            .iter()
            .filter(|(k, _)| k.as_str() != uid && !frozen.contains(k.as_str()))
            .fold((0u64, 0u64), |(c, m), (_, (rc, rm))| (c + rc, m + rm));
        cpu + r.cpu_millis.unwrap_or(cap.default_cpu_millis)
            <= (cap.cpu_millis as f64 * cap.cpu_overcommit) as u64
            && mem + r.memory_bytes.unwrap_or(cap.default_memory_bytes) <= cap.memory_bytes
    }

    /// How long an agent stays frozen before it is suspended.
    fn suspend_after(&self, spec: &AgentSpec, class: Option<&AgentClassSpec>) -> Duration {
        spec.suspend_after
            .as_deref()
            .or(class.and_then(|c| c.suspend_after.as_deref()))
            .and_then(parse_duration)
            .unwrap_or(self.cfg.default_suspend_after)
    }

    /// Counts a starting agent against this node's capacity, or refuses it. Checked and
    /// recorded under one lock, so two starts can't both take the last of it.
    fn reserve(&self, uid: &str, r: &ResourceLimits) -> Result<Reservation, ApiErr> {
        // Made only on success: a refused resize must leave the agent's current hold alone.
        let guard = || Reservation {
            all: self.reserved.clone(),
            uid: uid.to_owned(),
            kept: false,
        };
        let Some(cap) = self.cfg.capacity else {
            return Ok(guard());
        };
        let cpu = r.cpu_millis.unwrap_or(cap.default_cpu_millis);
        let mem = r.memory_bytes.unwrap_or(cap.default_memory_bytes);
        let mut all = self
            .reserved
            .lock()
            .map_err(|_| ApiErr::internal("lock poisoned"))?;
        let (used_cpu, used_mem) = all
            .iter()
            .filter(|(k, _)| k.as_str() != uid)
            .fold((0u64, 0u64), |(c, m), (_, (rc, rm))| (c + rc, m + rm));
        let cpu_cap = (cap.cpu_millis as f64 * cap.cpu_overcommit) as u64;
        if used_cpu + cpu > cpu_cap || used_mem + mem > cap.memory_bytes {
            return Err(ApiErr::new(
                StatusCode::INSUFFICIENT_STORAGE,
                "insufficient_capacity",
                format!(
                    "this node has {}m CPU and {} MiB free; the agent needs {cpu}m and {} MiB",
                    cpu_cap.saturating_sub(used_cpu),
                    cap.memory_bytes.saturating_sub(used_mem) >> 20,
                    mem >> 20
                ),
            ));
        }
        all.insert(uid.to_owned(), (cpu, mem));
        Ok(guard())
    }

    /// This node's capacity and what its running agents hold.
    pub fn capacity(&self, node: &str) -> CapacityReport {
        let (cpu, mem, n) = self
            .reserved
            .lock()
            .map(|r| {
                r.values()
                    .fold((0u64, 0u64, 0usize), |(c, m, n), (rc, rm)| {
                        (c + rc, m + rm, n + 1)
                    })
            })
            .unwrap_or_default();
        let cap = self.cfg.capacity;
        CapacityReport {
            node: node.to_owned(),
            cpu_millis: cap.map(|c| c.cpu_millis).unwrap_or(0),
            memory_bytes: cap.map(|c| c.memory_bytes).unwrap_or(0),
            cpu_overcommit: cap.map(|c| c.cpu_overcommit).unwrap_or(1.0),
            reserved_cpu_millis: cpu,
            reserved_memory_bytes: mem,
            agents: n,
            accelerators: self.accelerator_status(),
            disk: self.disk_report(),
        }
    }

    /// The state dir's disk and what this node has promised on it; `None` when unchecked.
    pub fn disk_report(&self) -> Option<DiskReport> {
        let g = self.cfg.disk?;
        let s = (g.space)(&self.cfg.state_dir)?;
        let checkpoints = if g.reserve_checkpoints {
            self.reserved
                .lock()
                .map(|r| r.values().map(|(_, m)| m).sum())
                .unwrap_or(0)
        } else {
            0
        };
        let r = DiskReport {
            free_bytes: s.free,
            total_bytes: s.total,
            promised_bytes: space::promised(&self.cfg.state_dir.join("disks")),
            checkpoint_reserve_bytes: checkpoints,
            floor_bytes: g.floor(s.total),
            overcommit: g.overcommit,
            reserve_checkpoints: g.reserve_checkpoints,
        };
        let m = crate::metrics::get();
        let gauge = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
        m.chunk_disk_free.set(gauge(r.free_bytes));
        m.chunk_disk_total.set(gauge(r.total_bytes));
        m.chunk_disk_promised.set(gauge(r.promised_bytes));
        m.chunk_checkpoint_reserve
            .set(gauge(r.checkpoint_reserve_bytes));
        Some(r)
    }

    /// Refuses a start or restore once the disk above its floor can't take the agent's
    /// checkpoint: one more agent mustn't fill the node for every agent on it.
    fn check_disk(&self, memory: u64) -> Result<(), ApiErr> {
        let Some(g) = self.cfg.disk else {
            return Ok(());
        };
        let Some(s) = (g.space)(&self.cfg.state_dir) else {
            return Ok(());
        };
        let room = s.free.saturating_sub(g.floor(s.total));
        if room >= memory {
            return Ok(());
        }
        Err(ApiErr::new(
            StatusCode::INSUFFICIENT_STORAGE,
            "insufficient_storage",
            format!(
                "this node has {} MiB of disk above its floor; the agent's checkpoint may need {} MiB",
                room >> 20,
                memory >> 20
            ),
        ))
    }

    /// The memory of the agent with `spec` once restored; its class's when it names none.
    async fn restore_memory(&self, tenant: &str, spec: &Value) -> u64 {
        let Ok(spec) = serde_json::from_value::<AgentSpec>(spec.clone()) else {
            return self.memory_need(&ResourceLimits::default());
        };
        let class = match self.get(tenant, "AgentClass", &spec.class).await {
            Ok(Some(c)) => serde_json::from_value::<AgentClassSpec>(c.spec).ok(),
            _ => None,
        };
        let r = limits(
            class.as_ref().and_then(|c| c.resources.as_ref()),
            spec.resources.as_ref(),
        )
        .unwrap_or_default();
        self.memory_need(&r)
    }

    /// What an agent's memory comes to: its own, its class's, else the node's default.
    fn memory_need(&self, limits: &ResourceLimits) -> u64 {
        limits
            .memory_bytes
            .or(self.cfg.capacity.map(|c| c.default_memory_bytes))
            .unwrap_or(0)
    }

    /// Each accelerator class on this node, with its condition.
    pub fn accelerator_status(&self) -> Vec<basera_platform::accelerator::ClassStatus> {
        self.cfg
            .accelerators
            .as_ref()
            .map(|a| a.status())
            .unwrap_or_default()
    }

    /// Refuses a new agent whose devices this node can't give it now, so a create answers 409
    /// (and a router tries another chunk) instead of making an agent that can't start.
    pub async fn admit_accelerators(
        &self,
        tenant: &str,
        name: &str,
        spec: &Value,
    ) -> Result<(), ApiErr> {
        let Ok(spec) = serde_json::from_value::<AgentSpec>(spec.clone()) else {
            return Ok(());
        };
        if spec.state != DesiredState::Running {
            return Ok(());
        }
        let Some(class) = self.get(tenant, "AgentClass", &spec.class).await? else {
            return Ok(());
        };
        let class: AgentClassSpec = serde_json::from_value(class.spec).map_err(ApiErr::internal)?;
        let want = spec.accelerators(&class);
        if want.is_empty() || self.get(tenant, AGENT, name).await?.is_some() {
            return Ok(());
        }
        let (runtime, rc) = self.runtime_of(&class).await?;
        let inv = self.device_inventory(&runtime.capabilities(), &rc)?;
        inv.check("", &want).map_err(accelerators_unavailable)
    }

    /// Refuses an Agent or AgentClass (`kind`) whose display it couldn't have: too little
    /// memory, or a runtime without displays. Left to the start when its class or runtime class
    /// doesn't exist yet.
    pub async fn admit_display(
        &self,
        tenant: &str,
        kind: &str,
        spec: &Value,
    ) -> Result<(), ApiErr> {
        let (class, own) = match kind {
            AGENT => {
                let Ok(spec) = serde_json::from_value::<AgentSpec>(spec.clone()) else {
                    return Ok(());
                };
                let Some(class) = self.get(tenant, "AgentClass", &spec.class).await? else {
                    return Ok(());
                };
                let class: AgentClassSpec =
                    serde_json::from_value(class.spec).map_err(ApiErr::internal)?;
                (class, Some(spec))
            }
            _ => match serde_json::from_value::<AgentClassSpec>(spec.clone()) {
                Ok(class) => (class, None),
                Err(_) => return Ok(()),
            },
        };
        let display = match &own {
            Some(a) => a.display(&class),
            None => class.display.clone(),
        };
        if display.is_none() {
            return Ok(());
        }
        let memory = limits(
            class.resources.as_ref(),
            own.as_ref().and_then(|a| a.resources.as_ref()),
        )
        .ok()
        .and_then(|l| l.memory_bytes);
        let Ok((runtime, _)) = self.runtime_of(&class).await else {
            return Ok(());
        };
        display::check(
            display.as_ref(),
            memory,
            &runtime.capabilities(),
            &class.runtime_class,
        )
    }

    /// The inventory a runtime with `caps` attaches devices from, or why it can't.
    fn device_inventory(
        &self,
        caps: &basera_platform::RuntimeCapabilities,
        rc: &RuntimeClassSpec,
    ) -> Result<&Arc<basera_platform::Inventory>, ApiErr> {
        match (&self.cfg.accelerators, caps.accelerators) {
            (Some(inv), true) => Ok(inv),
            _ => Err(accelerators_unavailable(format!(
                "runtime {:?} can't attach accelerators; use the gvisor runtime",
                rc.driver
            ))),
        }
    }

    /// Reserves the devices agent `uid` asks for, for the sandbox about to start.
    fn hold_devices(
        &self,
        uid: &str,
        want: &std::collections::BTreeMap<String, u32>,
        caps: &basera_platform::RuntimeCapabilities,
        rc: &RuntimeClassSpec,
    ) -> Result<DeviceHold, ApiErr> {
        if want.is_empty() {
            return Ok(DeviceHold::none(uid));
        }
        let inv = self.device_inventory(caps, rc)?;
        let previous = inv.holding(uid);
        let held = inv.reserve(uid, want).map_err(accelerators_unavailable)?;
        Ok(DeviceHold {
            inventory: Some(inv.clone()),
            uid: uid.to_owned(),
            held,
            previous,
            kept: false,
        })
    }

    /// Gives back agent `uid`'s devices once its sandbox is gone.
    fn release_devices(&self, uid: &str) {
        if let Some(inv) = &self.cfg.accelerators {
            inv.release(uid);
        }
    }

    /// Stops a running agent's sandbox and, once it is gone, frees its devices. A sandbox that
    /// may still be running keeps them: a device is never in two sandboxes.
    async fn stop_live(&self, l: &Live) -> Result<(), basera_platform::PlatformError> {
        let stopped = l.runtime.stop(&l.worker).await;
        match &stopped {
            Ok(()) => self.release_devices(&l.uid),
            Err(e) if !l.sandbox.accelerators.is_empty() => {
                tracing::warn!(agent = %l.name, error = %e, "the sandbox may still run: its accelerators stay held until the daemon restarts")
            }
            Err(_) => {}
        }
        stopped
    }

    fn watch_deletion(&self, uid: &str) -> tokio::sync::watch::Receiver<bool> {
        let (tx, rx) = tokio::sync::watch::channel(false);
        if let Ok(mut m) = self.deleted_starts.lock() {
            m.insert(uid.to_owned(), tx);
        }
        rx
    }

    fn end_watch_deletion(&self, uid: &str) {
        if let Ok(mut m) = self.deleted_starts.lock() {
            m.remove(uid);
        }
    }

    /// Whether `uid` was deleted while a start for it runs.
    fn start_deleted(&self, uid: &str) -> bool {
        self.deleted_starts
            .lock()
            .is_ok_and(|m| m.get(uid).is_some_and(|tx| *tx.borrow()))
    }

    /// Removes a running agent from both tables.
    fn forget(&self, uid: &str) -> Option<Arc<Live>> {
        if let Ok(mut r) = self.reserved.lock() {
            r.remove(uid);
        }
        let live = self.live.lock().ok().and_then(|mut l| l.remove(uid))?;
        if let Ok(mut m) = self.by_name.lock() {
            m.remove(&(live.tenant.clone(), live.name.clone()));
        }
        Some(live)
    }

    pub fn store(&self) -> &Arc<Store> {
        &self.store
    }

    pub fn preview_domain(&self) -> Option<&str> {
        self.cfg.preview_domain.as_deref()
    }

    /// The watches an agent may have open, the longest one may stay open, and how deep one
    /// goes.
    pub fn watch_limits(&self) -> (usize, Duration, usize) {
        (
            self.cfg.max_watches,
            self.cfg.watch_timeout,
            self.cfg.watch_max_depth,
        )
    }

    pub fn max_streams(&self) -> usize {
        self.cfg.max_streams
    }

    pub fn display_views(&self) -> (usize, Duration) {
        (self.cfg.display_views, self.cfg.display_view_idle)
    }

    pub fn devtools_port(&self) -> u16 {
        self.cfg.devtools_port
    }

    /// Refuses DevTools calls while a person holds the agent's display.
    pub async fn devtools_allowed(&self, tenant: &str, name: &str) -> Result<(), ApiErr> {
        let live = self.live(tenant, name).await?;
        control::agent_holds_input(self, &live).await
    }

    fn get_live(&self, uid: &str) -> Option<Arc<Live>> {
        self.live.lock().ok()?.get(uid).cloned()
    }

    /// Agent `name` if it runs now, without starting or waking it.
    pub(crate) fn running_live(&self, tenant: &str, name: &str) -> Option<Arc<Live>> {
        let uid = self
            .by_name
            .lock()
            .ok()?
            .get(&(tenant.to_owned(), name.to_owned()))
            .cloned()?;
        self.get_live(&uid)
    }

    /// Agent `name`'s uid, from the store: what its handoff record is named by.
    pub(crate) async fn uid_of(&self, tenant: &str, name: &str) -> Result<String, ApiErr> {
        let agent = self
            .get(tenant, AGENT, name)
            .await?
            .ok_or_else(|| ApiErr::not_found(format!("agent {name} not found")))?;
        Ok(agent.metadata.uid.unwrap_or_default())
    }

    /// Where agent `uid`'s open handoff is kept.
    pub(crate) fn handoff_record(&self, tenant: &str, uid: &str) -> PathBuf {
        self.cfg
            .state_dir
            .join("handoffs")
            .join(tenant)
            .join(format!("{uid}.json"))
    }

    async fn get(&self, tenant: &str, kind: &str, name: &str) -> Result<Option<Object>, ApiErr> {
        let (store, t, k, n) = (
            self.store.clone(),
            tenant.to_owned(),
            kind.to_owned(),
            name.to_owned(),
        );
        blocking(move || {
            Ok(store.get(Key {
                tenant: &t,
                group: GROUP,
                kind: &k,
                name: &n,
            })?)
        })
        .await
    }

    /// The runtime an agent would run on, without starting it.
    pub async fn runtime_for(
        &self,
        tenant: &str,
        agent: &Object,
    ) -> Result<(Arc<dyn Isolator>, AgentClassSpec, RuntimeClassSpec), ApiErr> {
        let spec: AgentSpec =
            serde_json::from_value(agent.spec.clone()).map_err(ApiErr::internal)?;
        let class = self
            .get(tenant, "AgentClass", &spec.class)
            .await?
            .ok_or_else(|| {
                ApiErr::invalid(
                    format!("agent class {:?} does not exist", spec.class),
                    vec![],
                )
            })?;
        let class: AgentClassSpec = serde_json::from_value(class.spec).map_err(ApiErr::internal)?;
        let (runtime, rc) = self.runtime_of(&class).await?;
        Ok((runtime, class, rc))
    }

    /// The driver and RuntimeClass `class` runs on.
    pub(super) async fn runtime_of(
        &self,
        class: &AgentClassSpec,
    ) -> Result<(Arc<dyn Isolator>, RuntimeClassSpec), ApiErr> {
        let rc = self
            .get("", "RuntimeClass", &class.runtime_class)
            .await?
            .ok_or_else(|| {
                ApiErr::invalid(
                    format!("runtime class {:?} does not exist", class.runtime_class),
                    vec![],
                )
            })?;
        let rc: RuntimeClassSpec = serde_json::from_value(rc.spec).map_err(ApiErr::internal)?;
        let runtime = self.cfg.runtimes.get(&rc.driver).cloned().ok_or_else(|| {
            ApiErr::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "runtime_unavailable",
                format!("no driver {:?} in this daemon", rc.driver),
            )
        })?;
        Ok((runtime, rc))
    }

    /// Whether agent `name` runs here now (frozen counts).
    pub fn is_live(&self, tenant: &str, name: &str) -> bool {
        self.by_name
            .lock()
            .ok()
            .and_then(|m| m.get(&(tenant.to_owned(), name.to_owned())).cloned())
            .is_some_and(|uid| self.get_live(&uid).is_some())
    }

    /// The running agent, starting its sandbox if needed (Created or Suspended → Running).
    pub async fn live(&self, tenant: &str, name: &str) -> Result<Arc<Live>, ApiErr> {
        self.wake(tenant, name).await.map(|(l, _)| l)
    }

    /// [`Self::live`] for a call, counted as in flight from before any freeze could land.
    pub async fn live_busy(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<(Arc<Live>, OwnedBusy), ApiErr> {
        let held = self.wake(tenant, name).await?;
        #[cfg(test)]
        if let Some((arrived, go)) = self.after_awake.lock().ok().and_then(|mut p| p.take()) {
            let _ = arrived.send(());
            let _ = go.await;
        }
        Ok(held)
    }

    /// Pauses the next [`Self::live_busy`] once it woke the agent: (arrived, go on).
    #[cfg(test)]
    pub(crate) fn pause_after_awake(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (arrived, at) = tokio::sync::oneshot::channel();
        let (go, wait) = tokio::sync::oneshot::channel();
        if let Ok(mut p) = self.after_awake.lock() {
            *p = Some((arrived, wait));
        }
        (at, go)
    }

    async fn wake(&self, tenant: &str, name: &str) -> Result<(Arc<Live>, OwnedBusy), ApiErr> {
        // Fast path: a running agent. An owner suspend or a delete removes it from the table
        // (see run_background), so a hit here is still current.
        let hit = self
            .by_name
            .lock()
            .ok()
            .and_then(|m| m.get(&(tenant.to_owned(), name.to_owned())).cloned());
        if let Some(uid) = hit
            && let Some(l) = self.get_live(&uid)
        {
            return self.awake(l).await;
        }
        loop {
            let (_, uid, _) = self.startable(tenant, name).await?;
            if let Some(l) = self.get_live(&uid) {
                return self.awake(l).await;
            }
            let gate = {
                let mut s = self
                    .starting
                    .lock()
                    .map_err(|_| ApiErr::internal("lock poisoned"))?;
                s.entry(uid.clone()).or_default().clone()
            };
            let _g = gate.lock().await;
            if let Some(l) = self.get_live(&uid) {
                return self.awake(l).await;
            }
            // Before the read below, so a delete landing after it still reaches this start.
            let deleted = self.watch_deletion(&uid);
            // Read again: a snapshot, rollback, fork or delete may have changed it meanwhile.
            let (agent, now, spec) = match self.startable(tenant, name).await {
                Ok(s) => s,
                Err(e) => {
                    self.end_watch_deletion(&uid);
                    return Err(e);
                }
            };
            if now != uid {
                self.end_watch_deletion(&uid);
            } else {
                let started = self.start(tenant, agent, spec).await;
                self.end_watch_deletion(&uid);
                if *deleted.borrow() {
                    // The delete's cleanup ran before this start made its sandbox and files.
                    self.scrub(tenant, &uid).await;
                    self.usage.deleted(&uid);
                    return Err(ApiErr::not_found(format!("agent {name} not found")));
                }
                let l = started?;
                // Its owner suspended it while it booted, when there was nothing to suspend yet.
                if let Err(e) = self.startable(tenant, name).await
                    && e.1.code == "agent_suspended"
                {
                    self.suspend_now(&uid, "suspended by owner").await;
                    return Err(e);
                }
                return self.awake(l).await;
            }
        }
    }

    /// Agent `name` if it may be started: not suspended by its owner, nor failed for good.
    async fn startable(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<(Object, String, AgentSpec), ApiErr> {
        let agent = self
            .get(tenant, AGENT, name)
            .await?
            .ok_or_else(|| ApiErr::not_found(format!("agent {name} not found")))?;
        let uid = agent.metadata.uid.clone().unwrap_or_default();
        let spec: AgentSpec =
            serde_json::from_value(agent.spec.clone()).map_err(ApiErr::internal)?;
        if spec.state != DesiredState::Running {
            let how = if spec.state == DesiredState::Frozen {
                "frozen"
            } else {
                "suspended"
            };
            return Err(ApiErr::new(
                StatusCode::CONFLICT,
                "agent_suspended",
                format!("agent {name} is {how} by its owner; set spec.state to Running"),
            )
            .before_running());
        }
        if let Ok(mut h) = self.held.lock()
            && let Some(failed_at) = h.get(&uid).copied()
        {
            if failed_at == agent.metadata.generation {
                return Err(ApiErr::new(
                    StatusCode::CONFLICT,
                    "agent_failed",
                    format!(
                        "agent {name}'s sandbox died and its class's restartPolicy is Never; update the agent to start it again"
                    ),
                ));
            }
            h.remove(&uid);
        }
        Ok((agent, uid, spec))
    }

    /// Pulls `refs` in the background, one at a time, with the platform's credentials, so the
    /// first agent on each image doesn't wait for it. A failure is logged; that agent's start
    /// pulls the image instead.
    pub fn prefetch(&self, refs: Vec<String>) {
        let Some(me) = self.me.upgrade() else { return };
        if refs.is_empty() {
            return;
        }
        if let Ok(mut p) = self.prefetched.lock() {
            p.clone_from(&refs);
        }
        tokio::spawn(async move {
            for r in refs {
                let started = Instant::now();
                match me
                    .images
                    .ensure(&r, None, ImagePullPolicy::IfNotPresent)
                    .await
                {
                    Ok(img) => {
                        tracing::info!(image = %r, digest = %img.digest, elapsed_ms = started.elapsed().as_millis() as u64, "image prefetched")
                    }
                    Err(e) => {
                        tracing::warn!(image = %r, error = %e, "image prefetch failed; the first agent on it pulls it")
                    }
                }
            }
        });
    }

    #[tracing::instrument(name = "agent_start", skip(self, agent, spec), fields(agent = %agent.metadata.name))]
    async fn start(
        &self,
        tenant: &str,
        agent: Object,
        spec: AgentSpec,
    ) -> Result<Arc<Live>, ApiErr> {
        let name = agent.metadata.name.clone();
        let uid = agent.metadata.uid.clone().unwrap_or_default();
        if let Some(sink) = &self.cfg.snapshot_sink
            && !sink.starting(tenant, &name)
        {
            return Err(ApiErr::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "agent_moved",
                format!("agent {name} is waking on another chunk as this one stops; try again"),
            ));
        }
        self.note_start(&uid);
        let (runtime, class, rc) = self.runtime_for(tenant, &agent).await?;
        let caps = runtime.capabilities();
        if let Some(why) = caps.unavailable {
            return Err(ApiErr::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "runtime_unavailable",
                format!("runtime {:?} cannot run on this host: {why}", rc.driver),
            ));
        }
        if caps.isolation == Isolation::AccessControl
            && self.cfg.owner_tenant.as_ref().map(|t| t.as_str()) != Some(tenant)
        {
            return Err(ApiErr::forbidden(
                "single_tenant_runtime",
                format!(
                    "runtime {:?} shares the host kernel and serves only the host owner's tenant",
                    rc.driver
                ),
            ));
        }
        let quota = crate::handlers::quota(&self.store, tenant).await?;
        let want = spec.accelerators(&class);
        for (class, max) in quota.iter().flat_map(|q| &q.max_accelerators) {
            let Some(n) = want.get(class) else { continue };
            let held: usize = self
                .live
                .lock()
                .map(|l| {
                    l.values()
                        .filter(|a| a.tenant == tenant)
                        .filter_map(|a| a.sandbox.accelerators.get(class))
                        .map(Vec::len)
                        .sum()
                })
                .unwrap_or(0);
            if held + *n as usize > *max as usize {
                return Err(ApiErr::new(
                    StatusCode::TOO_MANY_REQUESTS,
                    "quota_exceeded",
                    format!("tenant {tenant}'s agents hold {held} {class}; its quota allows {max}"),
                ));
            }
        }
        if let Some(max) = quota.and_then(|q| q.max_running) {
            let running = || {
                self.live
                    .lock()
                    .map(|l| l.values().filter(|a| a.tenant == tenant).count())
                    .unwrap_or(0)
            };
            while running() >= max as usize && self.evict_frozen(Some(tenant)).await {}
            let running = running();
            if running >= max as usize {
                return Err(ApiErr::new(
                    StatusCode::TOO_MANY_REQUESTS,
                    "quota_exceeded",
                    format!(
                        "tenant {tenant} already has {running} agents running; its quota allows {max}"
                    ),
                ));
            }
        }
        // A warm slot promised to this agent when it was created: claim it instead of booting,
        // but only for its first start; an agent with a snapshot comes back from it.
        if let Some(slot) = self.warm.take(&uid) {
            let first = agent.status["phase"]
                .as_str()
                .is_none_or(|p| p == "Created")
                && agent.status["snapshot"].is_null();
            if !first {
                self.discard_slot(slot).await;
            } else if let Some(live) = self
                .claim_slot(tenant, &name, &uid, &spec, &class, slot)
                .await
            {
                return live;
            } else {
                tracing::info!(agent = %name, "warm slot unusable; starting normally");
            }
        }
        let from: Phase =
            serde_json::from_value(agent.status["phase"].clone()).unwrap_or(Phase::Created);
        // A suspended agent whose files are gone (a lost disk, a new host) comes back from its
        // snapshot; it never starts empty over one that exists but can't be read.
        let mut restored_checkpoint = None;
        if from == Phase::Suspended
            && self.cfg.snapshots.is_some()
            && !self.workspace_dir(tenant, &uid).exists()
            && let housekeeping::Fetched::Restored =
                self.fetch_snapshot(tenant, &name, &uid).await?
        {
            // The snapshot is now the truth: a disk image that outlived the workspace goes, and
            // a fresh one at the spec's size is made below with the restored files moved in.
            let _ = std::fs::remove_file(self.disk_image(tenant, &uid));
            let ckpt = self.checkpoint_dir(tenant, &uid);
            restored_checkpoint = ckpt.exists().then_some(ckpt);
        }

        // A resume brings back what this node already holds; only a new agent is turned away.
        if !matches!(from, Phase::Suspended | Phase::Failed) {
            let r = limits(class.resources.as_ref(), spec.resources.as_ref())?;
            self.check_disk(self.memory_need(&r))?;
        }
        // A suspended agent with a checkpoint comes back with its processes and memory; if that
        // fails it starts fresh over the same files.
        let snapshot = restored_checkpoint
            .or_else(|| agent.status["snapshot"].as_str().map(PathBuf::from))
            .filter(|d| d.exists() && caps.checkpoint == basera_core::Checkpoint::Memory);
        let mut plan = self
            .plan_sandbox(
                tenant,
                &name,
                &uid,
                &spec,
                &class,
                &rc,
                &caps,
                true,
                snapshot.is_some() && want.is_empty(),
            )
            .await?;
        if matches!(from, Phase::Suspended | Phase::Failed) {
            self.set_phase(tenant, &name, Phase::Resuming, None, None)
                .await;
        }
        let snapshot = match snapshot {
            // A checkpoint taken without these devices (a fork, a spec changed while asleep)
            // can't restore with them.
            Some(dir) if !plan.sandbox.accelerators.is_empty() => {
                let _ = std::fs::remove_dir_all(&dir);
                self.journal
                    .append(
                        tenant,
                        &name,
                        &uid,
                        "restore_failed",
                        CONTROLLER,
                        json!({"reason": "a memory checkpoint doesn't restore onto accelerators: started over its files", "kept": "files"}),
                    )
                    .await;
                None
            }
            s => s,
        };
        if let Some(dir) = snapshot {
            if let Some(m) = read_parked_memory(&dir) {
                self.fit_checkpoint(&uid, &mut plan, m);
            }
            read_names(&dir, plan.gateway.as_ref());
            if let Some(h) = read_hostname(&dir, &uid) {
                plan.sandbox.hostname = Some(h);
            }
            let restoring = Instant::now();
            let restored = tokio::time::timeout(
                START_TIMEOUT,
                runtime.restore(&plan.agent_ref, &plan.workspace, &plan.sandbox, &dir),
            )
            .await;
            if matches!(restored, Ok(Ok(_))) {
                crate::metrics::get().start(
                    &runtime_label(runtime.as_ref()),
                    "restore",
                    restoring.elapsed(),
                );
            }
            let kept = read_parked(&dir);
            let _ = std::fs::remove_dir_all(&dir);
            let why = match restored {
                Ok(Ok(w)) => {
                    let live = self
                        .finish_planned(tenant, &name, &uid, runtime, w, plan, caps.freeze, &spec)
                        .await?;
                    self.reattach_procs(&live, kept, &spec.command);
                    return Ok(live);
                }
                Ok(Err(e)) => e.to_string(),
                Err(_) => "the restore timed out".to_owned(),
            };
            // Its files are kept, its processes and memory are not: say so, not only in a log.
            tracing::warn!(agent = %name, reason = %why, "restore failed; starting fresh over its files");
            crate::metrics::get()
                .restore_fallbacks
                .get_or_create(&crate::metrics::RuntimeLabel {
                    runtime: runtime_label(runtime.as_ref()),
                })
                .inc();
            self.journal
                .append(
                    tenant,
                    &name,
                    &uid,
                    "restore_failed",
                    CONTROLLER,
                    json!({"reason": why, "kept": "files"}),
                )
                .await;
            if plan.pull_skipped {
                let hostname = plan.sandbox.hostname.take();
                if let Some(gw) = plan.gateway.take() {
                    gw.stop().await;
                }
                drop(plan);
                plan = match self
                    .plan_sandbox(tenant, &name, &uid, &spec, &class, &rc, &caps, true, false)
                    .await
                {
                    Ok(p) => p,
                    Err(e) => {
                        self.set_phase(
                            tenant,
                            &name,
                            Phase::Failed,
                            None,
                            Some(e.1.message.clone()),
                        )
                        .await;
                        return Err(e);
                    }
                };
                plan.sandbox.hostname = hostname;
            }
        }
        // A sandbox that cannot start must fail the call, not hang it.
        let creating = Instant::now();
        let created = tokio::time::timeout(
            START_TIMEOUT,
            runtime.create(&plan.agent_ref, &plan.workspace, &plan.sandbox),
        )
        .await
        .unwrap_or_else(|_| {
            Err(basera_platform::PlatformError::Timeout(format!(
                "the sandbox did not start within {}s",
                START_TIMEOUT.as_secs()
            )))
        });
        let rt_label = runtime_label(runtime.as_ref());
        let worker = match created {
            Ok(w) => {
                crate::metrics::get().start(&rt_label, "create", creating.elapsed());
                w
            }
            Err(e) => {
                // A start cut short may have left a sandbox with the devices: they stay held
                // until it is gone.
                if !plan.sandbox.accelerators.is_empty()
                    && runtime.stop(&WorkerId(uid.clone())).await.is_err()
                {
                    plan.devices.keep();
                }
                crate::metrics::get()
                    .sandbox_start_failures
                    .get_or_create(&crate::metrics::RuntimeLabel {
                        runtime: rt_label.clone(),
                    })
                    .inc();
                self.set_phase(tenant, &name, Phase::Failed, None, Some(e.to_string()))
                    .await;
                return Err(ApiErr::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "start_failed",
                    e.to_string(),
                ));
            }
        };
        let live = self
            .finish_planned(
                tenant,
                &name,
                &uid,
                runtime,
                worker,
                plan,
                caps.freeze,
                &spec,
            )
            .await?;
        self.start_command(&live, &spec).await;
        Ok(live)
    }

    /// An agent's policy layers: the platform's, its tenant's default Policy and its own (or its
    /// class's), validated.
    async fn layers_for(
        &self,
        tenant: &str,
        spec: &AgentSpec,
        class: &AgentClassSpec,
    ) -> Result<Layers, ApiErr> {
        let tenant_layer: PolicyLayer = match self.get(tenant, "Policy", "default").await? {
            Some(p) => serde_json::from_value::<PolicySpec>(p.spec)
                .map_err(ApiErr::internal)?
                .into(),
            None => PolicyLayer::default(),
        };
        let agent_layer = spec
            .policy
            .clone()
            .or(class.policy.clone())
            .unwrap_or_default();
        let layers = basera_policy::validate_with(
            &PolicyLayers {
                platform: basera_policy::platform_default(),
                tenant: tenant_layer,
                agent: agent_layer,
            },
            &self.cfg.presets,
        )
        .map_err(|e| ApiErr::invalid("invalid policy", vec![e.to_string()]))?;
        Ok(layers)
    }

    /// Everything a sandbox for agent `name` (`uid`) needs before it boots: its policy layers,
    /// resources (reserved here), image, egress gateway, workspace and sandbox spec. A warm slot
    /// is planned the same way under a placeholder name. `restoring` plans for a memory restore.
    #[allow(clippy::too_many_arguments)]
    async fn plan_sandbox(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        spec: &AgentSpec,
        class: &AgentClassSpec,
        rc: &RuntimeClassSpec,
        caps: &basera_platform::RuntimeCapabilities,
        may_evict: bool,
        restoring: bool,
    ) -> Result<warm::Planned, ApiErr> {
        let journal_name = Arc::new(Mutex::new(name.to_owned()));
        let layers = self.layers_for(tenant, spec, class).await?;
        let effective = basera_policy::effective(&layers);
        let wants_ports = effective.net.as_ref().is_some_and(|n| !n.is_empty())
            || layers.iter().any(|(_, l)| l.net.is_some());
        let min_abi = rc
            .min_landlock_abi
            .unwrap_or(1)
            .max(if wants_ports { 4 } else { 1 });
        let resources = limits(class.resources.as_ref(), spec.resources.as_ref())?;
        // A node full of warm slots, booted or booting, gives up as many as an agent that can't claim one needs.
        let reservation = loop {
            match self.reserve(uid, &resources) {
                // Warm slots go first: a frozen agent loses its memory when suspended.
                Err(e)
                    if may_evict
                        && e.0 == StatusCode::INSUFFICIENT_STORAGE
                        && (self.evict_warm().await
                            || (self.frozen_make_room(uid, &resources)
                                && self.evict_frozen(None).await)) => {}
                r => break r?,
            }
        };
        let devices = self.hold_devices(uid, &spec.accelerators(class), caps, rc)?;
        let idle = spec
            .idle_timeout
            .as_deref()
            .or(class.idle_timeout.as_deref())
            .and_then(parse_duration)
            .unwrap_or(self.cfg.default_idle);
        let suspend_after = self.suspend_after(spec, Some(class));
        let restart = class.restart_policy.unwrap_or_default();
        let root = spec.root.or(class.root).unwrap_or(false);
        if root && !caps.images {
            return Err(ApiErr::invalid(
                format!(
                    "root needs a runtime that runs images; runtime {} doesn't: use the gvisor runtime",
                    class.runtime_class
                ),
                vec![],
            ));
        }
        let display = spec.display(class);
        display::check(
            display.as_ref(),
            resources.memory_bytes,
            caps,
            &class.runtime_class,
        )?;
        let own_image = spec.image.as_deref().or(class.image.as_deref());
        let image_ref = match (own_image, root) {
            (Some(r), _) => Some(r),
            (None, true) => Some(self.cfg.root_image.as_deref().ok_or_else(|| {
                ApiErr::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "no_root_image",
                    "root agents without an image need [agents] root_image on this daemon",
                )
            })?),
            (None, false) => None,
        };
        let mut pull_skipped = false;
        let image = match image_ref {
            Some(_) if !caps.images => {
                return Err(ApiErr::invalid(
                    format!(
                        "runtime {} can't run images; use the gvisor runtime",
                        class.runtime_class
                    ),
                    vec![],
                ));
            }
            // An image's writable root adds nothing beyond the private scratch space /tmp already
            // is, so it needs exactly that: a policy that narrowed /tmp can't be escaped this way.
            Some(_)
                if !effective.fs.as_ref().is_none_or(|g| {
                    g.iter().any(|g| {
                        g.path == std::path::Path::new("/tmp")
                            && g.access.contains(
                                basera_policy::Access::WRITE | basera_policy::Access::EXECUTE,
                            )
                    })
                }) =>
            {
                return Err(ApiErr::forbidden(
                    "policy_denied",
                    "spec.image needs a policy that allows writing and executing in /tmp",
                ));
            }
            Some(r) => {
                // The daemon's root image is pulled with the platform's credentials.
                let credential = match own_image {
                    Some(_) => self.pull_credential(tenant, spec, r).await?,
                    None => None,
                };
                // A memory checkpoint resumes on the files it was taken over: the cached image,
                // not whatever the tag names now.
                let mut pull = spec.image_pull_policy(class, r);
                if restoring && pull == ImagePullPolicy::Always {
                    pull = ImagePullPolicy::IfNotPresent;
                    pull_skipped = true;
                }
                let mut deleted = self
                    .deleted_starts
                    .lock()
                    .ok()
                    .and_then(|m| m.get(uid).map(|tx| tx.subscribe()));
                let pulled = tokio::select! {
                    r = self.images.ensure(r, credential.as_ref(), pull) => r,
                    // Dropping the pull is safe: it unpacks into scratch that goes with it.
                    _ = async {
                        let gone = match deleted.as_mut() {
                            Some(d) => d.wait_for(|gone| *gone).await.is_ok(),
                            None => false,
                        };
                        if !gone {
                            std::future::pending::<()>().await;
                        }
                    } => return Err(ApiErr::not_found(format!("agent {name} not found"))),
                };
                Some(pulled.map_err(|e| match e {
                    basera_image::ImageError::Registry(..)
                    | basera_image::ImageError::NotPublic(..) => {
                        ApiErr::forbidden("registry_not_allowed", e.to_string())
                    }
                    basera_image::ImageError::NotPresent(..) => {
                        ApiErr::new(StatusCode::CONFLICT, "image_not_present", e.to_string())
                    }
                    _ => ApiErr::new(StatusCode::BAD_GATEWAY, "image_pull_failed", e.to_string()),
                })?)
            }
            None => None,
        };
        let image_status = image_ref
            .zip(image.as_ref())
            .map(|(r, i)| format!("{r}@{}", i.digest));
        // The display's and the image's environment come first so the class, the agent and the
        // gateway can override it.
        let mut base_env: Vec<String> = display
            .iter()
            .map(|_| format!("DISPLAY=:{}", basera_api::display::DISPLAY_NUMBER))
            .collect();
        base_env.extend(image.as_ref().map(|i| i.env.clone()).unwrap_or_default());
        if let Some(inv) = &devices.inventory {
            base_env.extend(inv.env(&devices.held));
        }
        base_env.extend(class.env.iter().cloned());
        let mut env: Vec<String> = Vec::new();
        let grants: egress::Grants = Arc::new(std::sync::RwLock::new(effective.net.clone()));
        let routes = route::Routes {
            table: Arc::new(std::sync::RwLock::new(spec.egress_routes(class))),
            upstreams: self.cfg.upstreams.clone(),
            tenant: tenant.to_owned(),
            agent: journal_name.clone(),
        };
        let transparent = class.egress == Some(basera_api::EgressMode::Transparent);
        if transparent && !caps.transparent_egress {
            return Err(ApiErr::invalid(
                format!(
                    "AgentClass egress is transparent, but runtime class {:?} can't give agents a network of their own; use egress: proxy",
                    class.runtime_class
                ),
                vec![],
            ));
        }
        let mut link = None;
        let gateway = if caps.egress {
            let policy = egress::policy_from(&grants);
            let (tx, mut rx) = tokio::sync::mpsc::channel::<egress::Decision>(256);
            let mut gw = egress::start(
                egress::socket_path(&self.cfg.state_dir, uid),
                policy,
                tx.clone(),
                routes.clone(),
            )
            .map_err(ApiErr::internal)?;
            if transparent {
                let ctx = transparent::Ctx {
                    grants: grants.clone(),
                    names: gw.names.get_or_insert_with(Arc::default).clone(),
                    decisions: tx,
                    traffic: gw.traffic.clone(),
                    upstream_dns: transparent::upstream_dns(),
                    routes: routes.clone(),
                    connections: gw.connections.clone(),
                };
                let (tcp_port, udp_port, tasks) = transparent::start(ctx, uid)
                    .await
                    .map_err(ApiErr::internal)?;
                gw.keep(tasks);
                link = Some(basera_platform::TransparentNet {
                    address: basera_platform::TransparentNet::ADDRESS,
                    tcp_port,
                    udp_port,
                });
            }
            let (journal, t, n, u, upstreams) = (
                self.journal.clone(),
                tenant.to_owned(),
                journal_name.clone(),
                uid.to_owned(),
                self.cfg.upstreams.clone(),
            );
            tokio::spawn(async move {
                while let Some(d) = rx.recv().await {
                    let n = n.lock().map(|n| n.clone()).unwrap_or_default();
                    let mut payload = json!({"host": d.host, "port": d.port, "allowed": d.allowed, "reason": d.reason});
                    if let Some(via) = &d.via {
                        payload["via"] = json!(via);
                    }
                    crate::metrics::get()
                        .egress
                        .get_or_create(&crate::metrics::EgressLabels {
                            allowed: d.allowed.to_string(),
                            via: egress_via_label(d.via.as_deref(), &upstreams),
                        })
                        .inc();
                    let kind = if d.allowed {
                        "net_allowed"
                    } else {
                        "net_denied"
                    };
                    journal.append(&t, &n, &u, kind, "egress", payload).await;
                }
            });
            let proxy = format!(
                "http://127.0.0.1:{}",
                basera_policy::wire::EGRESS_PROXY_PORT
            );
            for k in [
                "HTTP_PROXY",
                "HTTPS_PROXY",
                "http_proxy",
                "https_proxy",
                "ALL_PROXY",
                "all_proxy",
            ] {
                env.push(format!("{k}={proxy}"));
            }
            env.push("NO_PROXY=localhost,127.0.0.1,::1".into());
            env.push("no_proxy=localhost,127.0.0.1,::1".into());
            // Node's fetch ignores the proxy variables unless told to honour them.
            env.push("NODE_USE_ENV_PROXY=1".into());
            Some(gw)
        } else {
            None
        };

        let workspace = self.cfg.state_dir.join("workspaces").join(tenant).join(uid);
        let mut b = std::fs::DirBuilder::new();
        b.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut b, 0o700);
        b.create(&workspace).map_err(ApiErr::internal)?;
        let applied = effective_resources(class.resources.as_ref(), spec.resources.as_ref());
        // The workspace's disk and a root agent's root disk are independent: set up at once.
        let ws_disk = disk_bytes(&applied)?
            .map(|bytes| (workspace.clone(), self.disk_image(tenant, uid), bytes));
        let overlay = self.overlay_dir(tenant, uid);
        let mut root_disk = None;
        if image.is_some() {
            std::fs::create_dir_all(&overlay).map_err(ApiErr::internal)?;
            // A root agent's writes outside its workspace are files on this node: on an image
            // of their own, so they can't fill the node's disk.
            let want = root_disk_bytes(&applied, self.cfg.root_disk)?;
            if root && want > 0 {
                let img = self.root_image(tenant, uid);
                let image_len = std::fs::metadata(&img).ok().map(|m| m.len());
                let carried = match image_len {
                    Some(_) => 0,
                    None => housekeeping::size_of(&overlay),
                };
                root_disk = Some((
                    overlay.clone(),
                    img,
                    root_disk_size(want, image_len, carried),
                ));
            }
        }
        let setup = |d: Option<(PathBuf, PathBuf, u64)>| async move {
            match d {
                Some((dir, img, bytes)) => ensure_disk(dir, img, bytes).await,
                None => Ok(()),
            }
        };
        tokio::try_join!(setup(ws_disk), setup(root_disk))?;

        let agent_ref = AgentRef {
            tenant: TenantId::new(tenant).map_err(ApiErr::internal)?,
            name: AgentName::new(name).map_err(ApiErr::internal)?,
            uid: uid.to_owned(),
        };
        let sandbox = SandboxSpec {
            layers: layers.clone(),
            resources,
            min_landlock_abi: min_abi,
            egress_socket: gateway.as_ref().map(|g| g.socket.clone()),
            transparent: link,
            ports_socket: Some(self.cfg.state_dir.join("ports").join(format!("{uid}.sock"))),
            image: image.as_ref().map(|i| basera_platform::SandboxImage {
                rootfs: i.rootfs.clone(),
                overlay,
            }),
            root,
            background: false,
            accelerators: devices.held.clone(),
            display,
            hostname: Some(basera_platform::short_hostname(name)),
        };
        Ok(warm::Planned {
            layers,
            effective,
            resources,
            reservation,
            devices,
            idle,
            suspend_after,
            restart,
            image_status,
            pull_skipped,
            base_env,
            gateway_env: env,
            gateway,
            grants,
            routes,
            workspace,
            applied,
            sandbox,
            agent_ref,
            journal_name,
        })
    }

    /// A checkpoint holding more memory than the agent's new limit comes back with the limit
    /// it ran with, so it isn't killed on restore; the new one waits for a fresh start.
    fn fit_checkpoint(&self, uid: &str, plan: &mut warm::Planned, m: ParkedMemory) {
        let Some(new) = plan.resources.memory_bytes else {
            return;
        };
        if m.used <= new || m.limit.is_some_and(|old| old <= new) {
            return;
        }
        let kept = ResourceLimits {
            memory_bytes: m.limit,
            ..plan.resources
        };
        let Ok(held) = self.reserve(uid, &kept) else {
            return;
        };
        std::mem::replace(&mut plan.reservation, held).keep();
        plan.resources = kept;
        plan.sandbox.resources = kept;
        plan.applied.memory = m.size;
    }

    /// Registers a sandbox started from `plan` as agent `name`, keeping its reservation.
    #[allow(clippy::too_many_arguments)]
    async fn finish_planned(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        runtime: Arc<dyn Isolator>,
        worker: WorkerId,
        plan: warm::Planned,
        can_freeze: bool,
        spec: &AgentSpec,
    ) -> Result<Arc<Live>, ApiErr> {
        plan.reservation.keep();
        plan.devices.keep();
        if let Ok(mut n) = plan.journal_name.lock() {
            *n = name.to_owned();
        }
        // A slot was planned with its class's routes; the claimer's own replace them.
        if !spec.egress_routes.is_empty() {
            plan.routes.set(spec.egress_routes.clone());
        }
        self.finish_start(
            tenant,
            name,
            uid,
            runtime,
            worker,
            plan.layers,
            plan.effective,
            plan.workspace,
            Env {
                base: plan.base_env,
                agent: Mutex::new(agent_env(spec)),
                gateway: plan.gateway_env,
            },
            plan.gateway,
            plan.grants,
            plan.routes,
            plan.sandbox,
            plan.idle,
            plan.suspend_after,
            can_freeze,
            plan.restart,
            plan.applied,
            plan.resources,
            plan.image_status,
        )
        .await
    }

    /// The credential `spec.imagePullSecret` names, which must be for `image`'s registry.
    async fn pull_credential(
        &self,
        tenant: &str,
        spec: &AgentSpec,
        image: &str,
    ) -> Result<Option<basera_image::Credential>, ApiErr> {
        let Some(name) = spec.image_pull_secret.as_deref() else {
            return Ok(None);
        };
        let obj = self
            .get(tenant, "RegistryCredential", name)
            .await?
            .ok_or_else(|| {
                ApiErr::invalid(
                    format!("registry credential {name:?} does not exist"),
                    vec![],
                )
            })?;
        let c: basera_api::RegistryCredentialSpec =
            serde_json::from_value(obj.spec).map_err(ApiErr::internal)?;
        let registry =
            basera_image::registry_of(image).map_err(|e| ApiErr::invalid(e.to_string(), vec![]))?;
        if c.registry != registry {
            return Err(ApiErr::invalid(
                format!(
                    "registry credential {name:?} is for {}, not {registry}",
                    c.registry
                ),
                vec![],
            ));
        }
        Ok(Some(basera_image::Credential::new(
            &c.username,
            c.password.as_deref().unwrap_or_default(),
        )))
    }

    /// Registers a started (or restored) sandbox as the running agent.
    #[allow(clippy::too_many_arguments)]
    async fn finish_start(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        runtime: Arc<dyn Isolator>,
        worker: WorkerId,
        layers: Layers,
        effective: Layer,
        workspace: PathBuf,
        env: Env,
        gateway: Option<egress::Gateway>,
        grants: egress::Grants,
        routes: route::Routes,
        sandbox: SandboxSpec,
        idle: Duration,
        suspend_after: Duration,
        can_freeze: bool,
        restart: basera_api::RestartPolicy,
        applied: Resources,
        limits: ResourceLimits,
        image: Option<String>,
    ) -> Result<Arc<Live>, ApiErr> {
        // Deleted while it booted: no status to write and nothing to keep; the caller cleans up.
        if self.start_deleted(uid) {
            let _ = runtime.stop(&worker).await;
            return Err(ApiErr::not_found(format!("agent {name} not found")));
        }
        let live = Arc::new(Live {
            image,
            uid: uid.to_owned(),
            tenant: tenant.to_owned(),
            name: name.to_owned(),
            runtime,
            worker: worker.clone(),
            layers,
            effective,
            workspace,
            env,
            applied: Mutex::new(applied),
            limits: Mutex::new(limits),
            procs: procs::Table::default(),
            sandbox,
            sandbox_gen: Default::default(),
            _gateway: gateway,
            grants,
            routes,
            idle,
            suspend_after,
            can_freeze,
            restart,
            park: tokio::sync::Mutex::new(None),
            last_used: Mutex::new(Instant::now()),
            last_activity_ms: std::sync::atomic::AtomicI64::new(usage::now_ms()),
            last_counters: Mutex::new(None),
            waking: Default::default(),
            programs: AtomicUsize::new(0),
            sandbox_id: next_sandbox_id(),
            inflight: AtomicUsize::new(0),
            suspending: Default::default(),
            deleting: Default::default(),
            watches: AtomicUsize::new(0),
            streams: Streams::default(),
            control: Default::default(),
            marks: Default::default(),
            shot_token: Default::default(),
            ocr_cpu: Default::default(),
            views: AtomicUsize::new(0),
            recorder: Default::default(),
        });
        self.live
            .lock()
            .map_err(|_| ApiErr::internal("lock poisoned"))?
            .insert(uid.to_owned(), live.clone());
        if let Ok(mut m) = self.by_name.lock() {
            m.insert((tenant.to_owned(), name.to_owned()), uid.to_owned());
        }
        control::restore(self, &live).await;
        self.set_phase(tenant, name, Phase::Running, Some(worker.0), None)
            .await;
        self.watch(&live);
        Ok(live)
    }

    /// Watches the agent's current sandbox for its death.
    fn watch(&self, live: &Arc<Live>) {
        if let (Some(rx), Some(me)) = (live.runtime.exited(&live.worker), self.me.upgrade()) {
            let watched = live.clone();
            let generation = live.sandbox_gen.load(Ordering::SeqCst);
            tokio::spawn(async move { me.watch_exit(watched, rx, generation).await });
        }
        if let (Some(rx), Some(me)) = (live.runtime.take_trace(&live.worker), self.me.upgrade()) {
            let traced = live.clone();
            tokio::spawn(async move { me.journal_trace(traced, rx).await });
        }
    }

    /// Writes what the runtime saw the sandbox do into its journal, up to `TRACE_PER_SECOND`
    /// entries a second; beyond that, one `trace_dropped` entry says how many were left out.
    async fn journal_trace(
        self: Arc<Self>,
        live: Arc<Live>,
        mut rx: tokio::sync::mpsc::Receiver<basera_platform::TraceEvent>,
    ) {
        use basera_platform::TraceEvent;
        let (mut window, mut used, mut skipped) = (Instant::now(), 0u32, 0u64);
        while let Some(ev) = rx.recv().await {
            if window.elapsed() >= Duration::from_secs(1) {
                if skipped > 0 {
                    self.journal(&live, "trace_dropped", "runtime", json!({"count": skipped}))
                        .await;
                }
                (window, used, skipped) = (Instant::now(), 0, 0);
            }
            if used >= TRACE_PER_SECOND {
                skipped += match ev {
                    TraceEvent::Dropped { count } => count,
                    _ => 1,
                };
                continue;
            }
            used += 1;
            let kind = match &ev {
                TraceEvent::Exec { .. } => "trace_exec",
                TraceEvent::Exit { .. } => "trace_exit",
                TraceEvent::Connect { .. } => "trace_connect",
                TraceEvent::Dropped { .. } => "trace_dropped",
            };
            let mut payload = serde_json::to_value(clipped(ev)).unwrap_or_default();
            if let Some(o) = payload.as_object_mut() {
                o.remove("kind");
            }
            self.journal(&live, kind, "runtime", payload).await;
        }
        if skipped > 0 {
            self.journal(&live, "trace_dropped", "runtime", json!({"count": skipped}))
                .await;
        }
    }

    /// Reacts to a sandbox dying under a running agent: it is dropped, the agent marked
    /// `Failed` with the reason, and restarted as its class's `restartPolicy` says. A sandbox
    /// that went away because Basera suspended or deleted it is no longer live, so is ignored.
    async fn watch_exit(
        self: Arc<Self>,
        live: Arc<Live>,
        mut rx: tokio::sync::watch::Receiver<bool>,
        generation: u64,
    ) {
        if rx.wait_for(|gone| *gone).await.is_err() {
            return;
        }
        // Held while cleaning up: a new sandbox for this agent reuses its worker id, so a start
        // racing this stop() must wait for it.
        let gate = match self.starting.lock() {
            Ok(mut s) => s.entry(live.uid.clone()).or_default().clone(),
            Err(_) => return,
        };
        let held = gate.lock().await;
        let current = self
            .get_live(&live.uid)
            .is_some_and(|l| Arc::ptr_eq(&l, &live))
            && live.sandbox_gen.load(Ordering::SeqCst) == generation;
        if !current {
            return;
        }
        self.forget(&live.uid);
        self.retire(&live).await;
        let reason = live.runtime.exit_reason(&live.worker);
        let _ = self.stop_live(&live).await;
        let message = format!("sandbox exited: {reason}");
        tracing::warn!(agent = %live.name, tenant = %live.tenant, reason, "sandbox died");
        self.journal
            .append(
                &live.tenant,
                &live.name,
                &live.uid,
                "sandbox_exited",
                CONTROLLER,
                json!({"reason": reason, "restartPolicy": live.restart}),
            )
            .await;
        self.set_phase(&live.tenant, &live.name, Phase::Failed, None, Some(message))
            .await;
        drop(held);
        match live.restart {
            basera_api::RestartPolicy::OnDemand => {}
            basera_api::RestartPolicy::Never => {
                let generation = self
                    .get(&live.tenant, AGENT, &live.name)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|a| a.metadata.generation);
                if let Ok(mut h) = self.held.lock() {
                    h.insert(live.uid.clone(), generation);
                }
            }
            basera_api::RestartPolicy::Always => {
                let n = {
                    let mut r = match self.restarts.lock() {
                        Ok(r) => r,
                        Err(_) => return,
                    };
                    let e = r.entry(live.uid.clone()).or_insert((0, Instant::now()));
                    // A sandbox that ran ten minutes before dying starts the backoff over.
                    if e.1.elapsed() > Duration::from_secs(600) {
                        e.0 = 0;
                    }
                    let n = e.0;
                    e.0 += 1;
                    e.1 = Instant::now();
                    n
                };
                tokio::time::sleep(backoff(n)).await;
                let _ = self
                    .restart_tx
                    .send((live.tenant.clone(), live.name.clone()));
            }
        }
    }

    async fn set_phase(
        &self,
        tenant: &str,
        name: &str,
        phase: Phase,
        worker: Option<String>,
        message: Option<String>,
    ) {
        crate::metrics::get().transition(&format!("{phase:?}"), reason_label(message.as_deref()));
        self.journal
            .phase(tenant, name, phase, worker, message, true)
            .await;
    }

    /// Like [`Self::journal`], without waiting for the disk: for entries nothing depends on
    /// having been written first, such as a proxied connection opening.
    pub async fn journal_queued(
        &self,
        live: &Live,
        event_type: &'static str,
        principal: &str,
        payload: Value,
    ) {
        let write = Write::Event {
            tenant: live.tenant.clone(),
            name: live.name.clone(),
            uid: live.uid.clone(),
            event_type,
            principal: principal.to_owned(),
            payload,
        };
        if self.journal.sync != JournalSync::Off {
            self.journal.submit(write, false).await;
        }
    }

    /// Appends to an agent's journal. The uid comes from the running agent, never a caller.
    pub async fn journal(
        &self,
        live: &Live,
        event_type: &'static str,
        principal: &str,
        payload: Value,
    ) {
        self.journal
            .append(
                &live.tenant,
                &live.name,
                &live.uid,
                event_type,
                principal,
                payload,
            )
            .await;
    }

    /// Stops a running agent's sandbox and records Running → Suspending → Suspended. Holds the
    /// agent's start gate meanwhile, so a call that arrives waits and then resumes from what the
    /// suspend kept, instead of starting a second sandbox beside the one being stopped.
    pub async fn suspend(&self, uid: &str, reason: &str) {
        let gate = self
            .starting
            .lock()
            .ok()
            .map(|mut s| s.entry(uid.to_owned()).or_default().clone());
        let _held = match &gate {
            Some(g) => Some(g.lock().await),
            None => None,
        };
        self.suspend_now(uid, reason).await;
    }

    /// [`Self::suspend`] for a caller already holding the start gate.
    #[tracing::instrument(name = "agent_suspend", skip(self))]
    async fn suspend_now(&self, uid: &str, reason: &str) {
        let Some(current) = self.get_live(uid) else {
            return;
        };
        // A named snapshot holds this while it checkpoints and restores the sandbox in place.
        let _parked = current.park.lock().await;
        let live = self.forget(uid);
        let Some(live) = live else { return };
        live.suspending.store(true, Ordering::SeqCst);
        live.end_streams("agent suspended").await;
        self.retire(&live).await;
        self.set_phase(
            &live.tenant,
            &live.name,
            Phase::Suspending,
            None,
            Some(reason.into()),
        )
        .await;
        // Runtimes that can checkpoint keep the agent's processes and memory on disk, unless it
        // holds devices, whose memory no checkpoint keeps yet (RFC-0007).
        let memory = live.keeps_memory();
        let parked = if memory {
            park_procs(&live)
        } else {
            Vec::new()
        };
        for p in live.procs.all() {
            if p.state().0 == procs::State::Running && !parked.iter().any(|s| s.id == p.id) {
                p.finish(procs::State::Killed, None);
            }
        }
        let mut snapshot = None;
        if memory {
            let dir = self.checkpoint_dir(&live.tenant, &live.uid);
            let footprint = ParkedMemory {
                used: live
                    .runtime
                    .stats(&live.worker)
                    .await
                    .map_or(0, |s| s.memory_bytes),
                limit: live.limits.lock().ok().and_then(|l| l.memory_bytes),
                size: live.applied.lock().ok().and_then(|a| a.memory.clone()),
            };
            let checkpointing = Instant::now();
            let saved = live.runtime.checkpoint(&live.worker, &dir).await;
            let saved = saved.and_then(|()| write_parked(&dir, &parked).map_err(driver_err));
            let saved =
                saved.and_then(|()| write_names(&dir, live._gateway.as_ref()).map_err(driver_err));
            let saved = saved
                .and_then(|()| write_hostname(&dir, &live.uid, &live.sandbox).map_err(driver_err));
            let saved = saved.and_then(|()| {
                serde_json::to_vec(&footprint)
                    .map_err(std::io::Error::other)
                    .and_then(|b| std::fs::write(dir.join(PARKED_MEMORY), b))
                    .map_err(driver_err)
            });
            if saved.is_err() {
                unpark_procs(&live, &parked, true);
            }
            crate::metrics::get()
                .checkpoint_duration
                .get_or_create(&crate::metrics::RuntimeLabel {
                    runtime: runtime_label(live.runtime.as_ref()),
                })
                .observe(checkpointing.elapsed().as_secs_f64());
            match saved {
                Ok(()) => snapshot = Some(dir.to_string_lossy().into_owned()),
                Err(e) => {
                    tracing::warn!(agent = %live.name, error = %e, "checkpoint failed; stopping instead")
                }
            }
        }
        if snapshot.is_some() {
            self.release_devices(&live.uid);
        } else if let Err(e) = self.stop_live(&live).await {
            tracing::warn!(agent = %live.name, error = %e, "stop failed");
        }
        let kept = if snapshot.is_some() {
            "memory"
        } else {
            "files"
        };
        let status = AgentStatus {
            phase: Phase::Suspended,
            worker: None,
            snapshot,
            message: Some(reason.into()),
            resources: None,
            image: None,
            accelerators: None,
        };
        crate::metrics::get().transition("Suspended", reason_label(Some(reason)));
        self.journal
            .status(&live.tenant, &live.name, status, true)
            .await;
        let mut entry = json!({"phase": "Suspended", "reason": reason, "kept": kept});
        if !live.sandbox.accelerators.is_empty() {
            entry["note"] = json!(FILES_ONLY);
        }
        self.journal(&live, "lifecycle", CONTROLLER, entry).await;
        if let Some(sink) = &self.cfg.snapshot_sink {
            let checkpoint = self.checkpoint_dir(&live.tenant, &live.uid);
            let (epoch, cluster_uid) = self.placement_of(&live.tenant, &live.name).await;
            sink.suspended(SuspendedAgent {
                epoch,
                cluster_uid,
                workspace: self.workspace_dir(&live.tenant, &live.uid),
                checkpoint: checkpoint.exists().then_some(checkpoint),
                layer: Some(self.layer_dir(&live.tenant, &live.uid)).filter(|l| l.is_dir()),
                tenant: live.tenant.clone(),
                name: live.name.clone(),
                uid: live.uid.clone(),
            });
        }
        self.save_snapshot(&live.tenant, &live.name, &live.uid);
    }

    /// The epoch and cluster uid a router labelled the agent with.
    pub(crate) async fn placement_of(
        &self,
        tenant: &str,
        name: &str,
    ) -> (Option<i64>, Option<String>) {
        let store = self.store.clone();
        let (t, n) = (tenant.to_owned(), name.to_owned());
        let obj = tokio::task::spawn_blocking(move || {
            store.get(Key {
                tenant: &t,
                group: GROUP,
                kind: AGENT,
                name: &n,
            })
        })
        .await;
        let Ok(Ok(Some(obj))) = obj else {
            return (None, None);
        };
        let l = &obj.metadata.labels;
        (
            l.get(EPOCH_LABEL).and_then(|e| e.parse().ok()),
            l.get(UID_LABEL).cloned(),
        )
    }

    fn disk_image(&self, tenant: &str, uid: &str) -> PathBuf {
        self.cfg
            .state_dir
            .join("disks")
            .join(tenant)
            .join(format!("{uid}.ext4"))
    }

    /// The image a root agent's upper layer lives on, mounted on its overlay directory.
    fn root_image(&self, tenant: &str, uid: &str) -> PathBuf {
        self.cfg
            .state_dir
            .join("disks")
            .join(tenant)
            .join(format!("{uid}{ROOT_IMAGE_SUFFIX}"))
    }

    /// Brings a running agent in line with its changed spec: its environment for new commands,
    /// and the resources its runtime can change live. The rest wait for its next start.
    async fn spec_changed(&self, uid: &str) {
        let Some(live) = self.get_live(uid) else {
            return;
        };
        let Ok(Some(obj)) = self.get(&live.tenant, AGENT, &live.name).await else {
            return;
        };
        let Ok(spec) = serde_json::from_value::<AgentSpec>(obj.spec.clone()) else {
            return;
        };
        live.set_agent_env(agent_env(&spec));
        let Ok((_, class, _)) = self.runtime_for(&live.tenant, &obj).await else {
            return;
        };
        live.recorder.set(spec.recording(&class));
        // The gateway enforces the network outside the sandbox, so a new policy applies to the
        // next connection; file rules are enforced inside and wait for the next start.
        if let Ok(layers) = self.layers_for(&live.tenant, &spec, &class).await
            && let Ok(mut g) = live.grants.write()
        {
            *g = basera_policy::effective(&layers).net;
        }
        live.routes.set(spec.egress_routes(&class));
        let want = effective_resources(class.resources.as_ref(), spec.resources.as_ref());
        let have = live.applied.lock().map(|a| a.clone()).unwrap_or_default();
        if (want.cpu != have.cpu || want.memory != have.memory)
            && let Err(e) = self.resize_live(&live, &class, &spec, &want).await
        {
            tracing::info!(agent = %live.name, error = %e.1.message, "resize waits for the next start");
        }
        if want.disk != have.disk
            && let (Ok(Some(bytes)), Some(_)) = (disk_bytes(&want), have.disk.as_ref())
        {
            // A disk only grows in place; anything else waits for the next start.
            if ensure_disk(
                live.workspace.clone(),
                self.disk_image(&live.tenant, &live.uid),
                bytes,
            )
            .await
            .is_ok()
                && let Ok(mut a) = live.applied.lock()
            {
                a.disk = want.disk.clone();
            }
        }
    }

    async fn resize_live(
        &self,
        live: &Arc<Live>,
        class: &AgentClassSpec,
        spec: &AgentSpec,
        want: &Resources,
    ) -> Result<(), ApiErr> {
        let new = limits(class.resources.as_ref(), spec.resources.as_ref())?;
        let old = live.limits.lock().map(|l| *l).unwrap_or_default();
        // Room is taken before the sandbox grows and given back if it can't.
        self.reserve(&live.uid, &new)?.keep();
        let done = match live.runtime.resize(&live.worker, &new).await {
            Ok(d) => d,
            Err(e) => {
                self.reserve(&live.uid, &old)?.keep();
                return Err(ApiErr::internal(e));
            }
        };
        let kept = ResourceLimits {
            cpu_millis: if done.cpu {
                new.cpu_millis
            } else {
                old.cpu_millis
            },
            memory_bytes: if done.memory {
                new.memory_bytes
            } else {
                old.memory_bytes
            },
            pids: new.pids,
        };
        if kept != new {
            // Whatever didn't apply still holds its old room until the next start.
            let hold = ResourceLimits {
                cpu_millis: new.cpu_millis.max(kept.cpu_millis),
                memory_bytes: new.memory_bytes.max(kept.memory_bytes),
                pids: new.pids,
            };
            self.reserve(&live.uid, &hold)?.keep();
        }
        if let Ok(mut l) = live.limits.lock() {
            *l = kept;
        }
        if let Ok(mut a) = live.applied.lock() {
            if done.cpu {
                a.cpu = want.cpu.clone();
            }
            if done.memory {
                a.memory = want.memory.clone();
            }
        }
        Ok(())
    }

    /// The devices a running agent holds, by class; `None` when it holds none.
    pub fn held_accelerators(&self, uid: &str) -> Option<basera_platform::Held> {
        let live = self.get_live(uid)?;
        Some(live.sandbox.accelerators.clone()).filter(|h| !h.is_empty())
    }

    /// The image a running agent's root is (`host` without one); `None` when not running.
    pub fn image_status(&self, uid: &str) -> Option<String> {
        let live = self.get_live(uid)?;
        Some(live.image.clone().unwrap_or_else(|| "host".into()))
    }

    /// What a running agent has against what its spec asks for; `None` when not running.
    pub fn resource_status(&self, uid: &str, spec: &Value) -> Option<basera_api::ResourceStatus> {
        let live = self.get_live(uid)?;
        let applied = live.applied.lock().ok()?.clone();
        let want: Resources = spec
            .get("resources")
            .cloned()
            .and_then(|r| serde_json::from_value(r).ok())
            .unwrap_or_default();
        let mut pending = Vec::new();
        for (name, w, a) in [
            ("cpu", &want.cpu, &applied.cpu),
            ("memory", &want.memory, &applied.memory),
            ("disk", &want.disk, &applied.disk),
        ] {
            if w.is_some() && w != a {
                pending.push(name.to_owned());
            }
        }
        if !want.accelerators.is_empty() && want.accelerators != applied.accelerators {
            pending.push("accelerators".to_owned());
        }
        Some(basera_api::ResourceStatus { applied, pending })
    }

    fn workspace_dir(&self, tenant: &str, uid: &str) -> PathBuf {
        self.cfg.state_dir.join("workspaces").join(tenant).join(uid)
    }

    /// The agent's own directory beside its image: a root agent's upper layer is `upper/`.
    fn overlay_dir(&self, tenant: &str, uid: &str) -> PathBuf {
        self.cfg.state_dir.join("overlays").join(tenant).join(uid)
    }

    /// What a root agent wrote outside its workspace (packages it installed), as plain files.
    fn layer_dir(&self, tenant: &str, uid: &str) -> PathBuf {
        self.overlay_dir(tenant, uid).join(basera_snapshot::LAYER)
    }

    /// Replaces a not-running agent's workspace and checkpoint with the snapshot at `url` (a
    /// presigned download, or a path on this chunk's router), leaving it Suspended so the next
    /// start resumes from them.
    /// A fork's snapshot is its source's: `forked_from_uid` names the agent it was encrypted for.
    pub async fn restore(
        &self,
        tenant: &str,
        name: &str,
        url: &str,
        forked_from_uid: Option<&str>,
    ) -> Result<(), ApiErr> {
        let url = match &self.cfg.router {
            Some(base) => basera_snapshot::presigned::resolve(base, url),
            None if url.starts_with('/') => {
                return Err(ApiErr::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "no_router",
                    "this node has no router to fetch the snapshot from",
                ));
            }
            None => url.to_owned(),
        };
        let store = self.store.clone();
        let (t, n) = (tenant.to_owned(), name.to_owned());
        let obj = blocking(move || {
            Ok(store.get(Key {
                tenant: &t,
                group: GROUP,
                kind: AGENT,
                name: &n,
            })?)
        })
        .await?
        .ok_or_else(|| ApiErr::not_found(format!("agent {name} not found")))?;
        let uid = obj.metadata.uid.clone().unwrap_or_default();
        let bound_to = match forked_from_uid {
            Some(src) => housekeeping::sealed_for(tenant, src),
            None => self.snapshot_binding(tenant, &obj),
        };
        if self
            .live
            .lock()
            .map(|l| l.contains_key(&uid))
            .unwrap_or(true)
        {
            return Err(ApiErr::new(
                StatusCode::CONFLICT,
                "agent_running",
                "stop the agent before restoring it",
            ));
        }
        self.check_disk(self.restore_memory(tenant, &obj.spec).await)?;
        let imports = self.cfg.state_dir.join("imports");
        std::fs::create_dir_all(&imports).map_err(ApiErr::internal)?;
        let tar = imports.join(format!("{uid}.tar"));
        let unpacked = imports.join(&uid);
        let result = self
            .import(tenant, &uid, &url, &tar, &unpacked, &bound_to)
            .await;
        // Nothing of a failed import stays behind.
        let _ = std::fs::remove_file(&tar);
        let _ = std::fs::remove_dir_all(&unpacked);
        result?;
        let ckpt = self.checkpoint_dir(tenant, &uid);
        let status = AgentStatus {
            phase: Phase::Suspended,
            worker: None,
            snapshot: ckpt.exists().then(|| ckpt.to_string_lossy().into_owned()),
            message: Some("restored from a snapshot".into()),
            resources: None,
            image: None,
            accelerators: None,
        };
        self.journal.status(tenant, name, status, true).await;
        Ok(())
    }

    async fn import(
        &self,
        tenant: &str,
        uid: &str,
        url: &str,
        tar: &std::path::Path,
        unpacked: &std::path::Path,
        bound_to: &str,
    ) -> Result<(), ApiErr> {
        let _ = std::fs::remove_dir_all(unpacked);
        basera_snapshot::presigned::get_file(&basera_snapshot::presigned::client(), url, tar)
            .await
            .map_err(|e| {
                ApiErr::new(
                    StatusCode::BAD_GATEWAY,
                    "snapshot_unavailable",
                    e.to_string(),
                )
            })?;
        self.install(tenant, uid, tar, unpacked, bound_to).await
    }

    /// Unpacks a snapshot tar, opened as agent `bound_to`, and moves its workspace and
    /// checkpoint into place.
    async fn install(
        &self,
        tenant: &str,
        uid: &str,
        tar: &std::path::Path,
        unpacked: &std::path::Path,
        bound_to: &str,
    ) -> Result<(), ApiErr> {
        let _ = std::fs::remove_dir_all(unpacked);
        let (tar2, out) = (tar.to_path_buf(), unpacked.to_path_buf());
        let (keys, bound_to) = (self.cfg.snapshot_keys.clone(), bound_to.to_owned());
        blocking(move || {
            basera_snapshot::unpack_sealed(
                &tar2,
                &out,
                keys.as_ref().map(|k| (k, bound_to.as_str())),
            )
            .map_err(|e| {
                ApiErr::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "bad_snapshot",
                    e.to_string(),
                )
            })
        })
        .await?;
        let layer = unpacked.join(basera_snapshot::LAYER);
        let parts = [
            (unpacked.join("workspace"), self.workspace_dir(tenant, uid)),
            (
                unpacked.join("checkpoint"),
                self.checkpoint_dir(tenant, uid),
            ),
            (
                unpacked.join(basera_snapshot::LAYER),
                self.layer_dir(tenant, uid),
            ),
        ];
        // The tar is tenant data: each part must be a real directory, never a link, checked
        // before anything of the agent's is removed.
        for (from, _) in &parts {
            match std::fs::symlink_metadata(from) {
                Ok(m) if !m.is_dir() => {
                    return Err(ApiErr::new(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "bad_snapshot",
                        format!(
                            "{} in the snapshot is not a directory",
                            from.file_name().unwrap_or_default().to_string_lossy()
                        ),
                    ));
                }
                _ => {}
            }
        }
        // An old layer's overlay work directory, and the image it lived on, belong to the layer
        // being replaced: the next start makes a fresh image and moves the restored layer in.
        if layer.exists() {
            let (overlay, img) = (self.overlay_dir(tenant, uid), self.root_image(tenant, uid));
            #[cfg(target_os = "linux")]
            blocking(move || {
                disk::remove(&overlay, &img);
                Ok(())
            })
            .await?;
            #[cfg(not(target_os = "linux"))]
            let _ = (overlay, img);
        }
        let _ = std::fs::remove_dir_all(self.overlay_dir(tenant, uid).join("work"));
        // A workspace on a disk is a mount point, which can't be replaced, and its image holds the
        // files being replaced: the next start puts the restored files on a fresh disk.
        if unpacked.join("workspace").exists() {
            let (ws, img) = (
                self.workspace_dir(tenant, uid),
                self.disk_image(tenant, uid),
            );
            #[cfg(target_os = "linux")]
            blocking(move || {
                disk::remove(&ws, &img);
                Ok(())
            })
            .await?;
            #[cfg(not(target_os = "linux"))]
            let _ = (ws, img);
        }
        for (from, to) in &parts {
            let _ = std::fs::remove_dir_all(to);
            if from.exists() {
                if let Some(parent) = to.parent() {
                    std::fs::create_dir_all(parent).map_err(ApiErr::internal)?;
                }
                std::fs::rename(from, to).map_err(ApiErr::internal)?;
            }
        }
        Ok(())
    }

    fn checkpoint_dir(&self, tenant: &str, uid: &str) -> PathBuf {
        self.cfg
            .state_dir
            .join("checkpoints")
            .join(tenant)
            .join(uid)
    }

    /// After deletion: stop the sandbox and remove the workspace, so nothing of the agent is left
    /// for the next one.
    async fn scrub(&self, tenant: &str, uid: &str) {
        if let Ok(m) = self.deleted_starts.lock()
            && let Some(tx) = m.get(uid)
        {
            tx.send_replace(true);
        }
        // A slot promised to an agent deleted before it started.
        if let Some(slot) = self.warm.take(uid) {
            self.discard_slot(slot).await;
        }
        // Waits out a named snapshot restoring the sandbox in place, which would outlive this.
        let current = self.get_live(uid);
        let _parked = match &current {
            Some(l) => Some(l.park.lock().await),
            None => None,
        };
        let live = self.forget(uid);
        if let Some(live) = &live {
            live.deleting.store(true, Ordering::SeqCst);
            live.end_streams("agent deleted").await;
            self.retire(live).await;
        }
        if let Some(live) = live
            && let Err(e) = self.stop_live(&live).await
        {
            tracing::warn!(agent = %live.name, error = %e, "stop failed");
        }
        // A suspended agent has no live sandbox, but may have a checkpoint and runtime state.
        let ckpt = self.checkpoint_dir(tenant, uid);
        if ckpt.exists() {
            let _ = std::fs::remove_dir_all(&ckpt);
        }
        let mut gone = true;
        for rt in self.cfg.runtimes.values() {
            gone &= rt.stop(&WorkerId(uid.to_owned())).await.is_ok();
        }
        // Devices held by a sandbox from before a restart go back once every runtime let it go.
        if gone {
            self.release_devices(uid);
        }
        self.remove_files(tenant, uid).await;
        if let Ok(mut s) = self.starting.lock() {
            s.remove(uid);
        }
        self.forget_snapshot(tenant, uid);
        self.forget_named(tenant, uid).await;
    }

    /// Starts `spec.command` in a sandbox that booted fresh; one restored from memory still has it.
    pub(super) async fn start_command(&self, live: &Arc<Live>, spec: &AgentSpec) {
        if let Some(me) = self.me.upgrade() {
            tools::start_command(&me, live, &spec.command).await;
        }
    }

    /// Follows again the processes a checkpoint kept that are still running in the restored
    /// sandbox; one that ended before the checkpoint is gone with it.
    pub(super) fn reattach_procs(
        &self,
        live: &Arc<Live>,
        kept: Vec<procs::Saved>,
        command: &[String],
    ) {
        let Some(me) = self.me.upgrade() else { return };
        let alive: std::collections::HashSet<u64> =
            live.runtime.surviving(&live.worker).into_iter().collect();
        for saved in kept.into_iter().filter(|s| alive.contains(&s.cmd)) {
            let (sig_tx, sig_rx) = tokio::sync::mpsc::channel(4);
            let p = live.procs.restore(saved, sig_tx, command);
            let (chunk_tx, mut chunk_rx) =
                tokio::sync::mpsc::channel::<basera_platform::Chunk>(256);
            let logger = p.clone();
            tokio::spawn(async move {
                while let Some(c) = chunk_rx.recv().await {
                    logger.push(c);
                }
            });
            let (l, id) = (live.clone(), p.cmd.load(Ordering::SeqCst));
            tools::follow_process(&me, live, &p, CONTROLLER, async move {
                let limits = basera_platform::ExecLimits {
                    timeout: tools::MAX_LIFETIME,
                    ..Default::default()
                };
                let io = basera_platform::ExecIo {
                    sink: Some(chunk_tx),
                    signals: Some(sig_rx),
                    started: None,
                };
                l.runtime.reattach(&l.worker, id, limits, io).await
            });
        }
    }

    /// Removes `uid`'s overlay, workspace and the disk images under them.
    async fn remove_files(&self, tenant: &str, uid: &str) {
        let _ = std::fs::remove_file(self.handoff_record(tenant, uid));
        let overlay = self.overlay_dir(tenant, uid);
        #[cfg(target_os = "linux")]
        {
            let (o, img) = (overlay.clone(), self.root_image(tenant, uid));
            let _ = tokio::task::spawn_blocking(move || disk::remove(&o, &img)).await;
        }
        let _ = std::fs::remove_dir_all(&overlay);
        let ws = self.workspace_dir(tenant, uid);
        #[cfg(target_os = "linux")]
        {
            let (w, img) = (ws.clone(), self.disk_image(tenant, uid));
            let _ = tokio::task::spawn_blocking(move || disk::remove(&w, &img)).await;
        }
        if ws.exists()
            && let Err(e) = std::fs::remove_dir_all(&ws)
        {
            tracing::warn!(workspace = %ws.display(), error = %e, "could not scrub workspace");
        }
    }

    /// Agents that were running when the daemon stopped have lost their sandboxes.
    pub async fn recover(&self) {
        let store = self.store.clone();
        let Ok(Ok(agents)) =
            tokio::task::spawn_blocking(move || store.list_kind(GROUP, AGENT)).await
        else {
            return;
        };
        for a in agents {
            if a.spec["state"] == "Frozen"
                && let (Some(uid), Ok(mut f)) = (&a.metadata.uid, self.owner_frozen.lock())
            {
                f.insert(uid.clone());
            }
            let tenant = a.metadata.tenant.clone().unwrap_or_default();
            let phase: Phase =
                serde_json::from_value(a.status["phase"].clone()).unwrap_or(Phase::Created);
            let msg = Some("the daemon restarted".to_string());
            match phase {
                Phase::Running | Phase::Frozen => {
                    self.set_phase(
                        &tenant,
                        &a.metadata.name,
                        Phase::Suspending,
                        None,
                        msg.clone(),
                    )
                    .await;
                    self.set_phase(&tenant, &a.metadata.name, Phase::Suspended, None, msg)
                        .await;
                }
                Phase::Suspending => {
                    self.set_phase(&tenant, &a.metadata.name, Phase::Suspended, None, msg)
                        .await
                }
                Phase::Resuming => {
                    self.set_phase(&tenant, &a.metadata.name, Phase::Failed, None, msg)
                        .await
                }
                _ => {}
            }
        }
    }

    /// Parks idle agents and reacts to deletions and owner suspends.
    pub fn run_background(self: &Arc<Self>) {
        if let Some(mut rx) = self.restart_rx.lock().ok().and_then(|mut r| r.take()) {
            let me = self.clone();
            spawn_critical("restarts", async move {
                while let Some((tenant, name)) = rx.recv().await {
                    if let Err(e) = me.live(&tenant, &name).await {
                        tracing::warn!(agent = %name, error = %e.1.message, "restart failed");
                    }
                }
            });
        }
        let me = self.clone();
        spawn_critical("reaper", async move {
            let mut tick = tokio::time::interval(me.cfg.reap_every);
            loop {
                tick.tick().await;
                let agents: Vec<Arc<Live>> = me
                    .live
                    .lock()
                    .map(|l| l.values().cloned().collect())
                    .unwrap_or_default();
                for a in agents {
                    // Held by a named snapshot: its sandbox is busy, not idle.
                    let Ok(frozen_since) = a.park.try_lock().map(|p| *p) else {
                        continue;
                    };
                    match frozen_since {
                        // Frozen long enough: release its memory.
                        Some(p) if p.since.elapsed() >= p.owner.unwrap_or(a.suspend_after) => {
                            me.suspend(&a.uid, "frozen too long").await
                        }
                        Some(_) => {}
                        // A quiet process doesn't hold off parking unless the suspend would end it.
                        None if a.inflight.load(Ordering::SeqCst) == 0
                            && !a.would_lose_processes()
                            && a.idle_for() >= a.idle =>
                        {
                            // Work since the last sample is unseen, and a new sandbox has no
                            // baseline: park only on a reading that shows none.
                            if me.check_work(&a).await.2 != Some(false) || a.idle_for() < a.idle {
                                continue;
                            }
                            if a.can_freeze {
                                me.freeze(&a).await;
                            } else {
                                me.suspend(&a.uid, "idle").await;
                            }
                        }
                        None => {}
                    }
                }
            }
        });
        let me = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(WARM_EVERY);
            loop {
                tokio::select! {
                    _ = tick.tick() => {}
                    _ = me.warm.wake.notified() => {}
                }
                // Boots started mid-burst take the CPU the new agents' first commands need:
                // refill once claims pause, or after four quiet periods if they never do.
                let hold = tokio::time::Instant::now() + me.cfg.warm_quiet * 4;
                while let Some(left) = me.warm.calm_in(me.cfg.warm_quiet) {
                    let now = tokio::time::Instant::now();
                    if now >= hold {
                        break;
                    }
                    tokio::time::sleep(left.min(hold - now)).await;
                }
                me.fill_warm().await;
            }
        });
        if self.cfg.snapshot_sink.is_some() {
            let me = self.clone();
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(recovery::BACKUP_TICK);
                loop {
                    tick.tick().await;
                    // A long upload never holds up the next round's other agents.
                    let me = me.clone();
                    tokio::spawn(async move { me.backup_pass().await });
                }
            });
        }
        let me = self.clone();
        spawn_critical("usage", async move {
            let mut tick = tokio::time::interval(me.usage.config().sample_every);
            loop {
                tick.tick().await;
                let agents: Vec<Arc<Live>> = me
                    .live
                    .lock()
                    .map(|l| l.values().cloned().collect())
                    .unwrap_or_default();
                for a in &agents {
                    me.sample(a, true).await;
                }
                for uid in me.usage.running() {
                    if !agents.iter().any(|a| a.uid == uid) {
                        me.usage.stopped(&uid, 0);
                    }
                }
            }
        });
        let me = self.clone();
        let mut events = self.store.subscribe();
        tokio::spawn(async move {
            loop {
                let e = match events.recv().await {
                    Ok(e) => e,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => return,
                };
                // A tenant's policy and a class feed the network grants of running agents.
                if e.group == GROUP && (e.kind == "Policy" || e.kind == "AgentClass") {
                    let uids: Vec<String> = me
                        .live
                        .lock()
                        .map(|l| {
                            l.values()
                                .filter(|a| e.kind == "AgentClass" || a.tenant == e.tenant)
                                .map(|a| a.uid.clone())
                                .collect()
                        })
                        .unwrap_or_default();
                    for uid in uids {
                        me.spec_changed(&uid).await;
                    }
                    continue;
                }
                if e.group != GROUP || e.kind != AGENT {
                    continue;
                }
                let state = e.payload["spec"]["state"].as_str();
                let thawing = match (me.owner_frozen.lock(), e.event_type.as_str()) {
                    (Ok(mut f), EVENT_APPLIED) if state == Some("Frozen") => {
                        f.insert(e.uid.clone());
                        false
                    }
                    (Ok(mut f), EVENT_APPLIED | EVENT_DELETED) => {
                        f.remove(&e.uid) && state == Some("Running")
                    }
                    _ => false,
                };
                // Scrub and suspend wait out a named snapshot of that agent, which must not hold
                // up the events of every other agent.
                match e.event_type.as_str() {
                    EVENT_DELETED => {
                        let me = me.clone();
                        tokio::spawn(async move {
                            me.scrub(&e.tenant, &e.uid).await;
                            me.usage.deleted(&e.uid);
                        });
                    }
                    // Suspended or frozen before it ever started: its promised slot goes.
                    EVENT_APPLIED
                        if matches!(state, Some("Suspended" | "Frozen"))
                            && me.get_live(&e.uid).is_none() =>
                    {
                        if let Some(slot) = me.warm.take(&e.uid) {
                            let me = me.clone();
                            tokio::spawn(async move { me.discard_slot(slot).await });
                        }
                    }
                    EVENT_APPLIED
                        if e.payload["spec"]["state"] == "Suspended"
                            && me.get_live(&e.uid).is_some() =>
                    {
                        let me = me.clone();
                        tokio::spawn(async move { me.suspend(&e.uid, "suspended by owner").await });
                    }
                    EVENT_APPLIED if me.get_live(&e.uid).is_some() => {
                        me.spec_changed(&e.uid).await;
                        if state == Some("Frozen") || thawing {
                            let me = me.clone();
                            tokio::spawn(async move {
                                if thawing {
                                    me.owner_thaw(&e.uid).await;
                                } else {
                                    me.owner_freeze(&e.uid).await;
                                }
                            });
                        }
                    }
                    // Created asking to run, or resumed by its owner (a fork, created asleep,
                    // included): start now, so the first call finds it booted (or restored). One
                    // suspended for idleness still waits for a call, so editing its spec doesn't
                    // wake it.
                    EVENT_APPLIED
                        if state == Some("Running")
                            && (e.payload["metadata"]["generation"] == 1
                                || thawing
                                || e.payload["status"]["message"] == "suspended by owner"
                                || e.payload["status"]["message"]
                                    .as_str()
                                    .is_some_and(|m| m.starts_with(named::FORKED_FROM))) =>
                    {
                        let me = me.clone();
                        tokio::spawn(async move {
                            if let Err(err) = me.live(&e.tenant, &e.name).await {
                                tracing::debug!(agent = %e.name, error = %err.1.message, "start at once failed; the first call starts it");
                            }
                        });
                    }
                    _ => {}
                }
            }
        });
    }

    pub fn running(&self) -> usize {
        self.live.lock().map(|l| l.len()).unwrap_or(0)
    }

    /// Agents with a sandbox (running or frozen), by runtime, for the metrics.
    pub fn live_by_runtime(&self) -> HashMap<String, usize> {
        let mut out = HashMap::new();
        if let Ok(l) = self.live.lock() {
            for a in l.values() {
                *out.entry(runtime_label(a.runtime.as_ref())).or_default() += 1;
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_root_disk_never_shrinks_and_fits_what_moves_onto_it() {
        const G: u64 = 1 << 30;
        assert_eq!(
            root_disk_size(10 * G, None, 0),
            10 * G,
            "fresh and empty: as asked"
        );
        assert_eq!(
            root_disk_size(5 * G, Some(10 * G), 0),
            10 * G,
            "a lower default keeps the image"
        );
        assert_eq!(root_disk_size(20 * G, Some(10 * G), 0), 20 * G, "grows");
        assert_eq!(
            root_disk_size(10 * G, None, 16 * G),
            20 * G + (64 << 20),
            "a 16G layer from before gets room for itself"
        );
        assert_eq!(root_disk_size(10 * G, None, G), 10 * G);
    }

    #[test]
    fn only_configured_upstreams_become_label_values() {
        let ups: route::Upstreams = Arc::new(
            [(
                "gw".to_string(),
                route::Upstream {
                    address: "p:1".into(),
                    agent_header: None,
                    tenant_header: None,
                },
            )]
            .into(),
        );
        assert_eq!(egress_via_label(None, &ups), "direct");
        assert_eq!(egress_via_label(Some("gw"), &ups), "gw");
        assert_eq!(egress_via_label(Some("made-up-1"), &ups), "unknown");
    }

    #[test]
    fn parsing() {
        assert_eq!(parse_cpu("500m"), Some(500));
        assert_eq!(parse_cpu("2"), Some(2000));
        assert_eq!(parse_cpu("1.5"), Some(1500));
        assert_eq!(parse_cpu("x"), None);
        assert_eq!(parse_memory("512Mi"), Some(512 << 20));
        assert_eq!(parse_memory("1G"), Some(1_000_000_000));
        assert_eq!(parse_memory("4096"), Some(4096));
        assert_eq!(parse_memory("lots"), None);
        assert_eq!(parse_duration("10m"), Some(Duration::from_secs(600)));
        assert_eq!(parse_duration("45"), Some(Duration::from_secs(45)));
        assert_eq!(parse_duration("1h"), Some(Duration::from_secs(3600)));
        assert_eq!(parse_duration("soon"), None);
    }

    #[test]
    fn a_checkpoints_hostname_comes_back_only_for_its_own_agent() {
        let dir = tempfile::tempdir().unwrap();
        let spec = |hostname: Option<&str>| SandboxSpec {
            layers: Default::default(),
            resources: Default::default(),
            min_landlock_abi: 1,
            egress_socket: None,
            transparent: None,
            ports_socket: None,
            image: None,
            root: false,
            background: false,
            accelerators: Default::default(),
            display: None,
            hostname: hostname.map(str::to_owned),
        };
        let id = "123456789abc";
        write_hostname(dir.path(), "u1", &spec(Some(id))).unwrap();
        assert_eq!(read_hostname(dir.path(), "u1").as_deref(), Some(id));
        assert_eq!(read_hostname(dir.path(), "u2"), None, "a fork names itself");
        for junk in [
            r#"{"uid":"u1","hostname":"Not A Label"}"#,
            r#"{"uid":"u1","hostname":"a.b"}"#,
            "not json",
        ] {
            std::fs::write(dir.path().join(HOSTNAME), junk).unwrap();
            assert_eq!(read_hostname(dir.path(), "u1"), None, "{junk}");
        }
        let long = format!(
            r#"{{"uid":"u1","hostname":"a","pad":"{}"}}"#,
            "x".repeat(8 << 10)
        );
        std::fs::write(dir.path().join(HOSTNAME), long).unwrap();
        assert_eq!(read_hostname(dir.path(), "u1"), None, "read is bounded");
        let empty = tempfile::tempdir().unwrap();
        write_hostname(empty.path(), "u1", &spec(None)).unwrap();
        assert_eq!(read_hostname(empty.path(), "u1"), None);
    }
}
