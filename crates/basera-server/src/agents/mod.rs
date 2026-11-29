//! Runs agents: starts an agent's sandbox on first use, parks it when idle, scrubs it when it is
//! deleted, and records every lifecycle change in the agent's status and journal.
//!
//! There is no warm pool for the Light tier: starting a sandbox measured 7.5 ms p50, so an
//! agent is started on demand by the first call that needs it (RFC-0001 F5's "claim a worker"
//! collapses to "create one").

pub mod egress;
pub mod files;
pub mod procs;
pub mod tools;

use crate::error::ApiErr;
use crate::handlers::check_phase;
use axum::http::StatusCode;
use basera_api::{
    AgentClassSpec, AgentSpec, AgentStatus, GROUP, Object, PolicySpec, Resources, RuntimeClassSpec,
};
use basera_core::{AgentName, DesiredState, Isolation, Phase, PolicyLayer, PolicyLayers, TenantId};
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
}

impl std::fmt::Debug for AgentsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentsConfig")
            .field("state_dir", &self.state_dir)
            .field("runtimes", &self.runtimes.keys().collect::<Vec<_>>())
            .finish()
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
    pub env: Vec<String>,
    pub procs: procs::Table,
    /// Stops with the agent: dropping it closes the agent's only way out.
    _gateway: Option<egress::Gateway>,
    idle: Duration,
    suspend_after: Duration,
    can_freeze: bool,
    /// Whether the sandbox is frozen, and since when. Locked to freeze or thaw, so a call
    /// never runs in a frozen sandbox.
    park: tokio::sync::Mutex<Option<Instant>>,
    last_used: Mutex<Instant>,
    inflight: AtomicUsize,
    generations: Mutex<HashMap<String, u64>>,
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

impl Live {
    fn touch(&self) {
        if let Ok(mut t) = self.last_used.lock() {
            *t = Instant::now();
        }
    }

    pub fn busy(&self) -> Busy<'_> {
        self.inflight.fetch_add(1, Ordering::SeqCst);
        self.touch();
        Busy(self)
    }

    fn idle_for(&self) -> Duration {
        self.last_used
            .lock()
            .map(|t| t.elapsed())
            .unwrap_or_default()
    }

    /// Interpreter generation for a context; bumped whenever its state is lost.
    pub fn generation(&self, context: &str, reset: bool) -> u64 {
        let Ok(mut g) = self.generations.lock() else {
            return 1;
        };
        let e = g.entry(context.to_owned()).or_insert(1);
        if reset {
            *e += 1;
        }
        *e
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
    write: Write,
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
}

const JOURNAL_BATCH: usize = 256;

impl Journal {
    fn start(store: Arc<Store>) -> Self {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Entry>(4096);
        tokio::spawn(async move {
            while let Some(first) = rx.recv().await {
                let mut batch = vec![first];
                while batch.len() < JOURNAL_BATCH {
                    match rx.try_recv() {
                        Ok(e) => batch.push(e),
                        Err(_) => break,
                    }
                }
                let store = store.clone();
                let (writes, acks): (Vec<_>, Vec<_>) =
                    batch.into_iter().map(|e| (e.write, e.done)).unzip();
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
        });
        Self { tx }
    }

    async fn submit(&self, write: Write, wait: bool) {
        let (done, rx) = tokio::sync::oneshot::channel();
        if self
            .tx
            .send(Entry {
                write,
                done: wait.then_some(done),
            })
            .await
            .is_ok()
            && wait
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
        self.submit(write, true).await;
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
        Some("suspended by owner") => "owner",
        Some("frozen too long") => "frozen_too_long",
        Some("the daemon restarted") => "restart",
        Some("thaw failed") => "thaw_failed",
        Some(_) => "error",
    }
}

/// A runtime's name for metric labels: its tier, `light` or `gvisor`.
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

/// `500m`, `2`, `1.5` CPUs as millicores.
pub fn parse_cpu(s: &str) -> Option<u64> {
    if let Some(m) = s.strip_suffix('m') {
        return m.parse().ok();
    }
    s.parse::<f64>()
        .ok()
        .filter(|v| *v > 0.0)
        .map(|v| (v * 1000.0).round() as u64)
}

/// `512Mi`, `1Gi`, `2G`, `1048576` as bytes.
pub fn parse_memory(s: &str) -> Option<u64> {
    let units: [(&str, u64); 8] = [
        ("Ki", 1 << 10),
        ("Mi", 1 << 20),
        ("Gi", 1 << 30),
        ("Ti", 1 << 40),
        ("K", 1000),
        ("M", 1_000_000),
        ("G", 1_000_000_000),
        ("T", 1_000_000_000_000),
    ];
    for (u, mult) in units {
        if let Some(n) = s.strip_suffix(u) {
            return n.parse::<u64>().ok().and_then(|n| n.checked_mul(mult));
        }
    }
    s.parse().ok()
}

/// `30s`, `10m`, `1h`, or plain seconds.
pub fn parse_duration(s: &str) -> Option<Duration> {
    let (n, mult) = match s.chars().last()? {
        's' => (&s[..s.len() - 1], 1),
        'm' => (&s[..s.len() - 1], 60),
        'h' => (&s[..s.len() - 1], 3600),
        _ => (s, 1),
    };
    n.parse::<u64>().ok().map(|n| Duration::from_secs(n * mult))
}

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

impl AgentManager {
    pub fn new(store: Arc<Store>, cfg: AgentsConfig) -> Arc<Self> {
        Arc::new(Self {
            journal: Journal::start(store.clone()),
            store,
            cfg,
            live: Mutex::default(),
            by_name: Mutex::default(),
            starting: Mutex::default(),
        })
    }

    /// Thaws a frozen agent before a call uses it, and marks it used, so the reaper cannot
    /// freeze it between this check and the call (freezing needs a full idle period).
    async fn awake(&self, l: Arc<Live>) -> Result<Arc<Live>, ApiErr> {
        let mut park = l.park.lock().await;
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
                self.suspend(&l.uid, "thaw failed").await;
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
        Ok(l)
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
                *park = Some(Instant::now());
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

    /// Removes a running agent from both tables.
    fn forget(&self, uid: &str) -> Option<Arc<Live>> {
        let live = self.live.lock().ok().and_then(|mut l| l.remove(uid))?;
        if let Ok(mut m) = self.by_name.lock() {
            m.remove(&(live.tenant.clone(), live.name.clone()));
        }
        Some(live)
    }

    pub fn store(&self) -> &Arc<Store> {
        &self.store
    }

    fn get_live(&self, uid: &str) -> Option<Arc<Live>> {
        self.live.lock().ok()?.get(uid).cloned()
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
        Ok((runtime, class, rc))
    }

    /// The running agent, starting its sandbox if needed (Created or Suspended → Running).
    pub async fn live(&self, tenant: &str, name: &str) -> Result<Arc<Live>, ApiErr> {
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
        let agent = self
            .get(tenant, AGENT, name)
            .await?
            .ok_or_else(|| ApiErr::not_found(format!("agent {name} not found")))?;
        let uid = agent.metadata.uid.clone().unwrap_or_default();
        let spec: AgentSpec =
            serde_json::from_value(agent.spec.clone()).map_err(ApiErr::internal)?;
        if spec.state == DesiredState::Suspended {
            return Err(ApiErr::new(
                StatusCode::CONFLICT,
                "agent_suspended",
                format!("agent {name} is suspended by its owner; set spec.state to Running"),
            ));
        }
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
        self.start(tenant, agent, spec).await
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
        if let Some(max) = crate::handlers::quota(&self.store, tenant)
            .await?
            .and_then(|q| q.max_running)
        {
            let running = self
                .live
                .lock()
                .map(|l| l.values().filter(|a| a.tenant == tenant).count())
                .unwrap_or(0);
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
        let layers = basera_policy::validate(&PolicyLayers {
            platform: basera_policy::platform_default(),
            tenant: tenant_layer,
            agent: agent_layer,
        })
        .map_err(|e| ApiErr::invalid("invalid policy", vec![e.to_string()]))?;
        let effective = basera_policy::effective(&layers);
        let wants_ports = effective.net.as_ref().is_some_and(|n| !n.is_empty())
            || layers.iter().any(|(_, l)| l.net.is_some());
        let min_abi = rc
            .min_landlock_abi
            .unwrap_or(1)
            .max(if wants_ports { 4 } else { 1 });
        let resources = limits(class.resources.as_ref(), spec.resources.as_ref())?;
        let idle = spec
            .idle_timeout
            .as_deref()
            .or(class.idle_timeout.as_deref())
            .and_then(parse_duration)
            .unwrap_or(self.cfg.default_idle);
        let suspend_after = spec
            .suspend_after
            .as_deref()
            .or(class.suspend_after.as_deref())
            .and_then(parse_duration)
            .unwrap_or(self.cfg.default_suspend_after);

        let mut env = class.env.clone();
        let gateway = if caps.egress {
            let net = effective.net.clone();
            let policy: egress::Policy = Arc::new(move |host: &str, port: u16| {
                basera_policy::egress_allowed(&net, host, port)
            });
            let (tx, mut rx) = tokio::sync::mpsc::channel::<egress::Decision>(256);
            let gw = egress::start(egress::socket_path(&self.cfg.state_dir, &uid), policy, tx)
                .map_err(ApiErr::internal)?;
            let (journal, t, n, u) = (
                self.journal.clone(),
                tenant.to_owned(),
                name.clone(),
                uid.clone(),
            );
            tokio::spawn(async move {
                while let Some(d) = rx.recv().await {
                    let payload = json!({"host": d.host, "port": d.port, "allowed": d.allowed, "reason": d.reason});
                    crate::metrics::get()
                        .egress
                        .get_or_create(&crate::metrics::EgressLabels {
                            allowed: d.allowed.to_string(),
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

        let workspace = self
            .cfg
            .state_dir
            .join("workspaces")
            .join(tenant)
            .join(&uid);
        let mut b = std::fs::DirBuilder::new();
        b.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut b, 0o700);
        b.create(&workspace).map_err(ApiErr::internal)?;

        let from: Phase =
            serde_json::from_value(agent.status["phase"].clone()).unwrap_or(Phase::Created);
        if matches!(from, Phase::Suspended | Phase::Failed) {
            self.set_phase(tenant, &name, Phase::Resuming, None, None)
                .await;
        }
        let agent_ref = AgentRef {
            tenant: TenantId::new(tenant).map_err(ApiErr::internal)?,
            name: AgentName::new(&name).map_err(ApiErr::internal)?,
            uid: uid.clone(),
        };
        let sandbox = SandboxSpec {
            layers: layers.clone(),
            resources,
            min_landlock_abi: min_abi,
            egress_socket: gateway.as_ref().map(|g| g.socket.clone()),
        };
        // A suspended agent with a checkpoint comes back with its processes and memory; if that
        // fails it starts fresh over the same files.
        let snapshot = agent.status["snapshot"].as_str().map(PathBuf::from);
        if let Some(dir) =
            snapshot.filter(|d| d.exists() && caps.checkpoint == basera_core::Checkpoint::Memory)
        {
            let restoring = Instant::now();
            let restored = tokio::time::timeout(
                START_TIMEOUT,
                runtime.restore(&agent_ref, &workspace, &sandbox, &dir),
            )
            .await;
            if matches!(restored, Ok(Ok(_))) {
                crate::metrics::get().start(
                    &runtime_label(runtime.as_ref()),
                    "restore",
                    restoring.elapsed(),
                );
            }
            let _ = std::fs::remove_dir_all(&dir);
            match restored {
                Ok(Ok(w)) => {
                    return self
                        .finish_start(
                            tenant,
                            &name,
                            &uid,
                            runtime,
                            w,
                            layers,
                            effective,
                            workspace,
                            env,
                            gateway,
                            idle,
                            suspend_after,
                            caps.freeze,
                        )
                        .await;
                }
                Ok(Err(e)) => {
                    tracing::warn!(agent = %name, error = %e, "restore failed; starting fresh")
                }
                Err(_) => tracing::warn!(agent = %name, "restore timed out; starting fresh"),
            }
        }
        // A sandbox that cannot start must fail the call, not hang it.
        let creating = Instant::now();
        let created = tokio::time::timeout(
            START_TIMEOUT,
            runtime.create(&agent_ref, &workspace, &sandbox),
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
        self.finish_start(
            tenant,
            &name,
            &uid,
            runtime,
            worker,
            layers,
            effective,
            workspace,
            env,
            gateway,
            idle,
            suspend_after,
            caps.freeze,
        )
        .await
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
        env: Vec<String>,
        gateway: Option<egress::Gateway>,
        idle: Duration,
        suspend_after: Duration,
        can_freeze: bool,
    ) -> Result<Arc<Live>, ApiErr> {
        let live = Arc::new(Live {
            uid: uid.to_owned(),
            tenant: tenant.to_owned(),
            name: name.to_owned(),
            runtime,
            worker: worker.clone(),
            layers,
            effective,
            workspace,
            env,
            procs: procs::Table::default(),
            _gateway: gateway,
            idle,
            suspend_after,
            can_freeze,
            park: tokio::sync::Mutex::new(None),
            last_used: Mutex::new(Instant::now()),
            inflight: AtomicUsize::new(0),
            generations: Mutex::default(),
        });
        self.live
            .lock()
            .map_err(|_| ApiErr::internal("lock poisoned"))?
            .insert(uid.to_owned(), live.clone());
        if let Ok(mut m) = self.by_name.lock() {
            m.insert((tenant.to_owned(), name.to_owned()), uid.to_owned());
        }
        self.set_phase(tenant, name, Phase::Running, Some(worker.0), None)
            .await;
        Ok(live)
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

    /// Stops a running agent's sandbox and records Running → Suspending → Suspended.
    #[tracing::instrument(name = "agent_suspend", skip(self))]
    pub async fn suspend(&self, uid: &str, reason: &str) {
        let live = self.forget(uid);
        let Some(live) = live else { return };
        self.set_phase(
            &live.tenant,
            &live.name,
            Phase::Suspending,
            None,
            Some(reason.into()),
        )
        .await;
        for p in live.procs.all() {
            p.finish(procs::State::Killed, None);
        }
        // Runtimes that can checkpoint keep the agent's processes and memory on disk.
        let mut snapshot = None;
        if live.runtime.capabilities().checkpoint == basera_core::Checkpoint::Memory {
            let dir = self.checkpoint_dir(&live.tenant, &live.uid);
            let checkpointing = Instant::now();
            let saved = live.runtime.checkpoint(&live.worker, &dir).await;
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
        if snapshot.is_none()
            && let Err(e) = live.runtime.stop(&live.worker).await
        {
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
        };
        crate::metrics::get().transition("Suspended", reason_label(Some(reason)));
        self.journal
            .status(&live.tenant, &live.name, status, true)
            .await;
        self.journal(
            &live,
            "lifecycle",
            CONTROLLER,
            json!({"phase": "Suspended", "reason": reason, "kept": kept}),
        )
        .await;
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
        let live = self.forget(uid);
        if let Some(live) = live
            && let Err(e) = live.runtime.stop(&live.worker).await
        {
            tracing::warn!(agent = %live.name, error = %e, "stop failed");
        }
        // A suspended agent has no live sandbox, but may have a checkpoint and runtime state.
        let ckpt = self.checkpoint_dir(tenant, uid);
        if ckpt.exists() {
            let _ = std::fs::remove_dir_all(&ckpt);
        }
        for rt in self.cfg.runtimes.values() {
            let _ = rt.stop(&WorkerId(uid.to_owned())).await;
        }
        let ws = self.cfg.state_dir.join("workspaces").join(tenant).join(uid);
        if ws.exists()
            && let Err(e) = std::fs::remove_dir_all(&ws)
        {
            tracing::warn!(workspace = %ws.display(), error = %e, "could not scrub workspace");
        }
        if let Ok(mut s) = self.starting.lock() {
            s.remove(uid);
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
        let me = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(me.cfg.reap_every);
            loop {
                tick.tick().await;
                let agents: Vec<Arc<Live>> = me
                    .live
                    .lock()
                    .map(|l| l.values().cloned().collect())
                    .unwrap_or_default();
                for a in agents {
                    let frozen_since = a.park.try_lock().ok().and_then(|p| *p);
                    match frozen_since {
                        // Frozen long enough: release its memory.
                        Some(since) if since.elapsed() >= a.suspend_after => {
                            me.suspend(&a.uid, "frozen too long").await
                        }
                        Some(_) => {}
                        None if a.inflight.load(Ordering::SeqCst) == 0
                            && a.procs.running() == 0
                            && a.idle_for() >= a.idle =>
                        {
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
        let mut events = self.store.subscribe();
        tokio::spawn(async move {
            loop {
                let e = match events.recv().await {
                    Ok(e) => e,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => return,
                };
                if e.group != GROUP || e.kind != AGENT {
                    continue;
                }
                match e.event_type.as_str() {
                    EVENT_DELETED => me.scrub(&e.tenant, &e.uid).await,
                    EVENT_APPLIED
                        if e.payload["spec"]["state"] == "Suspended"
                            && me.get_live(&e.uid).is_some() =>
                    {
                        me.suspend(&e.uid, "suspended by owner").await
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
}
