use crate::config::Config;
use axum::{Json, Router, routing::get};
use basera_platform::HostReport;
use basera_server::Principal;
use basera_store::Store;
use std::sync::Arc;
#[cfg(unix)]
use std::{future::Future, io, path::Path};

/// Opens the store under `state_dir` and builds every route the daemon serves.
pub fn app(config: &Config) -> anyhow::Result<Router> {
    restrict_umask();
    raise_open_files();
    ensure_private_dir(&config.daemon.state_dir)?;
    let db = config.daemon.state_dir.join("basera.db");
    let store =
        Arc::new(Store::open(&db).map_err(|e| anyhow::anyhow!("open {}: {e}", db.display()))?);
    // Until M5 authenticates callers, whoever can open the owner-only socket is the host owner.
    let principal = Principal {
        name: format!("local:{}", whoami()),
        tenant: config.host.owner_tenant.clone(),
        platform_admin: true,
        cluster: false,
    };
    let accelerators = crate::bootstrap::accelerators(config);
    let runtimes = crate::bootstrap::runtimes(config, &accelerators);
    crate::bootstrap::ensure_defaults(&store, &runtimes, &accelerators, config)?;
    let default_idle = basera_server::agents::parse_duration(&config.agents.idle_timeout)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "agents.idle_timeout {:?} is not a duration like 10m",
                config.agents.idle_timeout
            )
        })?;
    let journal_sync = match config.agents.journal_sync.as_str() {
        "always" => basera_server::agents::JournalSync::Always,
        "interval" => basera_server::agents::JournalSync::Interval(
            basera_server::agents::parse_duration(&config.agents.journal_interval).ok_or_else(
                || {
                    anyhow::anyhow!(
                        "agents.journal_interval {:?} is not a duration like 5ms",
                        config.agents.journal_interval
                    )
                },
            )?,
        ),
        "off" => basera_server::agents::JournalSync::Off,
        other => anyhow::bail!(
            "agents.journal_sync {other:?} must be \"always\", \"interval\" or \"off\""
        ),
    };
    let snapshots = snapshot_store(&config.snapshots, &config.cluster)?;
    let snapshot_secret = snapshot_secret(&config.snapshots, &config.cluster)?;
    let snapshot_keys = snapshot_keys(&config.snapshots)?;
    if config.cluster.router.is_some() && snapshot_keys.is_none() {
        tracing::warn!("snapshots are stored unencrypted: set [snapshots] secret_key_file");
    }
    let janitor = janitor(&config.janitor)?;
    let router = router_client(&config.cluster)?;
    let uploader = router.clone().map(|r| {
        crate::snapshots::Uploader::new(
            r,
            config.daemon.state_dir.join("exports"),
            snapshot_keys.clone(),
        )
    });
    if router.is_some() {
        // A half-done restore from before a restart is never resumed.
        let _ = std::fs::remove_dir_all(config.daemon.state_dir.join("imports"));
    }
    let agents = basera_server::agents::AgentManager::new(
        store.clone(),
        basera_server::agents::AgentsConfig {
            state_dir: config.daemon.state_dir.clone(),
            owner_tenant: config.host.owner_tenant.clone(),
            runtimes,
            reap_every: std::time::Duration::from_secs(1),
            default_idle,
            default_suspend_after: basera_server::agents::parse_duration(
                &config.agents.suspend_after,
            )
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "agents.suspend_after {:?} is not a duration like 1h",
                    config.agents.suspend_after
                )
            })?,
            default_backup_every: basera_server::agents::parse_duration(
                &config.agents.backup_every,
            )
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "agents.backup_every {:?} is not a duration like 15m, or off",
                    config.agents.backup_every
                )
            })
            .map(|d| Some(d).filter(|d| *d != std::time::Duration::MAX && !d.is_zero()))?,
            journal_sync,
            images: config.images.policy()?,
            capacity: capacity(&config.cluster)?,
            snapshot_sink: uploader
                .clone()
                .map(|u| Arc::new(u) as Arc<dyn basera_server::agents::SnapshotSink>),
            router: config.cluster.router.clone(),
            snapshots,
            preview_domain: config.preview.domain.clone(),
            snapshot_secret,
            snapshot_keys,
            root_image: Some(config.agents.root_image.clone()).filter(|r| !r.is_empty()),
            presets: config.policy.presets()?,
            warm_concurrency: config.agents.warm_concurrency,
            warm_quiet: basera_server::agents::WARM_QUIET,
            max_streams: config.agents.max_streams.max(1),
            display_views: config.agents.display_views,
            display_view_idle: basera_server::agents::parse_duration(
                &config.agents.display_view_idle,
            )
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "agents.display_view_idle {:?} is not a duration like 30m",
                    config.agents.display_view_idle
                )
            })?,
            devtools_port: config.agents.devtools_port,
            display_ocr_cpu: basera_server::agents::parse_duration(&config.agents.display_ocr_cpu)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "agents.display_ocr_cpu {:?} is not a duration like 15s",
                        config.agents.display_ocr_cpu
                    )
                })?,
            root_disk: basera_server::agents::parse_memory(&config.agents.root_disk).ok_or_else(
                || anyhow::anyhow!("agents.root_disk {:?}: not a size", config.agents.root_disk),
            )?,
            labels: config
                .cluster
                .router
                .is_some()
                .then(|| chunk_labels(&config.cluster, &accelerators)),
            accelerators: Some(accelerators.clone()),
            max_watches: config.agents.max_watches,
            upstreams: config.egress.upstreams().map_err(anyhow::Error::msg)?,
            watch_timeout: basera_server::agents::parse_duration(&config.agents.watch_timeout)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "agents.watch_timeout {:?} is not a duration like 1h",
                        config.agents.watch_timeout
                    )
                })?,
            watch_max_depth: config.agents.watch_max_depth,
            disk: Some(disk_guard(&config.cluster.disk)?),
        },
    );
    if let Some((every, cfg)) = janitor {
        let agents = agents.clone();
        tokio::spawn(async move {
            // The first pass soon after start, so leftovers from a crash go early.
            let mut wait = every.min(std::time::Duration::from_secs(60));
            loop {
                tokio::time::sleep(wait).await;
                agents.janitor_pass(&cfg).await;
                wait = every;
            }
        });
    }
    agents.configure_usage(usage_config(&config.metrics)?);
    spawn_audit(config, &store, router.clone())?;
    let mut trust = cluster_trust(&config.cluster)?;
    if let (Some(reg), Some(router)) = (
        registration(&config.cluster, capacity(&config.cluster)?, &accelerators)?,
        router,
    ) {
        let Some(t) = trust.take() else {
            anyhow::bail!("a cluster chunk needs [cluster] secret_file");
        };
        // Fenced until the first renewal: routers can't reach an unregistered chunk anyway.
        let fence = Arc::new(std::sync::atomic::AtomicBool::new(true));
        trust = Some(t.with_fence(fence.clone()));
        start_chunk_lease(
            router,
            reg,
            fence,
            agents.clone(),
            uploader.clone(),
            config.cluster.suspend_when_cut_off,
            config.cluster.release_on_stop,
        );
    }
    let _ = STOP_BUDGET.set(std::time::Duration::from_secs(
        config.cluster.stop_budget_seconds,
    ));
    if let Some(file) = &config.api.admin_token_file {
        let token = std::fs::read_to_string(file)
            .map_err(|e| anyhow::anyhow!("api.admin_token_file {}: {e}", file.display()))?;
        let tenant = config
            .host
            .owner_tenant
            .as_ref()
            .map(|t| t.as_str().to_owned())
            .unwrap_or_else(|| "admin".into());
        basera_server::auth::register_admin(&store, &token, &tenant)
            .map_err(|e| anyhow::anyhow!("api.admin_token_file: {e}"))?;
        tracing::info!(tenant = %tenant, "registered the admin token from api.admin_token_file");
    }
    if let Some(addr) = &config.api.listen {
        let router = basera_server::routes_remote(store.clone(), Some(agents.clone()), trust)?;
        spawn_remote_api(addr, &config.api, router)?;
    }
    if let Some(addr) = &config.metrics.listen {
        let router = basera_server::metrics_router(store.clone(), Some(agents.clone()))?;
        let listener = std::net::TcpListener::bind(addr)
            .map_err(|e| anyhow::anyhow!("metrics listener on {addr}: {e}"))?;
        listener.set_nonblocking(true)?;
        let listener = tokio::net::TcpListener::from_std(listener)?;
        tracing::info!(addr = %addr, "serving /metrics over TCP");
        tokio::spawn(async move {
            if let Err(e) = axum::serve(nodelay(listener), router).await {
                tracing::warn!(error = %e, "metrics listener stopped");
            }
        });
    }
    if let Some(addr) = &config.gateway.listen {
        basera_core::TenantId::new(&config.gateway.tenant)
            .map_err(|e| anyhow::anyhow!("gateway.tenant: {e}"))?;
        let router = basera_server::gateway::router(
            agents.clone(),
            basera_server::gateway::GatewayConfig {
                tenant: config.gateway.tenant.clone(),
                agent_header: config.gateway.agent_header.to_ascii_lowercase(),
            },
        );
        let listener = std::net::TcpListener::bind(addr)
            .map_err(|e| anyhow::anyhow!("gateway listener on {addr}: {e}"))?;
        listener.set_nonblocking(true)?;
        let listener = tokio::net::TcpListener::from_std(listener)?;
        tracing::info!(addr = %addr, tenant = %config.gateway.tenant, "serving gateway tool calls");
        serve_network(listener, None, router);
    }
    let recovering = agents.clone();
    tokio::spawn(async move { recovering.recover().await });
    agents.prefetch(config.images.prefetch.clone());
    agents.run_background();
    Ok(
        basera_server::routes_with_agents(store, principal, Some(agents))?
            .route("/healthz", get(|| async { "ok" }))
            .route("/doctor", get(doctor)),
    )
}

#[cfg(unix)]
fn whoami() -> u32 {
    // SAFETY: geteuid has no preconditions.
    unsafe { libc::geteuid() }
}

#[cfg(not(unix))]
fn whoami() -> u32 {
    0
}

/// Files the daemon creates (the database, its WAL, the socket) are private to its user.
/// Process-wide on purpose: SQLite creates the WAL files lazily, long after open.
/// Every agent's sockets are this process's descriptors; systemd's soft limit is only 1024.
pub fn raise_open_files() {
    #[cfg(target_os = "linux")]
    {
        let mut l = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: a valid pointer to an rlimit for the kernel to fill, then to read.
        unsafe {
            if libc::getrlimit(libc::RLIMIT_NOFILE, &mut l) == 0 && l.rlim_cur < l.rlim_max {
                l.rlim_cur = l.rlim_max;
                libc::setrlimit(libc::RLIMIT_NOFILE, &l);
            }
        }
    }
}

/// Puts the agents' egress sockets on a small tmpfs, so a sandbox looking at its socket sees
/// nothing of the host disk. Needs root; elsewhere they stay on the state directory's disk.
pub fn private_egress_dir(config: &Config) {
    if whoami() != 0 {
        return;
    }
    let dir = config.daemon.state_dir.join("egress");
    if let Err(e) = basera_platform::mounts::tmpfs(&dir, 1 << 20, 0o700) {
        tracing::debug!(error = %e, "egress sockets stay on the state directory's disk");
    }
}

pub fn restrict_umask() {
    #[cfg(unix)]
    // SAFETY: umask has no preconditions.
    unsafe {
        libc::umask(0o077);
    }
}

/// Usage sampling and per-agent series from `[metrics]`. Sampling at most every 15 s keeps
/// `/stats` and the series that fresh.
fn usage_config(
    m: &crate::config::MetricsSection,
) -> anyhow::Result<basera_server::agents::usage::UsageConfig> {
    let every = basera_server::agents::parse_duration(&m.sample_interval)
        .filter(|d| !d.is_zero() && *d <= std::time::Duration::from_secs(15))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "metrics.sample_interval {:?} must be a duration from 1ms to 15s",
                m.sample_interval
            )
        })?;
    // Zero would count a sandbox's own idle overhead, keeping every agent active.
    let active_cpu_millis = basera_server::agents::parse_cpu(&m.active_cpu)
        .filter(|m| *m > 0)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "metrics.active_cpu {:?} must be a CPU amount above zero, like 50m",
                m.active_cpu
            )
        })?;
    Ok(basera_server::agents::usage::UsageConfig {
        agent_series: m.agent_series,
        max_series: m.agent_series_max,
        sample_every: every,
        active_cpu_millis,
    })
}

/// Sends the audit trail to `[audit] sinks`, and a chunk ships it to its router.
fn spawn_audit(
    config: &Config,
    store: &Arc<Store>,
    router: Option<basera_cluster::RouterClient>,
) -> anyhow::Result<()> {
    let a = &config.audit;
    if a.batch < 1 {
        anyhow::bail!("audit.batch must be at least 1");
    }
    basera_server::export::set_origin(&a.origin());
    let state = &config.daemon.state_dir;
    crate::audit::spawn_sinks(a, store, state)?;
    if let Some(r) = router {
        crate::audit::spawn_ship(store.clone(), state.clone(), r, a.batch);
    }
    Ok(())
}

/// The client for this chunk's router, when `[cluster] router` is set.
/// The single daemon's snapshot store, from `[snapshots]`.
fn snapshot_store(
    s: &crate::config::SnapshotsSection,
    cluster: &crate::config::ClusterSection,
) -> anyhow::Result<Option<Arc<dyn basera_snapshot::SnapshotStore>>> {
    if s.kind.is_empty() {
        return Ok(None);
    }
    if cluster.router.is_some() {
        anyhow::bail!(
            "[snapshots] is for a single daemon; a cluster chunk keeps snapshots through its router"
        );
    }
    let store: Arc<dyn basera_snapshot::SnapshotStore> = match s.kind.as_str() {
        "local" => {
            let dir = s
                .dir
                .clone()
                .ok_or_else(|| anyhow::anyhow!("snapshots.kind = \"local\" needs snapshots.dir"))?;
            Arc::new(basera_snapshot::LocalStore::new(dir))
        }
        "s3" => {
            let need = |v: &Option<String>, k: &str| {
                v.clone()
                    .ok_or_else(|| anyhow::anyhow!("snapshots.kind = \"s3\" needs snapshots.{k}"))
            };
            let file = s.s3_credentials_file.as_ref().ok_or_else(|| {
                anyhow::anyhow!("snapshots.kind = \"s3\" needs snapshots.s3_credentials_file")
            })?;
            let text = std::fs::read_to_string(file).map_err(|e| {
                anyhow::anyhow!("snapshots.s3_credentials_file {}: {e}", file.display())
            })?;
            let (access_key, secret_key) = basera_snapshot::parse_credentials(&text)
                .map_err(|e| anyhow::anyhow!("snapshots.s3_credentials_file: {e}"))?;
            Arc::new(basera_snapshot::S3Store::new(basera_snapshot::S3Config {
                endpoint: need(&s.s3_endpoint, "s3_endpoint")?,
                region: s.s3_region.clone(),
                bucket: need(&s.s3_bucket, "s3_bucket")?,
                prefix: s.s3_prefix.clone(),
                access_key,
                secret_key,
                path_style: s.s3_path_style,
            })?)
        }
        other => anyhow::bail!("snapshots.kind {other:?} must be \"\", \"local\" or \"s3\""),
    };
    Ok(Some(store))
}

/// The key sealing env values in snapshot records, from `[snapshots] secret_key_file`.
fn snapshot_secret(
    s: &crate::config::SnapshotsSection,
    cluster: &crate::config::ClusterSection,
) -> anyhow::Result<Option<basera_server::agents::sealed::SnapshotSecret>> {
    let Some(file) = &s.secret_key_file else {
        return Ok(None);
    };
    // A chunk keeps its snapshots through its router, with no store of its own.
    if s.kind.is_empty() && cluster.router.is_none() {
        anyhow::bail!("snapshots.secret_key_file needs snapshots.kind or cluster.router");
    }
    let raw = std::fs::read(file)
        .map_err(|e| anyhow::anyhow!("snapshots.secret_key_file {}: {e}", file.display()))?;
    basera_server::agents::sealed::SnapshotSecret::from_file_contents(&raw)
        .map(Some)
        .map_err(|e| anyhow::anyhow!("snapshots.secret_key_file {}: {e}", file.display()))
}

/// The keys snapshots are encrypted and opened with, from `[snapshots]`; `None` without
/// `secret_key_file`.
fn snapshot_keys(
    s: &crate::config::SnapshotsSection,
) -> anyhow::Result<Option<basera_snapshot::Keyring>> {
    let read = |what: &str, file: &std::path::Path| {
        let raw = std::fs::read(file)
            .map_err(|e| anyhow::anyhow!("snapshots.{what} {}: {e}", file.display()))?;
        basera_snapshot::Key::from_file_contents(&raw)
            .map_err(|e| anyhow::anyhow!("snapshots.{what} {}: {e}", file.display()))
    };
    let Some(file) = &s.secret_key_file else {
        if !s.previous_key_files.is_empty() || s.require_encryption {
            anyhow::bail!(
                "snapshots.previous_key_files and require_encryption need snapshots.secret_key_file"
            );
        }
        return Ok(None);
    };
    Ok(Some(basera_snapshot::Keyring {
        current: Some(read("secret_key_file", file)?),
        previous: s
            .previous_key_files
            .iter()
            .map(|f| read("previous_key_files", f))
            .collect::<anyhow::Result<_>>()?,
        require_encryption: s.require_encryption,
    }))
}

/// The janitor's interval and limits, from `[janitor]`; `None` when it is off.
fn janitor(
    j: &crate::config::JanitorSection,
) -> anyhow::Result<Option<(std::time::Duration, basera_server::agents::JanitorConfig)>> {
    let every = basera_server::agents::parse_duration(&j.interval).ok_or_else(|| {
        anyhow::anyhow!(
            "janitor.interval {:?} is not a duration like 10m, or off",
            j.interval
        )
    })?;
    if every == std::time::Duration::MAX {
        return Ok(None);
    }
    let grace = basera_server::agents::parse_duration(&j.grace)
        .ok_or_else(|| anyhow::anyhow!("janitor.grace {:?} is not a duration like 10m", j.grace))?;
    let max = basera_server::agents::parse_memory(&j.image_cache_max).ok_or_else(|| {
        anyhow::anyhow!(
            "janitor.image_cache_max {:?} is not a size like 10Gi",
            j.image_cache_max
        )
    })?;
    Ok(Some((
        every,
        basera_server::agents::JanitorConfig {
            image_cache_max_bytes: max,
            grace,
            prune_snapshots: j.prune_snapshots,
            dry_run: j.dry_run,
        },
    )))
}

fn router_client(
    c: &crate::config::ClusterSection,
) -> anyhow::Result<Option<basera_cluster::RouterClient>> {
    let Some(router) = &c.router else {
        return Ok(None);
    };
    let file = c
        .secret_file
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("a cluster chunk needs [cluster] secret_file"))?;
    let secret = std::fs::read_to_string(file)
        .map_err(|e| anyhow::anyhow!("cluster.secret_file {}: {e}", file.display()))?;
    basera_cluster::RouterClient::new(router, &c.pool, &secret)
        .map(Some)
        .map_err(|e| anyhow::anyhow!("cluster.router: {e}"))
}

/// Keeps this chunk's lease through its router, and settles local copies of agents the cluster
/// no longer assigns here (RFC-0009).
fn start_chunk_lease(
    router: basera_cluster::RouterClient,
    reg: basera_cluster::ChunkRegistration,
    fence: Arc<std::sync::atomic::AtomicBool>,
    agents: Arc<basera_server::agents::AgentManager>,
    uploader: Option<crate::snapshots::Uploader>,
    suspend_when_cut_off: bool,
    release_on_stop: bool,
) {
    tracing::info!(chunk = %reg.id, pool = %reg.pool, router = %router.base(), "joining the cluster");
    let reporting = agents.clone();
    let pause = crate::cutoff::CutOff::new(agents.clone());
    let stop: Arc<basera_cluster::StopSignal> = Default::default();
    if release_on_stop {
        let _ = STOP.set((stop.clone(), uploader.clone()));
    }
    // A copy recorded since the last renewal (through a router this chunk still reaches) may let
    // the agent wake elsewhere.
    if let Some(u) = &uploader {
        let p = pause.clone();
        u.on_recorded(Arc::new(move |tenant, name| p.recorded(tenant, name)));
        let a = agents.clone();
        u.on_live(Arc::new(move |tenant, name| a.is_live(tenant, name)));
    }
    let copies = crate::copies::Copies::new(router.clone(), reg.id.clone(), agents);
    let tracking = pause.clone();
    let on_assigned: basera_cluster::OnAssigned = Arc::new(move |assigned| {
        tracking.assigned(&assigned);
        let copies = copies.clone();
        tokio::spawn(async move { copies.settle(assigned).await });
    });
    let sizing = reporting.clone();
    let wanted = reporting.clone();
    let shares = reporting.clone();
    let warm: basera_cluster::WarmCounts = Arc::new(move || reporting.warm_counts());
    let warm_wanted: basera_cluster::WarmCounts = Arc::new(move || wanted.warm_wanted());
    let on_warm_shares: basera_cluster::OnWarmShares = Arc::new(move |s| shares.set_warm_shares(s));
    let disk: basera_cluster::DiskCounts = Arc::new(move || sizing.disk_report().map(chunk_disk));
    basera_cluster::ChunkLease::start_hooked(
        Arc::new(router),
        reg,
        std::time::Duration::from_secs(2),
        std::time::Duration::from_secs(10),
        fence,
        basera_cluster::LeaseHooks {
            on_assigned: Some(on_assigned),
            warm: Some(warm),
            warm_wanted: Some(warm_wanted),
            on_warm_shares: Some(on_warm_shares),
            disk: Some(disk),
            on_cut_off: suspend_when_cut_off.then(|| {
                let p = pause.clone();
                Arc::new(move || p.cut_off()) as basera_cluster::OnCutOff
            }),
            on_back: suspend_when_cut_off.then(|| {
                let p = pause.clone();
                Arc::new(move |assigned| {
                    p.back(assigned);
                }) as basera_cluster::OnAssigned
            }),
            stop: Some(stop),
        },
    );
}

/// Set on a cluster chunk that hands its agents on when it stops: its lease and its uploader.
type Stopper = (
    Arc<basera_cluster::StopSignal>,
    Option<crate::snapshots::Uploader>,
);
static STOP: std::sync::OnceLock<Stopper> = std::sync::OnceLock::new();

/// How long a stop may take to suspend agents and upload their snapshots (`[cluster]
/// stop_budget_seconds`).
static STOP_BUDGET: std::sync::OnceLock<std::time::Duration> = std::sync::OnceLock::new();

/// The label saying whether a chunk runs in a virtual machine: placement can keep agents on
/// bare metal, where gVisor's syscalls and page faults cost several times less.
pub const VIRTUALIZED_LABEL: &str = "basera.dev/virtualized";

/// Labels a chunk carries from what it detects about its host, given `/proc/cpuinfo`. x86
/// CPUs list `hypervisor` among their flags inside a VM; without a flags line nothing is said.
fn host_labels(cpuinfo: &str) -> std::collections::BTreeMap<String, String> {
    let flags = cpuinfo
        .lines()
        .find(|l| l.split(':').next().is_some_and(|k| k.trim() == "flags"))
        .and_then(|l| l.split_once(':').map(|(_, v)| v.to_owned()));
    flags
        .map(|f| {
            let vm = f.split_whitespace().any(|x| x == "hypervisor");
            (VIRTUALIZED_LABEL.to_owned(), vm.to_string())
        })
        .into_iter()
        .collect()
}

/// A chunk's labels: what the host is and the accelerators it offers, then the operator's,
/// which win.
fn chunk_labels(
    c: &crate::config::ClusterSection,
    accelerators: &basera_platform::Inventory,
) -> std::collections::BTreeMap<String, String> {
    let mut labels = host_labels(&std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default());
    labels.extend(accelerators.labels());
    labels.extend(c.labels.clone());
    labels
}

/// This daemon's chunk registration when `[cluster] router` is set.
fn registration(
    c: &crate::config::ClusterSection,
    capacity: Option<basera_server::agents::Capacity>,
    accelerators: &basera_platform::Inventory,
) -> anyhow::Result<Option<basera_cluster::ChunkRegistration>> {
    if c.router.is_none() {
        return Ok(None);
    }
    let cap = capacity
        .ok_or_else(|| anyhow::anyhow!("a cluster chunk needs [cluster] cpu and memory"))?;
    let endpoint = c
        .endpoint
        .clone()
        .ok_or_else(|| anyhow::anyhow!("a cluster chunk needs [cluster] endpoint"))?;
    let id = c
        .chunk_id
        .clone()
        .or_else(|| std::env::var("HOSTNAME").ok())
        .or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .ok()
                .map(|h| h.trim().to_owned())
        })
        .filter(|id| !id.is_empty())
        .ok_or_else(|| anyhow::anyhow!("set [cluster] chunk_id"))?;
    let labels = chunk_labels(c, accelerators);
    Ok(Some(basera_cluster::ChunkRegistration {
        warm_wanted: serde_json::json!({}),
        stopping: false,
        id,
        pool: c.pool.clone(),
        endpoint,
        labels: serde_json::to_value(labels)?,
        warm: serde_json::json!({}),
        capacity: basera_cluster::ChunkCapacity {
            cpu_millis: cap.cpu_millis as i64,
            memory_bytes: cap.memory_bytes as i64,
            cpu_overcommit: cap.cpu_overcommit,
            devices: accelerators.offered(),
            disk: None,
        },
    }))
}

fn cluster_trust(
    c: &crate::config::ClusterSection,
) -> anyhow::Result<Option<basera_server::cluster_auth::ClusterTrust>> {
    let Some(file) = &c.secret_file else {
        return Ok(None);
    };
    let secret = std::fs::read_to_string(file)
        .map_err(|e| anyhow::anyhow!("cluster.secret_file {}: {e}", file.display()))?;
    let trust = basera_server::cluster_auth::ClusterTrust::new(secret)
        .map_err(|e| anyhow::anyhow!("cluster.secret_file: {e}"))?;
    Ok(Some(match &c.tenant {
        Some(t) => trust.with_tenant(
            basera_core::TenantId::new(t).map_err(|e| anyhow::anyhow!("cluster.tenant: {e}"))?,
        ),
        None => trust,
    }))
}

/// `[cluster.disk]` as the agent manager applies it.
fn disk_guard(d: &crate::config::DiskSection) -> anyhow::Result<basera_server::agents::DiskGuard> {
    let bad = |what: &str, v: &str| anyhow::anyhow!("cluster.disk.{what} {v:?} is not a quantity");
    Ok(basera_server::agents::DiskGuard {
        floor_bytes: basera_server::agents::parse_memory(&d.floor)
            .ok_or_else(|| bad("floor", &d.floor))?,
        floor_percent: d.floor_percent.min(100),
        overcommit: d
            .overcommit
            .parse::<f64>()
            .ok()
            .filter(|o| o.is_finite())
            .ok_or_else(|| bad("overcommit", &d.overcommit))?
            .max(1.0),
        reserve_checkpoints: d.reserve_checkpoints,
        space: basera_server::agents::statvfs,
    })
}

/// What a renewal tells the cluster about this chunk's disk.
fn chunk_disk(r: basera_server::agents::DiskReport) -> basera_cluster::ChunkDisk {
    let n = |b: u64| i64::try_from(b).unwrap_or(i64::MAX);
    basera_cluster::ChunkDisk {
        free_bytes: n(r.free_bytes),
        total_bytes: n(r.total_bytes),
        promised_bytes: n(r.promised_bytes),
        checkpoint_reserve_bytes: n(r.checkpoint_reserve_bytes),
        floor_bytes: n(r.floor_bytes),
        overcommit: r.overcommit,
        reserve_checkpoints: r.reserve_checkpoints,
    }
}

fn capacity(
    c: &crate::config::ClusterSection,
) -> anyhow::Result<Option<basera_server::agents::Capacity>> {
    use basera_server::agents::{parse_cpu, parse_memory};
    let bad = |what: &str, v: &str| anyhow::anyhow!("cluster.{what} {v:?} is not a quantity");
    let (cpu_millis, memory_bytes) = if let Some(dir) = &c.capacity_dir {
        let read = |f: &str| -> anyhow::Result<u64> {
            let p = dir.join(f);
            let v =
                std::fs::read_to_string(&p).map_err(|e| anyhow::anyhow!("{}: {e}", p.display()))?;
            v.trim().parse().map_err(|_| bad(f, v.trim()))
        };
        let reserved = parse_memory(&c.reserved_memory)
            .ok_or_else(|| bad("reserved_memory", &c.reserved_memory))?;
        (
            read("cpu_millicores")?,
            read("memory_bytes")?.saturating_sub(reserved),
        )
    } else {
        let (Some(cpu), Some(mem)) = (&c.cpu, &c.memory) else {
            return Ok(None);
        };
        (
            parse_cpu(cpu).ok_or_else(|| bad("cpu", cpu))?,
            parse_memory(mem).ok_or_else(|| bad("memory", mem))?,
        )
    };
    Ok(Some(basera_server::agents::Capacity {
        cpu_millis,
        memory_bytes,
        cpu_overcommit: c
            .cpu_overcommit
            .parse::<f64>()
            .map_err(|_| bad("cpu_overcommit", &c.cpu_overcommit))?
            .max(1.0),
        default_cpu_millis: parse_cpu(&c.default_cpu)
            .ok_or_else(|| bad("default_cpu", &c.default_cpu))?,
        default_memory_bytes: parse_memory(&c.default_memory)
            .ok_or_else(|| bad("default_memory", &c.default_memory))?,
    }))
}

/// Creates `dir` as 0700, or checks an existing one: it must belong to us, and group or other
/// access is removed. Directories made by a package manager are often 0755.
pub fn ensure_private_dir(dir: &std::path::Path) -> anyhow::Result<()> {
    let mut b = std::fs::DirBuilder::new();
    b.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut b, 0o700);
    b.create(dir)
        .map_err(|e| anyhow::anyhow!("create {}: {e}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let meta = std::fs::symlink_metadata(dir)?;
        if !meta.is_dir() {
            anyhow::bail!("{} is not a directory", dir.display());
        }
        if meta.uid() != whoami() {
            anyhow::bail!(
                "{} is owned by uid {}, not this daemon's uid {}; refusing to use it",
                dir.display(),
                meta.uid(),
                whoami()
            );
        }
        if meta.mode() & 0o077 != 0 {
            tracing::warn!(dir = %dir.display(), mode = format!("{:o}", meta.mode() & 0o777), "tightening to 0700");
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
        }
    }
    Ok(())
}

async fn doctor() -> Result<Json<HostReport>, (axum::http::StatusCode, String)> {
    // Probes fork and run runsc, so keep them off the async workers.
    tokio::task::spawn_blocking(crate::host::report)
        .await
        .map(Json)
        .map_err(|e| (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}

/// Identity of the process on the other end of the control socket.
#[cfg(unix)]
#[derive(Debug, Clone, Copy)]
pub struct PeerCred {
    pub uid: Option<u32>,
}

#[cfg(unix)]
impl
    axum::extract::connect_info::Connected<
        axum::serve::IncomingStream<'_, tokio::net::UnixListener>,
    > for PeerCred
{
    fn connect_info(s: axum::serve::IncomingStream<'_, tokio::net::UnixListener>) -> Self {
        PeerCred {
            uid: s.io().peer_cred().ok().map(|c| c.uid()),
        }
    }
}

/// File modes already keep others out; checking the kernel's view of the peer also fails
/// closed if the socket is ever exposed by a bind mount or a loose parent directory.
#[cfg(unix)]
async fn same_user_only(
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<PeerCred>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    if peer.uid == Some(whoami()) {
        next.run(req).await
    } else {
        tracing::warn!(peer_uid = ?peer.uid, "refused connection from another user");
        (axum::http::StatusCode::FORBIDDEN, "forbidden").into_response()
    }
}

/// Serves on a Unix socket only the daemon's user can use, until `shutdown` resolves.
#[cfg(unix)]
pub async fn serve_unix(
    socket: &Path,
    app: Router,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};

    restrict_umask();
    if let Some(dir) = socket.parent() {
        ensure_private_dir(dir).map_err(io::Error::other)?;
    }
    // Only ever remove a stale socket; a regular file or symlink here is someone else's.
    match std::fs::symlink_metadata(socket) {
        Ok(m) if m.file_type().is_socket() => std::fs::remove_file(socket)?,
        Ok(_) => {
            return Err(io::Error::other(format!(
                "{} exists and is not a socket",
                socket.display()
            )));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let listener = tokio::net::UnixListener::bind(socket)?;
    std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600))?;
    tracing::info!(socket = %socket.display(), "listening");
    let app = app.layer(axum::middleware::from_fn(same_user_only));
    let (taken, network) = tokio::sync::oneshot::channel();
    let shutdown = async move {
        shutdown.await;
        // First, so routers place nothing more here while calls under way finish.
        if let Some((lease, _)) = STOP.get() {
            lease.stop();
        }
        let _ = taken.send(stop_network());
    };
    let result = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<PeerCred>(),
    )
    .with_graceful_shutdown(shutdown)
    .await;
    let _ = std::fs::remove_file(socket);
    // Calls already under way on the network API finish before their agents are checkpointed.
    if let Ok(handles) = network.await {
        calls_done(handles, CALLS_GRACE).await;
    }
    // Only now: a call could still have started an agent after its last suspend.
    if let Some((_, Some(u))) = STOP.get() {
        u.begin_stop();
    }
    // Running gVisor agents are checkpointed so they come back with their memory, and an
    // interval journal is flushed. The lease keeps renewing throughout, so the cluster releases
    // each agent as its snapshot is recorded instead of declaring the chunk lost.
    let budget = STOP_BUDGET
        .get()
        .copied()
        .unwrap_or(std::time::Duration::from_secs(30));
    let deadline = tokio::time::Instant::now() + budget;
    basera_server::agents::shutdown_all(budget).await;
    if let Some((_, Some(u))) = STOP.get() {
        u.release_settled().await;
    }
    // A chunk's last snapshots must reach object storage before it goes.
    crate::snapshots::drain(deadline.saturating_duration_since(tokio::time::Instant::now())).await;
    result
}

/// A TCP listener whose connections send small writes at once: with Nagle on, each chunk of
/// a streamed reply waits for the peer's delayed ACK, about 40 ms.
pub fn nodelay(
    l: tokio::net::TcpListener,
) -> axum::serve::TapIo<tokio::net::TcpListener, fn(&mut tokio::net::TcpStream)> {
    fn set(s: &mut tokio::net::TcpStream) {
        if let Err(e) = s.set_nodelay(true) {
            tracing::debug!(error = %e, "could not set TCP_NODELAY");
        }
    }
    axum::serve::ListenerExt::tap_io(l, set as fn(&mut tokio::net::TcpStream))
}

/// Resolves on SIGTERM (how systemd stops services) or Ctrl-C.
#[cfg(unix)]
pub async fn shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    let term = signal(SignalKind::terminate());
    let ctrl_c = tokio::signal::ctrl_c();
    match term {
        Ok(mut term) => {
            tokio::select! {
                _ = term.recv() => {}
                _ = ctrl_c => {}
            }
        }
        Err(_) => {
            let _ = ctrl_c.await;
        }
    }
}

/// The network API. With a certificate it speaks TLS; without one it refuses non-loopback
/// addresses unless `allow_plaintext` says the network is protected some other way.
fn spawn_remote_api(
    addr: &str,
    api: &crate::config::ApiSection,
    router: Router,
) -> anyhow::Result<()> {
    let sock: std::net::SocketAddr = addr
        .parse()
        .map_err(|e| anyhow::anyhow!("api.listen {addr:?}: {e}"))?;
    let tls = match (&api.tls_cert, &api.tls_key) {
        (Some(cert), Some(key)) => Some(tls_acceptor(cert, key)?),
        (None, None) => None,
        _ => anyhow::bail!("api.tls_cert and api.tls_key go together"),
    };
    if tls.is_none() && !sock.ip().is_loopback() && !api.allow_plaintext {
        anyhow::bail!(
            "api.listen {addr} is not a loopback address: set api.tls_cert and api.tls_key, or api.allow_plaintext = true if the network is protected otherwise"
        );
    }
    let listener = std::net::TcpListener::bind(sock)
        .map_err(|e| anyhow::anyhow!("api listener on {addr}: {e}"))?;
    listener.set_nonblocking(true)?;
    let listener = tokio::net::TcpListener::from_std(listener)?;
    tracing::info!(addr = %addr, tls = tls.is_some(), "serving the API over TCP (bearer tokens required)");
    serve_network(listener, tls, router);
    Ok(())
}

/// A network listener that stops taking calls when the daemon stops.
struct Listening {
    stop: tokio::sync::oneshot::Sender<()>,
    /// Set as it stops: each answer then closes its connection.
    draining: Arc<std::sync::atomic::AtomicBool>,
    /// Ends once the calls it was serving have.
    done: tokio::task::JoinHandle<()>,
}

/// The daemon's API and gateway listeners. They stop before agents are checkpointed, so no call
/// starts on an agent being suspended; a cluster router tries a refused connection again.
static NETWORK: std::sync::Mutex<Vec<Listening>> = std::sync::Mutex::new(Vec::new());

/// How long calls already under way on the network listeners get when the daemon stops.
pub const CALLS_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// Most queued connections a stopping listener serves before it closes: a client still dialling
/// can't keep it open.
const QUEUED_MAX: usize = 1024;

/// How long a stopping listener keeps the connections it has: longer than a router keeps an
/// idle one (`basera_router::state::POOL_IDLE`), so one it then closes is one no router sends on.
const KEEP_DRAIN: std::time::Duration = std::time::Duration::from_secs(3);

/// Serves `router` on `listener`, over TLS with `tls`. Stopping refuses new connections at once
/// and keeps the open ones for [`KEEP_DRAIN`], each closed after its next answer: a server that
/// closes a kept connection as a call arrives on it loses the call, with nothing to say whether
/// it ran, so a router can't send it again.
fn serve_network(
    listener: tokio::net::TcpListener,
    tls: Option<tokio_rustls::TlsAcceptor>,
    router: Router,
) {
    use hyper_util::rt::{TokioExecutor, TokioIo};
    let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
    let draining = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let router = router.layer(axum::middleware::from_fn_with_state(
        draining.clone(),
        close_when_draining,
    ));
    let done = tokio::spawn(async move {
        let graceful = hyper_util::server::graceful::GracefulShutdown::new();
        let serve = |tcp: tokio::net::TcpStream| {
            let _ = tcp.set_nodelay(true);
            let (tls, router, watcher) = (tls.clone(), router.clone(), graceful.watcher());
            tokio::spawn(async move {
                let svc = hyper_util::service::TowerToHyperService::new(router);
                let http = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                match tls {
                    Some(acceptor) => {
                        let Ok(stream) = acceptor.accept(tcp).await else {
                            return;
                        };
                        let conn = http.serve_connection_with_upgrades(TokioIo::new(stream), svc);
                        let _ = watcher.watch(conn.into_owned()).await;
                    }
                    None => {
                        let conn = http.serve_connection_with_upgrades(TokioIo::new(tcp), svc);
                        let _ = watcher.watch(conn.into_owned()).await;
                    }
                }
            });
        };
        loop {
            tokio::select! {
                accepted = listener.accept() => if let Ok((tcp, _)) = accepted {
                    serve(tcp);
                },
                _ = &mut stopped => break,
            }
        }
        // Connections the kernel completed before the stop wait in its queue, and closing the
        // listener would reset them mid-request: serve them first, each closed after its answer.
        if let Ok(queued) = listener.into_std() {
            for _ in 0..QUEUED_MAX {
                let Ok((tcp, _)) = queued.accept() else { break };
                if let Ok(tcp) = tcp
                    .set_nonblocking(true)
                    .and_then(|()| tokio::net::TcpStream::from_std(tcp))
                {
                    serve(tcp);
                }
            }
        }
        let until = tokio::time::Instant::now() + KEEP_DRAIN;
        while graceful.count() > 0 && tokio::time::Instant::now() < until {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        graceful.shutdown().await;
    });
    if let Ok(mut n) = NETWORK.lock() {
        n.push(Listening {
            stop,
            draining,
            done,
        });
    }
}

/// Once the listener stops, an answer closes its connection, so the caller takes a new one,
/// which is refused, and sends again. A protocol switch keeps its connection.
async fn close_when_draining(
    axum::extract::State(draining): axum::extract::State<Arc<std::sync::atomic::AtomicBool>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let mut resp = next.run(req).await;
    if draining.load(std::sync::atomic::Ordering::SeqCst)
        && resp.status() != axum::http::StatusCode::SWITCHING_PROTOCOLS
    {
        resp.headers_mut().insert(
            axum::http::header::CONNECTION,
            axum::http::HeaderValue::from_static("close"),
        );
    }
    resp
}

/// Stops every network listener taking new connections; the handles end once their calls have.
pub fn stop_network() -> Vec<tokio::task::JoinHandle<()>> {
    let all = NETWORK
        .lock()
        .map(|mut n| std::mem::take(&mut *n))
        .unwrap_or_default();
    all.into_iter()
        .map(|l| {
            l.draining.store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = l.stop.send(());
            l.done
        })
        .collect()
}

/// Waits up to `grace` for the calls of listeners [`stop_network`] stopped.
pub async fn calls_done(handles: Vec<tokio::task::JoinHandle<()>>, grace: std::time::Duration) {
    if handles.is_empty() {
        return;
    }
    let all = async {
        for h in handles {
            let _ = h.await;
        }
    };
    if tokio::time::timeout(grace, all).await.is_err() {
        tracing::warn!("calls still open on the network API are cut");
    }
}

fn tls_acceptor(
    cert: &std::path::Path,
    key: &std::path::Path,
) -> anyhow::Result<tokio_rustls::TlsAcceptor> {
    use anyhow::Context;
    let certs = rustls_pemfile::certs(&mut std::io::BufReader::new(
        std::fs::File::open(cert).with_context(|| format!("{}", cert.display()))?,
    ))
    .collect::<Result<Vec<_>, _>>()
    .with_context(|| format!("certificates in {}", cert.display()))?;
    let key = rustls_pemfile::private_key(&mut std::io::BufReader::new(
        std::fs::File::open(key).with_context(|| format!("{}", key.display()))?,
    ))
    .with_context(|| format!("key in {}", key.display()))?
    .ok_or_else(|| anyhow::anyhow!("no private key in {}", key.display()))?;
    let cfg = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
        // ring has no post-quantum key exchange yet; moving providers is a change of its own.
        #[allow(deprecated)]
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()?
    .with_no_client_auth()
    .with_single_cert(certs, key)?;
    Ok(tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(cfg)))
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn get(socket: &Path, path: &str) -> String {
        let mut s = tokio::net::UnixStream::connect(socket).await.unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: basera\r\nConnection: close\r\n\r\n");
        s.write_all(req.as_bytes()).await.unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).await.unwrap();
        out
    }

    #[tokio::test]
    async fn stopping_refuses_new_network_calls_and_finishes_those_under_way() {
        let _one = NETWORK_TESTS.lock().await;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let app = Router::new().route(
            "/slow",
            axum::routing::get(|| async {
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                "done"
            }),
        );
        serve_network(l, None, app);
        let slow = tokio::spawn(async move {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            s.write_all(b"GET /slow HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut out = String::new();
            s.read_to_string(&mut out).await.unwrap();
            out
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let handles = stop_network();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            tokio::net::TcpStream::connect(addr).await.is_err(),
            "new connections are refused"
        );
        calls_done(handles, std::time::Duration::from_secs(5)).await;
        assert!(
            slow.await.unwrap().ends_with("done"),
            "the call under way finished"
        );
    }

    /// One test at a time stops the process's network listeners.
    static NETWORK_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stopping_listener_loses_no_call_a_router_sends_on_a_kept_connection() {
        let _one = NETWORK_TESTS.lock().await;
        // ring has no post-quantum key exchange yet; moving providers is a change of its own.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/call", l.local_addr().unwrap());
        let app = Router::new().route("/call", axum::routing::post(|| async { "ok" }));
        assert!(KEEP_DRAIN > basera_router::state::POOL_IDLE);
        serve_network(l, None, app);
        let http = basera_router::state::chunk_client().unwrap();
        let stop_at = std::time::Instant::now() + std::time::Duration::from_millis(500);
        let until = stop_at + std::time::Duration::from_secs(5);
        let mut senders = vec![];
        for _ in 0..32 {
            let (http, url) = (http.clone(), url.clone());
            senders.push(tokio::spawn(async move {
                let (mut ok, mut refused, mut lost) = (0, 0, vec![]);
                while std::time::Instant::now() < until {
                    match http.post(&url).body("x").send().await {
                        Ok(r) if r.status() == 200 => ok += 1,
                        Ok(r) => lost.push(format!("status {}", r.status())),
                        // A router tries a refused connection again.
                        Err(e) if e.is_connect() => {
                            refused += 1;
                            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        }
                        Err(e) => lost.push(format!("{e:?}")),
                    }
                }
                (ok, refused, lost)
            }));
        }
        tokio::time::sleep_until(stop_at.into()).await;
        let handles = stop_network();
        let (mut ok, mut refused, mut lost) = (0, 0, vec![]);
        for s in senders {
            let (o, r, l) = s.await.unwrap();
            ok += o;
            refused += r;
            lost.extend(l);
        }
        calls_done(handles, CALLS_GRACE).await;
        assert!(ok > 100 && refused > 0, "{ok} answered, {refused} refused");
        assert!(
            lost.is_empty(),
            "{} of {ok} lost: {:?}",
            lost.len(),
            &lost[..lost.len().min(3)]
        );
    }

    #[tokio::test]
    async fn accepted_tcp_connections_send_without_delay() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let mut l = nodelay(l);
        let _client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (io, _) = axum::serve::Listener::accept(&mut l).await;
        assert!(io.nodelay().unwrap());
    }

    #[test]
    fn snapshot_store_settings_are_checked() {
        use crate::config::{ClusterSection, SnapshotsSection};
        let none = SnapshotsSection::default();
        assert!(
            snapshot_store(&none, &ClusterSection::default())
                .unwrap()
                .is_none()
        );
        let d = tempfile::tempdir().unwrap();
        let local = SnapshotsSection {
            kind: "local".into(),
            dir: Some(d.path().into()),
            ..Default::default()
        };
        assert!(
            snapshot_store(&local, &ClusterSection::default())
                .unwrap()
                .is_some()
        );
        let no_dir = SnapshotsSection {
            kind: "local".into(),
            ..Default::default()
        };
        assert!(snapshot_store(&no_dir, &ClusterSection::default()).is_err());
        let creds = d.path().join("s3");
        std::fs::write(&creds, "access_key = AK\nsecret_key = SK\n").unwrap();
        let s3 = SnapshotsSection {
            kind: "s3".into(),
            s3_endpoint: Some("http://minio:9000".into()),
            s3_bucket: Some("b".into()),
            s3_credentials_file: Some(creds),
            ..Default::default()
        };
        assert!(
            snapshot_store(&s3, &ClusterSection::default())
                .unwrap()
                .is_some()
        );
        let s3_no_bucket = SnapshotsSection {
            s3_bucket: None,
            ..s3.clone()
        };
        assert!(snapshot_store(&s3_no_bucket, &ClusterSection::default()).is_err());
        let chunk = ClusterSection {
            router: Some("http://router:7878".into()),
            ..Default::default()
        };
        assert!(
            snapshot_store(&local, &chunk).is_err(),
            "a chunk keeps snapshots through its router"
        );
        let odd = SnapshotsSection {
            kind: "tape".into(),
            ..Default::default()
        };
        assert!(snapshot_store(&odd, &ClusterSection::default()).is_err());
    }

    #[test]
    fn snapshot_secret_settings_are_checked() {
        use crate::config::{ClusterSection, SnapshotsSection};
        let snapshot_secret = |s: &SnapshotsSection| snapshot_secret(s, &ClusterSection::default());
        assert!(
            snapshot_secret(&SnapshotsSection::default())
                .unwrap()
                .is_none()
        );
        let d = tempfile::tempdir().unwrap();
        let key = d.path().join("key");
        std::fs::write(&key, "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=\n").unwrap();
        let keyed = SnapshotsSection {
            kind: "local".into(),
            dir: Some(d.path().into()),
            secret_key_file: Some(key.clone()),
            ..Default::default()
        };
        assert!(snapshot_secret(&keyed).unwrap().is_some());
        let no_store = SnapshotsSection {
            kind: String::new(),
            ..keyed.clone()
        };
        assert!(snapshot_secret(&no_store).is_err());
        let chunk = ClusterSection {
            router: Some("http://router:7878".into()),
            ..Default::default()
        };
        assert!(
            super::snapshot_secret(&no_store, &chunk).unwrap().is_some(),
            "a chunk's snapshots go through its router"
        );
        std::fs::write(&key, "short").unwrap();
        assert!(snapshot_secret(&keyed).is_err());
        let missing = SnapshotsSection {
            secret_key_file: Some(d.path().join("nope")),
            ..keyed
        };
        assert!(snapshot_secret(&missing).is_err());
    }

    #[test]
    fn snapshot_keys_hold_the_current_and_previous_keys() {
        use crate::config::SnapshotsSection;
        let d = tempfile::tempdir().unwrap();
        let (now, old) = (d.path().join("now"), d.path().join("old"));
        std::fs::write(&now, [1u8; 32]).unwrap();
        std::fs::write(&old, "AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=\n").unwrap();
        assert!(
            snapshot_keys(&SnapshotsSection::default())
                .unwrap()
                .is_none()
        );
        let s = SnapshotsSection {
            secret_key_file: Some(now.clone()),
            previous_key_files: vec![old.clone()],
            require_encryption: true,
            ..Default::default()
        };
        let k = snapshot_keys(&s).unwrap().unwrap();
        let id = |raw: &[u8]| basera_snapshot::Key::from_file_contents(raw).unwrap().id();
        assert_eq!(k.current.unwrap().id(), id(&[1; 32]));
        assert_eq!(k.previous.len(), 1);
        assert_eq!(k.previous[0].id(), id(&[2; 32]));
        assert!(k.require_encryption);
        let bad = SnapshotsSection {
            previous_key_files: vec![d.path().join("nope")],
            ..s.clone()
        };
        let err = snapshot_keys(&bad).unwrap_err().to_string();
        assert!(err.contains("previous_key_files"), "{err}");
        let keyless = SnapshotsSection {
            secret_key_file: None,
            ..s
        };
        assert!(snapshot_keys(&keyless).is_err(), "nothing to require with");
    }

    #[test]
    fn janitor_settings_are_checked() {
        use crate::config::JanitorSection;
        let (every, j) = janitor(&JanitorSection::default()).unwrap().unwrap();
        assert_eq!(every, std::time::Duration::from_secs(600));
        assert_eq!(j.image_cache_max_bytes, 10 << 30);
        assert!(!j.prune_snapshots && !j.dry_run);
        let off = JanitorSection {
            interval: "off".into(),
            ..Default::default()
        };
        assert!(janitor(&off).unwrap().is_none());
        let bad = JanitorSection {
            image_cache_max: "lots".into(),
            ..Default::default()
        };
        assert!(janitor(&bad).is_err());
        let bad = JanitorSection {
            interval: "soon".into(),
            ..Default::default()
        };
        assert!(janitor(&bad).is_err());
    }

    #[test]
    fn usage_is_sampled_at_most_every_fifteen_seconds() {
        let mut m = crate::config::MetricsSection::default();
        let c = usage_config(&m).unwrap();
        assert!(c.agent_series);
        assert_eq!(
            (c.max_series, c.sample_every),
            (1000, std::time::Duration::from_secs(10))
        );
        for bad in ["16s", "0s", "soon"] {
            m.sample_interval = bad.into();
            assert!(usage_config(&m).is_err(), "{bad}");
        }
        m.sample_interval = "2s".into();
        assert_eq!(
            usage_config(&m).unwrap().sample_every,
            std::time::Duration::from_secs(2)
        );
    }

    #[test]
    fn the_activity_cpu_floor_defaults_to_50m_and_can_be_set() {
        let mut m = crate::config::MetricsSection::default();
        assert_eq!(usage_config(&m).unwrap().active_cpu_millis, 50);
        for (cpu, millis) in [("200m", 200), ("0.1", 100), ("1", 1000)] {
            m.active_cpu = cpu.into();
            assert_eq!(usage_config(&m).unwrap().active_cpu_millis, millis, "{cpu}");
        }
        for bad in ["lots", "0", "0m", "-1"] {
            m.active_cpu = bad.into();
            assert!(usage_config(&m).is_err(), "{bad}");
        }
    }

    #[test]
    fn capacity_from_downward_api_files() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("cpu_millicores"), "3500\n").unwrap();
        std::fs::write(d.path().join("memory_bytes"), "17179869184\n").unwrap();
        let c = crate::config::ClusterSection {
            capacity_dir: Some(d.path().into()),
            cpu: Some("1".into()),
            ..Default::default()
        };
        let cap = capacity(&c).unwrap().unwrap();
        assert_eq!(
            (cap.cpu_millis, cap.memory_bytes),
            (3500, (16 << 30) - (512 << 20)),
            "files win, less what the daemon and kernel keep"
        );
        let mine = crate::config::ClusterSection {
            memory: Some("4Gi".into()),
            cpu: Some("1".into()),
            ..Default::default()
        };
        assert_eq!(
            capacity(&mine).unwrap().unwrap().memory_bytes,
            4 << 30,
            "an operator's own figure is what agents get"
        );
        std::fs::write(d.path().join("cpu_millicores"), "lots").unwrap();
        assert!(capacity(&c).is_err());
    }

    #[test]
    fn chunk_registration_needs_endpoint_and_capacity() {
        use crate::config::ClusterSection;
        let none = ClusterSection::default();
        let no_devices = basera_platform::Inventory::default();
        assert!(
            registration(&none, None, &no_devices).unwrap().is_none(),
            "no router: not a chunk"
        );
        let mut c = ClusterSection {
            router: Some("http://router:7878".into()),
            chunk_id: Some("chunk-a".into()),
            ..Default::default()
        };
        assert!(
            registration(&c, None, &no_devices).is_err(),
            "cluster mode needs capacity"
        );
        let cap = basera_server::agents::Capacity {
            cpu_millis: 4000,
            memory_bytes: 16 << 30,
            cpu_overcommit: 1.5,
            default_cpu_millis: 250,
            default_memory_bytes: 256 << 20,
        };
        assert!(
            registration(&c, Some(cap), &no_devices).is_err(),
            "cluster mode needs an endpoint"
        );
        c.endpoint = Some("10.0.0.5:7878".into());
        c.labels.insert("disk".into(), "nvme".into());
        let r = registration(&c, Some(cap), &no_devices).unwrap().unwrap();
        assert_eq!(
            (r.id.as_str(), r.pool.as_str(), r.endpoint.as_str()),
            ("chunk-a", "default", "10.0.0.5:7878")
        );
        assert_eq!(r.capacity.memory_bytes, 16 << 30);
        assert_eq!(r.capacity.cpu_overcommit, 1.5);
        assert_eq!(r.labels["disk"], "nvme");
        assert!(r.capacity.devices.is_empty(), "no devices: none reported");
    }

    /// Two devices any runsc drives.
    #[derive(Debug)]
    struct TwoDevices;

    impl basera_platform::Accelerator for TwoDevices {
        fn class(&self) -> &str {
            "example.com/accel"
        }
        fn discover(&self) -> Result<Vec<basera_platform::Device>, String> {
            Ok(["0", "1"]
                .map(|id| basera_platform::Device {
                    id: id.into(),
                    model: Some("Model-X".into()),
                    memory: Some("16Gi".into()),
                    ..Default::default()
                })
                .to_vec())
        }
        fn driver_version(&self) -> Result<String, String> {
            Ok("1".into())
        }
        fn supports(&self, _: &std::path::Path, _: &str) -> Result<(), String> {
            Ok(())
        }
        fn attach(
            &self,
            _: &[basera_platform::Device],
            _: &mut serde_json::Value,
            _: &mut Vec<String>,
        ) -> Result<(), String> {
            Ok(())
        }
        fn stamp(&self, _: &[basera_platform::Device]) -> basera_platform::accelerator::Stamp {
            basera_platform::accelerator::Stamp {
                driver: "1".into(),
                model: "Model-X".into(),
            }
        }
    }

    #[test]
    fn a_chunk_reports_its_devices_and_labels_their_model() {
        let inv = basera_platform::Inventory::probe(
            vec![std::sync::Arc::new(TwoDevices)],
            &["runsc".into()],
            None,
        );
        let mut c = crate::config::ClusterSection {
            router: Some("http://router:7878".into()),
            chunk_id: Some("chunk-a".into()),
            endpoint: Some("10.0.0.5:7878".into()),
            ..Default::default()
        };
        let model = "basera.dev/accelerator.example.com/accel.model";
        c.labels.insert(model.into(), "operator-says".into());
        let cap = basera_server::agents::Capacity {
            cpu_millis: 4000,
            memory_bytes: 16 << 30,
            cpu_overcommit: 1.0,
            default_cpu_millis: 250,
            default_memory_bytes: 256 << 20,
        };
        let r = registration(&c, Some(cap), &inv).unwrap().unwrap();
        assert_eq!(r.capacity.devices["example.com/accel"], 2);
        assert_eq!(
            r.labels["basera.dev/accelerator.example.com/accel.memory"],
            "16Gi"
        );
        assert_eq!(
            r.labels[model], "operator-says",
            "the operator's label wins"
        );
    }

    #[test]
    fn chunks_say_whether_they_run_in_a_vm() {
        let vm = "processor\t: 0\nflags\t\t: fpu vme sse2 hypervisor lahf_lm\n";
        let metal = "processor\t: 0\nflags\t\t: fpu vme sse2 lahf_lm\n";
        let arm = "processor\t: 0\nFeatures\t: fp asimd evtstrm\n";
        assert_eq!(host_labels(vm)[VIRTUALIZED_LABEL], "true");
        assert_eq!(host_labels(metal)[VIRTUALIZED_LABEL], "false");
        assert!(
            host_labels(arm).is_empty(),
            "no flags line: unknown, so no label"
        );
        assert!(host_labels("").is_empty());
    }

    fn config_db(dir: &tempfile::TempDir) -> std::path::PathBuf {
        dir.path().join("state/basera.db")
    }

    #[test]
    fn existing_dirs_are_tightened_and_files_are_not_replaced() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let open = dir.path().join("open");
        std::fs::create_dir(&open).unwrap();
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o755)).unwrap();
        ensure_private_dir(&open).unwrap();
        assert_eq!(
            std::fs::metadata(&open).unwrap().permissions().mode() & 0o777,
            0o700
        );

        let file = dir.path().join("not-a-dir");
        std::fs::write(&file, "x").unwrap();
        assert!(ensure_private_dir(&file).is_err());

        let rt = tokio::runtime::Runtime::new().unwrap();
        let sock = open.join("basera.sock");
        std::fs::write(&sock, "precious").unwrap();
        let err = rt
            .block_on(serve_unix(&sock, Router::new(), async {}))
            .unwrap_err();
        assert!(err.to_string().contains("not a socket"), "{err}");
        assert_eq!(std::fs::read_to_string(&sock).unwrap(), "precious");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_open_file_limit_is_raised_to_its_ceiling() {
        raise_open_files();
        let mut l = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: a valid pointer to an rlimit for the kernel to fill.
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut l) }, 0);
        assert_eq!(l.rlim_cur, l.rlim_max);
    }

    #[tokio::test]
    async fn serves_health_and_doctor_on_private_socket() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("run/basera.sock");
        let mut config = Config::default();
        config.daemon.state_dir = dir.path().join("state");
        config.host.owner_tenant = Some(basera_core::TenantId::new("me").unwrap());
        let app = app(&config).unwrap();
        let state_mode = std::fs::metadata(&config.daemon.state_dir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(state_mode, 0o700);
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let s2 = sock.clone();
        let server = tokio::spawn(async move {
            serve_unix(&s2, app, async move {
                let _ = rx.await;
            })
            .await
        });
        for _ in 0..100 {
            if sock.exists() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let mode = std::fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        assert!(get(&sock, "/healthz").await.ends_with("ok"));
        let doctor = get(&sock, "/doctor").await;
        let body = doctor.split("\r\n\r\n").nth(1).unwrap();
        let report: HostReport = serde_json::from_str(body).unwrap();
        assert_eq!(report.os, std::env::consts::OS);
        assert!(get(&sock, "/apis").await.contains("\"plural\":\"agents\""));
        let db_mode = std::fs::metadata(config_db(&dir))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(db_mode, 0o600, "database is private");
        tx.send(()).unwrap();
        server.await.unwrap().unwrap();
        assert!(!sock.exists(), "socket removed on shutdown");
    }
}
