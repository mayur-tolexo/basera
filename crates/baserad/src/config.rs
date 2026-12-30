use basera_core::TenantId;
use figment::Figment;
use figment::providers::{Env, Format, Serialized, Toml};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub const DEFAULT_CONFIG_PATH: &str = "/etc/basera/basera.toml";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub daemon: DaemonConfig,
    #[serde(default)]
    pub host: HostConfig,
    #[serde(default)]
    pub light: LightSection,
    #[serde(default)]
    pub agents: AgentsSection,
    #[serde(default)]
    pub gvisor: GvisorSection,
    #[serde(default)]
    pub api: ApiSection,
    #[serde(default)]
    pub metrics: MetricsSection,
    #[serde(default)]
    pub tracing: TracingSection,
    #[serde(default)]
    pub images: ImagesSection,
    #[serde(default)]
    pub gateway: GatewaySection,
    #[serde(default)]
    pub cluster: ClusterSection,
    #[serde(default)]
    pub snapshots: SnapshotsSection,
    #[serde(default)]
    pub janitor: JanitorSection,
    #[serde(default)]
    pub preview: PreviewSection,
    #[serde(default)]
    pub audit: AuditSection,
    #[serde(default)]
    pub policy: PolicySection,
    #[serde(default)]
    pub accelerators: AcceleratorsSection,
    #[serde(default)]
    pub egress: EgressSection,
}

/// Upstream proxies agents' `spec.egressRoutes` may send traffic through.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EgressSection {
    #[serde(default)]
    pub upstreams: std::collections::BTreeMap<String, UpstreamConfig>,
}

/// One upstream: an HTTP proxy that accepts `CONNECT`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpstreamConfig {
    /// `host:port`.
    pub address: String,
    /// Header naming the calling agent on each `CONNECT`.
    #[serde(default)]
    pub agent_header: Option<String>,
    /// Header naming the calling agent's tenant on each `CONNECT`.
    #[serde(default)]
    pub tenant_header: Option<String>,
}

impl EgressSection {
    /// The upstreams as agents use them, or why one can't be.
    pub fn upstreams(&self) -> Result<basera_server::agents::route::Upstreams, String> {
        let mut out = std::collections::HashMap::new();
        for (name, u) in &self.upstreams {
            // Environment keys arrive lowercased, so other names couldn't be set from the env.
            if name.is_empty()
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            {
                return Err(format!(
                    "egress.upstreams: name {name:?} must be lowercase letters, digits and _"
                ));
            }
            if basera_server::agents::egress::split_authority(&u.address, 0)
                .is_none_or(|(h, p)| h.is_empty() || p == 0)
            {
                return Err(format!(
                    "egress.upstreams.{name}.address {:?} must be host:port",
                    u.address
                ));
            }
            // The chart writes unset headers as empty strings.
            let header = |h: &Option<String>| h.clone().filter(|h| !h.is_empty());
            let (agent_header, tenant_header) = (header(&u.agent_header), header(&u.tenant_header));
            for h in [&agent_header, &tenant_header].into_iter().flatten() {
                if !h.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
                    return Err(format!(
                        "egress.upstreams.{name}: header {h:?} must be letters, digits and -"
                    ));
                }
            }
            out.insert(
                name.clone(),
                basera_server::agents::route::Upstream {
                    address: u.address.clone(),
                    agent_header,
                    tenant_header,
                },
            );
        }
        Ok(std::sync::Arc::new(out))
    }
}

/// Devices agents may ask for by class (RFC-0007), on the gVisor tier. Experimental, and off
/// unless `enabled`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceleratorsSection {
    /// Find devices at start and hand them to agents that ask.
    #[serde(default)]
    pub enabled: bool,
    /// Where CDI specs are read, a later directory overriding an earlier one.
    #[serde(default = "default_cdi_dirs")]
    pub cdi_dirs: Vec<PathBuf>,
    #[serde(default)]
    pub nvidia: NvidiaSection,
}

impl Default for AcceleratorsSection {
    fn default() -> Self {
        Self {
            enabled: false,
            cdi_dirs: default_cdi_dirs(),
            nvidia: NvidiaSection::default(),
        }
    }
}

fn default_cdi_dirs() -> Vec<PathBuf> {
    vec!["/etc/cdi".into(), "/var/run/cdi".into()]
}

/// NVIDIA GPUs, through gVisor's nvproxy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NvidiaSection {
    /// The GPUs this daemon may hand out: `all`, `none`, or CDI device names, indexes or UUIDs,
    /// as a list or comma-separated. Only GPUs the host gave the daemon are offered either way.
    #[serde(default = "all_devices", deserialize_with = "device_names")]
    pub devices: Vec<String>,
    /// Holds the loaded driver's version, which the runsc in use must support.
    #[serde(default = "default_driver_version_file")]
    pub driver_version_file: PathBuf,
    /// This daemon owns every GPU on the host, so `devices = "all"` offers each whose node it
    /// sees. Assumed for a single daemon outside a container; a chunk or a pod sees its node's
    /// GPUs, so it offers only those its device plugin or `devices` names.
    #[serde(default)]
    pub whole_host: bool,
}

impl Default for NvidiaSection {
    fn default() -> Self {
        Self {
            devices: all_devices(),
            driver_version_file: default_driver_version_file(),
            whole_host: false,
        }
    }
}

fn all_devices() -> Vec<String> {
    vec!["all".into()]
}

fn default_driver_version_file() -> PathBuf {
    "/sys/module/nvidia/version".into()
}

/// A list of names, or one string of them separated by commas; `none` is no names. Numbers
/// are names too: an environment variable `0` arrives as one.
fn device_names<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    struct Names;
    impl<'de> serde::de::Visitor<'de> for Names {
        type Value = Vec<String>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("`all`, `none`, or device names")
        }
        fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok(v.split(',')
                .map(str::trim)
                .filter(|n| !n.is_empty() && *n != "none")
                .map(str::to_owned)
                .collect())
        }
        fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(vec![v.to_string()])
        }
        fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(vec![v.to_string()])
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut a: A,
        ) -> Result<Self::Value, A::Error> {
            let mut out = Vec::new();
            while let Some(v) = a.next_element::<serde_json::Value>()? {
                match v {
                    serde_json::Value::String(s) => out.push(s),
                    serde_json::Value::Number(n) => out.push(n.to_string()),
                    other => {
                        return Err(serde::de::Error::custom(format!(
                            "{other} is not a device name"
                        )));
                    }
                }
            }
            Ok(out)
        }
    }
    d.deserialize_any(Names)
}

/// Platform-wide policy settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicySection {
    /// Your own `policy.net` presets: a name for hosts agents may reach, as `host:port`
    /// (`*.example.com:443`, or `*:443` for any host), e.g. `artifacts = ["repo.example.com:443"]`.
    #[serde(default)]
    pub presets: std::collections::BTreeMap<String, Vec<String>>,
}

impl PolicySection {
    /// The presets, checked: every entry is `host:port`, and no built-in name is replaced.
    pub fn presets(&self) -> anyhow::Result<basera_policy::Presets> {
        let mut out = basera_policy::Presets::new();
        for (name, entries) in &self.presets {
            if basera_policy::is_builtin_preset(name) {
                anyhow::bail!(
                    "policy.presets.{name}: {name} is a built-in preset; pick another name"
                );
            }
            let hosts = entries
                .iter()
                .map(|e| basera_policy::parse_preset_entry(e))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| anyhow::anyhow!("policy.presets.{name}: {e}"))?;
            // Not refused: a daemon upgraded over such an entry still starts; it matches nothing.
            for (h, _) in &hosts {
                if let Some(Err(e)) = h.as_deref().map(basera_policy::check_host) {
                    tracing::warn!("policy.presets.{name}: {e}; it matches no destination");
                }
            }
            out.insert(name.clone(), hosts);
        }
        Ok(out)
    }
}

/// Exposed ports by host name: `<slug>.<domain>` reaches the port with that slug. Point a
/// wildcard DNS record (and certificate) for `*.<domain>` at the daemon.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewSection {
    #[serde(default)]
    pub domain: Option<String>,
}

/// The audit trail: every agent's journal entries as CloudEvents. The journal always keeps
/// them (`GET /audit` reads it); `sinks` also send them elsewhere, each at least once, in order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuditSection {
    /// Names this daemon in events' `source` (`basera://<name>/<tenant>/<agent>`); the host
    /// name when unset.
    #[serde(default)]
    pub name: Option<String>,
    /// Entries per delivery.
    #[serde(default = "default_audit_batch")]
    pub batch: i64,
    #[serde(default)]
    pub sinks: Vec<AuditSink>,
}

/// One place the audit trail goes. `name` keeps its delivery position across restarts; it
/// defaults to the kind, so two sinks of one kind need names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum AuditSink {
    /// POSTs CloudEvents batches, signed the Standard Webhooks way with `secret_file`.
    Webhook {
        url: String,
        #[serde(default)]
        secret_file: Option<PathBuf>,
        #[serde(default)]
        name: Option<String>,
    },
    /// Appends one CloudEvent per line.
    File {
        path: PathBuf,
        #[serde(default)]
        name: Option<String>,
    },
    /// Writes one CloudEvent per line to the daemon's standard output.
    Stdout {
        #[serde(default)]
        name: Option<String>,
    },
}

impl AuditSink {
    pub fn name(&self) -> String {
        let (named, kind) = match self {
            AuditSink::Webhook { name, .. } => (name, "webhook"),
            AuditSink::File { name, .. } => (name, "file"),
            AuditSink::Stdout { name } => (name, "stdout"),
        };
        named.clone().unwrap_or_else(|| kind.into())
    }
}

impl AuditSection {
    pub fn origin(&self) -> String {
        self.name
            .clone()
            .filter(|n| !n.is_empty())
            .or_else(|| std::env::var("HOSTNAME").ok())
            .or_else(|| {
                std::fs::read_to_string("/etc/hostname")
                    .ok()
                    .map(|h| h.trim().to_owned())
            })
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| "basera".into())
    }
}

fn default_audit_batch() -> i64 {
    500
}

impl Default for AuditSection {
    fn default() -> Self {
        Self {
            name: None,
            batch: default_audit_batch(),
            sinks: Vec::new(),
        }
    }
}

/// The network API: every request needs a bearer token (`basera token create`). Off unless
/// `listen` is set.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiSection {
    /// For example `0.0.0.0:7878`.
    #[serde(default)]
    pub listen: Option<String>,
    /// PEM certificate chain and key; with both set, the API speaks TLS.
    #[serde(default)]
    pub tls_cert: Option<PathBuf>,
    #[serde(default)]
    pub tls_key: Option<PathBuf>,
    /// Serve plaintext on a non-loopback address (for example behind a service mesh that
    /// encrypts). Without TLS and without this, only loopback addresses are accepted.
    #[serde(default)]
    pub allow_plaintext: bool,
    /// A file holding a token (`bsr_<id>_<secret>`) to register as an admin token for the
    /// owner tenant at startup: how a Kubernetes Secret bootstraps access to a fresh install.
    #[serde(default)]
    pub admin_token_file: Option<PathBuf>,
}

/// Prometheus metrics. They are always served on the control socket at `/metrics`; `listen`
/// also serves them over TCP for a scraper, for example `0.0.0.0:9464` in a Kubernetes pod.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsSection {
    #[serde(default)]
    pub listen: Option<String>,
    /// `basera_agent_*` series per agent (activity, CPU, memory, network), labelled by tenant
    /// and agent name. Turn off where agent names must not reach a scraper.
    #[serde(default = "yes")]
    pub agent_series: bool,
    /// At most this many agents get series; the rest still answer `/stats`.
    #[serde(default = "default_agent_series_max")]
    pub agent_series_max: usize,
    /// How often running agents' usage is sampled.
    #[serde(default = "default_sample_interval")]
    pub sample_interval: String,
    /// CPU a running agent must use, averaged between samples, for that to count as activity,
    /// like `50m` or `0.05`.
    #[serde(default = "default_active_cpu")]
    pub active_cpu: String,
}

fn yes() -> bool {
    true
}

fn default_agent_series_max() -> usize {
    1000
}

fn default_sample_interval() -> String {
    "10s".into()
}

fn default_active_cpu() -> String {
    "50m".into()
}

impl Default for MetricsSection {
    fn default() -> Self {
        Self {
            listen: None,
            agent_series: true,
            agent_series_max: default_agent_series_max(),
            sample_interval: default_sample_interval(),
            active_cpu: default_active_cpu(),
        }
    }
}

/// OpenTelemetry traces over OTLP/HTTP, for example `http://otel-collector:4318`. Off when unset;
/// the standard `OTEL_EXPORTER_OTLP_ENDPOINT` variable also turns it on.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TracingSection {
    #[serde(default)]
    pub otlp_endpoint: Option<String>,
}

/// The gVisor tier (RFC-0003). Needs root and `runsc`; otherwise it reports itself unavailable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GvisorSection {
    pub runsc: PathBuf,
    /// runsc `--platform`: systrap (the default) or kvm.
    #[serde(default)]
    pub platform: Option<String>,
    /// runsc `--ignore-cgroups`, where runsc can't manage cgroups (for example inside a container).
    #[serde(default)]
    pub ignore_cgroups: bool,
    /// Per-sandbox cgroups, so agents' `resources` are enforced. Needs the daemon's cgroup
    /// delegated to it.
    #[serde(default)]
    pub cgroups: bool,
    /// Older runsc binaries that restore the checkpoints they wrote, after an upgrade. Unset:
    /// every `<release>/runsc` under /usr/local/lib/basera/runsc, where the image keeps them.
    #[serde(default)]
    pub runsc_previous: Option<Vec<PathBuf>>,
    /// CPU features sandboxes may use, comma-separated: what `runsc cpu-features` lists on
    /// every node, so a checkpoint restores on any of them. Unset: the host's own.
    #[serde(default)]
    pub cpu_features: Option<String>,
    /// The oldest basera-exec release a checkpoint may restore with as its pid 1: older ones,
    /// and checkpoints that don't say, come back from their files. Unset: every one restores.
    #[serde(default)]
    pub min_exec_version: Option<String>,
    /// Where the display bundles are: one directory per bundle, and `current`
    /// naming the one new agents get. Without one there, no agent can have a display.
    #[serde(default = "default_display")]
    pub display: PathBuf,
}

fn default_display() -> PathBuf {
    "/usr/share/basera/display".into()
}

/// Where the container image keeps the runsc releases it carries beside the current one.
const RUNSC_PREVIOUS_DIR: &str = "/usr/local/lib/basera/runsc";

impl GvisorSection {
    /// `runsc_previous`, or the releases the image keeps.
    pub fn runsc_previous(&self) -> Vec<PathBuf> {
        if let Some(v) = &self.runsc_previous {
            return v.clone();
        }
        let mut found: Vec<PathBuf> = std::fs::read_dir(RUNSC_PREVIOUS_DIR)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path().join("runsc"))
            .filter(|p| p.is_file())
            .collect();
        found.sort();
        found
    }
}

impl Default for GvisorSection {
    fn default() -> Self {
        Self {
            runsc: "runsc".into(),
            platform: None,
            ignore_cgroups: false,
            cgroups: false,
            runsc_previous: None,
            cpu_features: None,
            min_exec_version: None,
            display: default_display(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LightSection {
    /// The `basera-exec` helper; defaults to the one installed next to `baserad`.
    #[serde(default)]
    pub exec_path: Option<PathBuf>,
    /// Use the daemon's cgroup v2 subtree for per-agent limits when the host delegates one.
    pub cgroups: bool,
    /// Run Light agents without resource limits when no cgroup is delegated (M2 design D4).
    pub allow_without_cgroup: bool,
    /// Let a root daemon run Light agents, which would then run as the host's root. Off: a root
    /// daemon uses the gvisor runtime.
    #[serde(default)]
    pub allow_root: bool,
    /// Record every command a Light agent's pid 1 starts and its exit in the agent's journal
    /// (`trace_exec`, `trace_exit`). Programs those commands start themselves aren't seen.
    #[serde(default)]
    pub trace: bool,
    /// Watches (`files/watch`) open at once across all Light agents, each an inotify instance
    /// of the daemon's user; more answer 429, so the owner's own tools keep some.
    #[serde(default = "default_light_max_watches")]
    pub max_watches: usize,
}

fn default_light_max_watches() -> usize {
    64
}

impl Default for LightSection {
    fn default() -> Self {
        Self {
            exec_path: None,
            cgroups: true,
            allow_without_cgroup: false,
            allow_root: false,
            trace: false,
            max_watches: default_light_max_watches(),
        }
    }
}

/// A listener for a trusted gateway in front of Basera, speaking the sandbox-daemon tool
/// protocol. Off unless `listen` is set; only the gateway must be able to reach it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewaySection {
    #[serde(default)]
    pub listen: Option<String>,
    /// The tenant gateway agents live in.
    #[serde(default = "default_gateway_tenant")]
    pub tenant: String,
    /// The header the gateway names the agent in.
    #[serde(default = "default_agent_header")]
    pub agent_header: String,
}

fn default_gateway_tenant() -> String {
    "gateway".into()
}

fn default_agent_header() -> String {
    "x-sandbox-id".into()
}

impl Default for GatewaySection {
    fn default() -> Self {
        Self {
            listen: None,
            tenant: default_gateway_tenant(),
            agent_header: default_agent_header(),
        }
    }
}

/// This node's share of the machine when Basera runs as a cluster behind a router. Unset
/// `cpu` and `memory` admit every agent, as a single node always has.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterSection {
    /// The router this chunk joins through, like `http://basera-router:7878`; makes this
    /// daemon a chunk of a cluster. It holds no database or object-storage credentials.
    #[serde(default)]
    pub router: Option<String>,
    /// This chunk's id in the cluster; defaults to the host name (the pod name in Kubernetes).
    #[serde(default)]
    pub chunk_id: Option<String>,
    /// The pool this chunk belongs to.
    #[serde(default = "default_pool")]
    pub pool: String,
    /// Where routers reach this chunk's API, like `10.0.0.5:7878`.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Labels placement can select on.
    #[serde(default)]
    pub labels: std::collections::BTreeMap<String, String>,
    /// The tenant of a dedicated pool: calls for any other tenant are refused.
    #[serde(default)]
    pub tenant: Option<String>,
    /// File holding this chunk's pool secret (`basera pool-secret`): routers present it, and
    /// the chunk presents it to them.
    #[serde(default)]
    pub secret_file: Option<std::path::PathBuf>,
    /// A directory with `cpu_millicores` and `memory_bytes` files (a Kubernetes downward API
    /// volume); they take precedence over `cpu` and `memory`.
    #[serde(default)]
    pub capacity_dir: Option<std::path::PathBuf>,
    /// CPU agents may hold, like `4` or `3500m`.
    #[serde(default, deserialize_with = "quantity_opt")]
    pub cpu: Option<String>,
    /// Memory agents may hold, like `16Gi`.
    #[serde(default, deserialize_with = "quantity_opt")]
    pub memory: Option<String>,
    /// CPU handed out may exceed `cpu` by this factor, like `"2"`; memory never does.
    #[serde(default = "default_overcommit", deserialize_with = "quantity")]
    pub cpu_overcommit: String,
    /// What an agent without `resources` counts as.
    #[serde(default = "default_agent_cpu")]
    pub default_cpu: String,
    #[serde(default = "default_agent_memory")]
    pub default_memory: String,
    /// Kept back from `capacity_dir`'s memory (the pod's whole limit) for the daemon and the
    /// kernel, so agents at their limits can't fill the pod.
    #[serde(default = "default_reserved_memory")]
    pub reserved_memory: String,
    /// Suspend every agent that might wake elsewhere shortly before the cluster could when this
    /// chunk can't renew its lease, and start them again when it can (RFC-0009). A chunk can't tell a
    /// partition from routers that are all down, so a control-plane outage that long suspends
    /// agents everywhere; off, a partitioned chunk's agents may run in two places for a while.
    #[serde(default = "default_true")]
    pub suspend_when_cut_off: bool,
    /// Seconds a stopping chunk has to suspend its agents and upload their snapshots; keep it
    /// under the pod's grace period less the few seconds calls under way take to finish.
    #[serde(default = "default_stop_budget")]
    pub stop_budget_seconds: u64,
    /// Stopping, hand each agent to the cluster once its snapshot is recorded, so it wakes on
    /// another chunk. Off for a chunk that comes back under its own id with its disk.
    #[serde(default = "default_true")]
    pub release_on_stop: bool,
    /// How much of the state dir's disk agents may claim; a single daemon applies its floor too.
    #[serde(default)]
    pub disk: DiskSection,
}

/// Keeps the disk under the state dir from filling. Agents' disks are sparse, so what they are
/// promised may exceed the disk; what is left above the floor must hold an agent's checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiskSection {
    /// Always kept free, like `50Gi`.
    #[serde(default = "default_disk_floor", deserialize_with = "quantity")]
    pub floor: String,
    /// The floor is at least this percent of the disk.
    #[serde(default = "default_disk_floor_percent")]
    pub floor_percent: u64,
    /// Workspace and root disk sizes may add up to this many times the disk, like `"3"`.
    #[serde(default = "default_disk_overcommit", deserialize_with = "quantity")]
    pub overcommit: String,
    /// Placement keeps room for running agents' checkpoints (their memory).
    #[serde(default = "default_true")]
    pub reserve_checkpoints: bool,
}

fn default_disk_floor() -> String {
    "2Gi".into()
}

fn default_disk_floor_percent() -> u64 {
    basera_server::agents::DISK_FLOOR_PERCENT
}

fn default_disk_overcommit() -> String {
    "3".into()
}

impl Default for DiskSection {
    fn default() -> Self {
        Self {
            floor: default_disk_floor(),
            floor_percent: default_disk_floor_percent(),
            overcommit: default_disk_overcommit(),
            reserve_checkpoints: true,
        }
    }
}

fn default_stop_budget() -> u64 {
    30
}

fn default_true() -> bool {
    true
}

/// A quantity written as a string or a bare number: environment variables like
/// `BASERA_CLUSTER__CPU=8` arrive as numbers.
#[derive(Deserialize)]
#[serde(untagged)]
enum Quantity {
    S(String),
    U(u64),
    F(f64),
}

impl From<Quantity> for String {
    fn from(q: Quantity) -> Self {
        match q {
            Quantity::S(s) => s,
            Quantity::U(n) => n.to_string(),
            Quantity::F(f) => f.to_string(),
        }
    }
}

fn quantity<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    Quantity::deserialize(d).map(String::from)
}

fn quantity_opt<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Option::<Quantity>::deserialize(d).map(|q| q.map(String::from))
}

fn default_pool() -> String {
    "default".into()
}

fn default_overcommit() -> String {
    "1".into()
}

fn default_agent_cpu() -> String {
    "250m".into()
}

fn default_agent_memory() -> String {
    "256Mi".into()
}

fn default_reserved_memory() -> String {
    "512Mi".into()
}

impl Default for ClusterSection {
    fn default() -> Self {
        Self {
            router: None,
            chunk_id: None,
            pool: default_pool(),
            endpoint: None,
            labels: Default::default(),
            tenant: None,
            secret_file: None,
            capacity_dir: None,
            cpu: None,
            memory: None,
            cpu_overcommit: default_overcommit(),
            default_cpu: default_agent_cpu(),
            default_memory: default_agent_memory(),
            reserved_memory: default_reserved_memory(),
            suspend_when_cut_off: true,
            stop_budget_seconds: default_stop_budget(),
            release_on_stop: true,
            disk: DiskSection::default(),
        }
    }
}

/// Where a single daemon keeps a durable snapshot of each suspended agent (workspace, and the
/// gVisor checkpoint when there is one), restored when its files are gone from this node. A
/// cluster chunk keeps snapshots through its router instead.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotsSection {
    /// `""` (none), `local` or `s3`.
    #[serde(default)]
    pub kind: String,
    /// For `local`: a directory, ideally on another disk or a shared filesystem.
    #[serde(default)]
    pub dir: Option<PathBuf>,
    #[serde(default)]
    pub s3_endpoint: Option<String>,
    #[serde(default = "default_s3_region")]
    pub s3_region: String,
    #[serde(default)]
    pub s3_bucket: Option<String>,
    /// Prepended to every key, like `basera/`.
    #[serde(default)]
    pub s3_prefix: String,
    /// `endpoint/bucket/key` addressing, which MinIO and most self-hosted stores need.
    #[serde(default)]
    pub s3_path_style: bool,
    /// A file with `access_key = ...` and `secret_key = ...` lines.
    #[serde(default)]
    pub s3_credentials_file: Option<PathBuf>,
    /// A 32-byte key (raw or base64) that encrypts snapshots and the env values in their
    /// records.
    #[serde(default)]
    pub secret_key_file: Option<PathBuf>,
    /// Keys that only decrypt: snapshots written before `secret_key_file` was rotated.
    #[serde(default)]
    pub previous_key_files: Vec<PathBuf>,
    /// Refuse to restore a snapshot that isn't encrypted.
    #[serde(default)]
    pub require_encryption: bool,
}

fn default_s3_region() -> String {
    "us-east-1".into()
}

/// A background pass that reclaims disk: files of agents that no longer exist, checkpoints
/// running agents no longer need, the image cache over its cap, and optionally snapshots in
/// the store whose agent is gone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JanitorSection {
    /// How often it runs, like `10m`; `off` disables it.
    #[serde(default = "default_janitor_interval")]
    pub interval: String,
    /// The image cache is trimmed to this, least recently used first, like `10Gi`. Images an
    /// agent or class names are never removed.
    #[serde(default = "default_image_cache_max", deserialize_with = "quantity")]
    pub image_cache_max: String,
    /// Images used, and checkpoints written, more recently than this are left alone.
    #[serde(default = "default_janitor_grace")]
    pub grace: String,
    /// Also delete snapshots whose agent is gone (any store that can list: local and S3).
    #[serde(default)]
    pub prune_snapshots: bool,
    /// Log what would be removed, and remove nothing.
    #[serde(default)]
    pub dry_run: bool,
}

fn default_janitor_interval() -> String {
    "10m".into()
}

fn default_image_cache_max() -> String {
    "10Gi".into()
}

fn default_janitor_grace() -> String {
    "10m".into()
}

impl Default for JanitorSection {
    fn default() -> Self {
        Self {
            interval: default_janitor_interval(),
            image_cache_max: default_image_cache_max(),
            grace: default_janitor_grace(),
            prune_snapshots: false,
            dry_run: false,
        }
    }
}

/// OCI images for `spec.image` (gVisor tier).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImagesSection {
    /// Registries images may be pulled from, as written in references.
    pub registries: Vec<String>,
    /// The platform's registry credentials, as a Docker `config.json` (`auths`), used for pulls
    /// that bring none of their own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials_file: Option<PathBuf>,
    /// Images pulled in the background at start, so the first agent on each doesn't wait.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prefetch: Vec<String>,
}

impl Default for ImagesSection {
    fn default() -> Self {
        Self {
            registries: basera_image::ImagePolicy::default().registries,
            credentials_file: None,
            prefetch: Vec::new(),
        }
    }
}

impl ImagesSection {
    /// The pull policy, reading the credentials file if one is set.
    pub fn policy(&self) -> anyhow::Result<basera_image::ImagePolicy> {
        let credentials = match &self.credentials_file {
            Some(f) => {
                let text = std::fs::read_to_string(f)
                    .map_err(|e| anyhow::anyhow!("images.credentials_file {}: {e}", f.display()))?;
                basera_image::parse_docker_config(&text)
                    .map_err(|e| anyhow::anyhow!("images.credentials_file {}: {e}", f.display()))?
            }
            None => Default::default(),
        };
        Ok(basera_image::ImagePolicy {
            registries: self.registries.clone(),
            credentials,
            ..Default::default()
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentsSection {
    /// Park an agent after this long without calls, unless its class says otherwise. Parking
    /// freezes it in place where the runtime can: processes and memory kept.
    pub idle_timeout: String,
    /// Fully suspend an agent (release its memory) after it has been frozen this long.
    #[serde(default = "default_suspend_after")]
    pub suspend_after: String,
    /// `always`: a tool call answers once its journal entries are on disk. `interval`: entries
    /// are committed in the background every `journal_interval`, and a crash can lose that much.
    #[serde(default = "default_journal_sync")]
    pub journal_sync: String,
    #[serde(default = "default_journal_interval")]
    pub journal_interval: String,
    /// The root filesystem of agents with `root: true` and no image: by default the official
    /// image of this release, which has what agents without root see (python3, node, gcc).
    #[serde(default = "default_root_image")]
    pub root_image: String,
    /// Warm sandboxes booted at once while filling AgentClass warm pools (RFC-0005); 0 boots
    /// as many at once as the node has CPUs.
    #[serde(default = "default_warm_concurrency")]
    pub warm_concurrency: usize,
    /// The most a root agent may write outside its workspace (an agent's
    /// `spec.resources.rootDisk` overrides it): its upper layer lives on an image of this size.
    #[serde(default = "default_root_disk")]
    pub root_disk: String,
    /// On a cluster chunk, how often a running agent's changed files are backed up to the
    /// snapshot store when its class doesn't say (`durability.backupEvery`); `off` takes none.
    #[serde(default = "default_backup_every")]
    pub backup_every: String,
    /// Watches (`files/watch`) one agent may have open at once; more answer 429.
    #[serde(default = "default_max_watches")]
    pub max_watches: usize,
    /// The longest a watch stays open, and how long one that names no timeout does.
    #[serde(default = "default_watch_timeout")]
    pub watch_timeout: String,
    /// The most pipe attaches and port tunnels one agent may have open at once; more answer
    /// `429 too_many_streams`.
    #[serde(default = "default_max_streams")]
    pub max_streams: usize,
    /// The most live views of its display one agent may have open at once; more answer
    /// `429 too_many_views`.
    #[serde(default = "default_display_views")]
    pub display_views: usize,
    /// How long a live view stays open without input, e.g. `30m`.
    #[serde(default = "default_display_view_idle")]
    pub display_view_idle: String,
    /// Where agents' browsers serve Chrome DevTools on their loopback, reached at
    /// `agents/{name}/devtools/`.
    #[serde(default = "default_devtools_port")]
    pub devtools_port: u16,
    /// CPU one agent's display may spend on OCR in any minute, e.g. `15s`; more answer
    /// `429 ocr_budget_exceeded`.
    #[serde(default = "default_display_ocr_cpu")]
    pub display_ocr_cpu: String,
    /// How deep under its directory a recursive watch follows; deeper ends it with `overflow`.
    #[serde(default = "default_watch_max_depth")]
    pub watch_max_depth: usize,
}

fn default_watch_max_depth() -> usize {
    basera_server::agents::WATCH_MAX_DEPTH
}

fn default_max_watches() -> usize {
    basera_server::agents::MAX_WATCHES
}

fn default_watch_timeout() -> String {
    "1h".into()
}

fn default_max_streams() -> usize {
    basera_server::agents::MAX_STREAMS
}

fn default_display_views() -> usize {
    basera_server::agents::DISPLAY_VIEWS
}

fn default_display_view_idle() -> String {
    "30m".into()
}

fn default_devtools_port() -> u16 {
    basera_server::agents::DEVTOOLS_PORT
}

fn default_display_ocr_cpu() -> String {
    "15s".into()
}

fn default_backup_every() -> String {
    "off".into()
}

fn default_root_disk() -> String {
    "10Gi".into()
}

fn default_root_image() -> String {
    format!("ghcr.io/mayur-tolexo/basera:{}", env!("CARGO_PKG_VERSION"))
}

fn default_suspend_after() -> String {
    "1h".into()
}

fn default_journal_sync() -> String {
    "always".into()
}

fn default_journal_interval() -> String {
    "5ms".into()
}

impl Default for AgentsSection {
    fn default() -> Self {
        Self {
            idle_timeout: "1m".into(),
            suspend_after: default_suspend_after(),
            journal_sync: default_journal_sync(),
            journal_interval: default_journal_interval(),
            root_image: default_root_image(),
            warm_concurrency: default_warm_concurrency(),
            root_disk: default_root_disk(),
            backup_every: default_backup_every(),
            max_watches: default_max_watches(),
            watch_timeout: default_watch_timeout(),
            max_streams: default_max_streams(),
            display_views: default_display_views(),
            display_view_idle: default_display_view_idle(),
            devtools_port: default_devtools_port(),
            display_ocr_cpu: default_display_ocr_cpu(),
            watch_max_depth: default_watch_max_depth(),
        }
    }
}

fn default_warm_concurrency() -> usize {
    0
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DaemonConfig {
    pub state_dir: PathBuf,
    /// Control socket for the CLI. Only the daemon's user may open it.
    pub socket: PathBuf,
    pub log_level: String,
    pub log_format: LogFormat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    Text,
    Json,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    /// The only tenant allowed to use access-control runtimes such as the Light tier.
    /// Unset refuses those runtimes for everyone (ADR-012).
    pub owner_tenant: Option<TenantId>,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            state_dir: "/var/lib/basera".into(),
            socket: "/run/basera/basera.sock".into(),
            log_level: "info".into(),
            log_format: LogFormat::Text,
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("configuration: {0}")]
pub struct ConfigError(#[from] Box<figment::Error>);

impl Config {
    /// Host paths no sandbox may see even where its grants reach: the daemon's config
    /// directory and every secret file it reads, plus a local audit file.
    pub fn hidden_paths(&self) -> Vec<PathBuf> {
        let mut out = vec![PathBuf::from("/etc/basera")];
        let api = [
            &self.api.tls_cert,
            &self.api.tls_key,
            &self.api.admin_token_file,
        ];
        out.extend(api.into_iter().flatten().cloned());
        out.extend(self.cluster.secret_file.clone());
        out.extend(self.snapshots.s3_credentials_file.clone());
        out.extend(self.snapshots.secret_key_file.clone());
        out.extend(self.snapshots.previous_key_files.iter().cloned());
        out.extend(self.images.credentials_file.clone());
        for s in &self.audit.sinks {
            match s {
                AuditSink::Webhook {
                    secret_file: Some(f),
                    ..
                } => out.push(f.clone()),
                AuditSink::File { path, .. } => out.push(path.clone()),
                _ => {}
            }
        }
        out.retain(|p| p.has_root());
        out.dedup();
        out
    }

    /// Defaults, then the TOML file if it exists, then `BASERA_*` variables (ADR-008).
    /// An explicit path that does not exist is an error; the default path is optional.
    /// `self` with `BASERA_<SECTION>__<KEY>` variables applied on top: how `basera up` takes the
    /// same overrides as the daemon over its own per-user defaults.
    pub fn with_env(self) -> Result<Self, ConfigError> {
        Figment::from(Serialized::defaults(self))
            .merge(
                Env::prefixed("BASERA_")
                    .filter(|k| k.as_str().contains("__"))
                    .split("__"),
            )
            .extract()
            .map_err(|e| ConfigError(Box::new(e)))
    }

    pub fn load(path: Option<&Path>) -> Result<Self, ConfigError> {
        let mut fig = Figment::from(Serialized::defaults(Config::default()));
        match path {
            Some(p) if !p.exists() => {
                return Err(ConfigError(Box::new(figment::Error::from(format!(
                    "config file {} does not exist",
                    p.display()
                )))));
            }
            Some(p) => fig = fig.merge(Toml::file_exact(p)),
            None => fig = fig.merge(Toml::file(DEFAULT_CONFIG_PATH)),
        }
        // Only sectioned keys are config: BASERA_SOCKET (CLI) and BASERA_CONFIG (flag) are not.
        fig.merge(
            Env::prefixed("BASERA_")
                .filter(|k| k.as_str().contains("__"))
                .split("__"),
        )
        .extract()
        .map_err(|e| ConfigError(Box::new(e)))
    }
}

#[cfg(test)]
// figment::Jail fixes the closure error type; it is large by design.
#[allow(clippy::result_large_err)]
mod tests {
    use super::*;
    use figment::Jail;

    #[test]
    fn presets_of_your_own_are_checked() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "p.toml",
                r#"
                [policy.presets]
                artifacts = ["artifactory.example.com:443", "*.jfrog.io:443", "*:8443"]
                "#,
            )?;
            let c = Config::load(Some(Path::new("p.toml"))).unwrap();
            let p = c.policy.presets().unwrap();
            assert_eq!(p["artifacts"].len(), 3);
            assert_eq!(p["artifacts"][2], (None, 8443));
            for bad in [
                "[policy.presets]\npypi = [\"x.example.com:443\"]",
                "[policy.presets]\nx = [\"nope\"]",
            ] {
                jail.create_file("bad.toml", bad)?;
                let c = Config::load(Some(Path::new("bad.toml"))).unwrap();
                assert!(c.policy.presets().is_err(), "{bad}");
            }
            Ok(())
        });
    }

    #[test]
    fn sandboxes_never_see_the_daemons_secrets() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "s.toml",
                r#"
                [api]
                tls_cert = "/srv/tls/crt"
                tls_key = "/srv/tls/key"
                admin_token_file = "/srv/admin"
                [cluster]
                secret_file = "/srv/pool"
                [snapshots]
                s3_credentials_file = "/srv/s3"
                secret_key_file = "/srv/snapshot.key"
                previous_key_files = ["/srv/snapshot.old"]
                [images]
                credentials_file = "/srv/registries.json"
                [[audit.sinks]]
                kind = "webhook"
                url = "https://audit.example.com"
                secret_file = "/srv/audit"
                [[audit.sinks]]
                kind = "file"
                path = "/var/log/basera/audit.jsonl"
                "#,
            )?;
            let c = Config::load(Some(Path::new("s.toml"))).unwrap();
            let hidden = c.hidden_paths();
            for p in [
                "/etc/basera",
                "/srv/tls/crt",
                "/srv/tls/key",
                "/srv/admin",
                "/srv/pool",
                "/srv/s3",
                "/srv/snapshot.key",
                "/srv/snapshot.old",
                "/srv/registries.json",
                "/srv/audit",
                "/var/log/basera/audit.jsonl",
            ] {
                assert!(
                    hidden.contains(&PathBuf::from(p)),
                    "{p} not hidden: {hidden:?}"
                );
            }
            assert_eq!(
                Config::default().hidden_paths(),
                [PathBuf::from("/etc/basera")]
            );
            Ok(())
        });
    }

    #[test]
    fn images_prefetch_from_file_and_env() {
        figment::Jail::expect_with(|jail| {
            jail.create_file(
                "p.toml",
                r#"
                [images]
                prefetch = ["docker.io/library/python:3.12"]
                "#,
            )?;
            let c = Config::load(Some(Path::new("p.toml"))).map_err(|e| e.to_string())?;
            assert_eq!(c.images.prefetch, ["docker.io/library/python:3.12"]);
            // The Helm chart passes the list as one variable.
            jail.set_env(
                "BASERA_IMAGES__PREFETCH",
                r#"["docker.io/library/node:22","ghcr.io/acme/tools:1"]"#,
            );
            let c = Config::load(Some(Path::new("p.toml"))).map_err(|e| e.to_string())?;
            assert_eq!(
                c.images.prefetch,
                ["docker.io/library/node:22", "ghcr.io/acme/tools:1"]
            );
            assert!(Config::default().images.prefetch.is_empty());
            Ok(())
        });
    }

    #[test]
    fn egress_upstreams_from_file_and_the_charts_env() {
        figment::Jail::expect_with(|jail| {
            jail.create_file(
                "e.toml",
                r#"
                [egress.upstreams.gw]
                address = "proxy.example:3000"
                agent_header = "x-agent"
                "#,
            )?;
            let c = Config::load(Some(Path::new("e.toml"))).map_err(|e| e.to_string())?;
            let u = c.egress.upstreams()?;
            assert_eq!(u["gw"].address, "proxy.example:3000");
            assert_eq!(u["gw"].agent_header.as_deref(), Some("x-agent"));
            assert_eq!(u["gw"].tenant_header, None);
            // The chart sets one variable per field.
            jail.set_env("BASERA_EGRESS__UPSTREAMS__GW__ADDRESS", "10.0.0.9:3000");
            jail.set_env("BASERA_EGRESS__UPSTREAMS__GW__AGENT_HEADER", "");
            jail.set_env("BASERA_EGRESS__UPSTREAMS__GW__TENANT_HEADER", "x-tenant");
            let u = Config::load(Some(Path::new("e.toml")))
                .map_err(|e| e.to_string())?
                .egress
                .upstreams()?;
            assert_eq!(u["gw"].address, "10.0.0.9:3000");
            assert_eq!(u["gw"].agent_header, None, "an empty header is none");
            assert_eq!(u["gw"].tenant_header.as_deref(), Some("x-tenant"));
            Ok(())
        });
    }

    #[test]
    fn a_bad_upstream_is_refused() {
        let named = |name: &str, address: &str, header: &str| EgressSection {
            upstreams: [(
                name.to_string(),
                UpstreamConfig {
                    address: address.into(),
                    agent_header: Some(header.into()),
                    tenant_header: None,
                },
            )]
            .into(),
        };
        let one = |address: &str, header: &str| named("gw", address, header);
        assert!(one("proxy:3000", "x-agent").upstreams().is_ok());
        let e = named("My-Gw", "proxy:3000", "x-agent")
            .upstreams()
            .unwrap_err();
        assert!(e.contains("lowercase"), "{e}");
        for (a, h, why) in [
            ("proxy", "x-agent", "host:port"),
            (":3000", "x-agent", "host:port"),
            ("proxy:3000", "x agent", "letters"),
            ("proxy:3000", "x-agent\r\nevil: 1", "letters"),
        ] {
            let e = one(a, h).upstreams().unwrap_err();
            assert!(e.contains(why), "{a} {h}: {e}");
        }
    }

    #[test]
    fn snapshot_keys_from_the_charts_env() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "BASERA_SNAPSHOTS__PREVIOUS_KEY_FILES",
                r#"["/etc/basera/snapshot-key/previous-1"]"#,
            );
            jail.set_env("BASERA_SNAPSHOTS__REQUIRE_ENCRYPTION", "true");
            let c = Config::load(None).map_err(|e| e.to_string())?;
            assert_eq!(
                c.snapshots.previous_key_files,
                [PathBuf::from("/etc/basera/snapshot-key/previous-1")]
            );
            assert!(c.snapshots.require_encryption);
            Ok(())
        });
    }

    #[test]
    fn file_then_env() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "b.toml",
                r#"
                [daemon]
                state_dir = "/tmp/basera"
                log_level = "debug"
                [host]
                owner_tenant = "acme"
                "#,
            )?;
            jail.set_env("BASERA_DAEMON__LOG_FORMAT", "json");
            jail.set_env("BASERA_DAEMON__LOG_LEVEL", "warn");
            let c = Config::load(Some(Path::new("b.toml"))).map_err(|e| e.to_string())?;
            assert_eq!(c.daemon.state_dir, PathBuf::from("/tmp/basera"));
            assert_eq!(c.daemon.log_level, "warn");
            assert_eq!(c.daemon.log_format, LogFormat::Json);
            assert_eq!(c.daemon.socket, PathBuf::from("/run/basera/basera.sock"));
            assert_eq!(
                c.host.owner_tenant.as_ref().map(TenantId::as_str),
                Some("acme")
            );
            Ok(())
        });
    }

    #[test]
    fn accelerator_devices_are_a_list_or_one_string() {
        Jail::expect_with(|jail| {
            let c = Config::load(None).map_err(|e| e.to_string())?;
            assert!(!c.accelerators.enabled, "off unless asked for");
            assert_eq!(c.accelerators.nvidia.devices, ["all"]);
            assert_eq!(c.accelerators.cdi_dirs, default_cdi_dirs());
            jail.create_file(
                "a.toml",
                r#"
                [accelerators]
                cdi_dirs = ["/etc/cdi"]
                nvidia.devices = ["0", "GPU-aaaa"]
                "#,
            )?;
            let c = Config::load(Some(Path::new("a.toml"))).map_err(|e| e.to_string())?;
            assert_eq!(c.accelerators.nvidia.devices, ["0", "GPU-aaaa"]);
            assert_eq!(c.accelerators.cdi_dirs, [PathBuf::from("/etc/cdi")]);
            for (env, want) in [("0", vec!["0"]), ("0,1", vec!["0", "1"]), ("none", vec![])] {
                jail.set_env("BASERA_ACCELERATORS__NVIDIA__DEVICES", env);
                let c = Config::load(None).map_err(|e| e.to_string())?;
                assert_eq!(c.accelerators.nvidia.devices, want, "{env}");
            }
            Ok(())
        });
    }

    #[test]
    fn a_cpu_feature_baseline_comes_from_the_environment_as_one_string() {
        Jail::expect_with(|jail| {
            jail.set_env("BASERA_GVISOR__CPU_FEATURES", "sse4_2,avx2");
            let c = Config::load(None).map_err(|e| e.to_string())?;
            assert_eq!(c.gvisor.cpu_features.as_deref(), Some("sse4_2,avx2"));
            Ok(())
        });
    }

    #[test]
    fn images_read_platform_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("config.json");
        std::fs::write(&f, r#"{"auths": {"r.example.com": {"auth": "dTpw"}}}"#).unwrap();
        let s = ImagesSection {
            registries: vec!["r.example.com".into()],
            credentials_file: Some(f.clone()),
            prefetch: Vec::new(),
        };
        let p = s.policy().unwrap();
        assert_eq!(
            p.credentials["r.example.com"],
            basera_image::Credential::new("u", "p")
        );
        std::fs::write(&f, "{").unwrap();
        assert!(s.policy().is_err());
        assert!(
            ImagesSection::default()
                .policy()
                .unwrap()
                .credentials
                .is_empty()
        );
    }

    #[test]
    fn cluster_quantities_may_be_bare_numbers() {
        Jail::expect_with(|jail| {
            jail.set_env("BASERA_CLUSTER__CPU", "8");
            jail.set_env("BASERA_CLUSTER__MEMORY", "17179869184");
            jail.set_env("BASERA_CLUSTER__CPU_OVERCOMMIT", "1.5");
            let c = Config::load(None).map_err(|e| e.to_string())?;
            assert_eq!(c.cluster.cpu.as_deref(), Some("8"));
            assert_eq!(c.cluster.memory.as_deref(), Some("17179869184"));
            assert_eq!(c.cluster.cpu_overcommit, "1.5");
            Ok(())
        });
    }

    #[test]
    fn disk_settings_default_and_come_from_the_environment() {
        Jail::expect_with(|jail| {
            let c = Config::load(None).map_err(|e| e.to_string())?;
            assert_eq!(c.cluster.disk, DiskSection::default());
            jail.set_env("BASERA_CLUSTER__DISK__FLOOR", "20Gi");
            jail.set_env("BASERA_CLUSTER__DISK__FLOOR_PERCENT", "5");
            jail.set_env("BASERA_CLUSTER__DISK__OVERCOMMIT", "2.5");
            jail.set_env("BASERA_CLUSTER__DISK__RESERVE_CHECKPOINTS", "false");
            let c = Config::load(None).map_err(|e| e.to_string())?;
            assert_eq!(
                c.cluster.disk,
                DiskSection {
                    floor: "20Gi".into(),
                    floor_percent: 5,
                    overcommit: "2.5".into(),
                    reserve_checkpoints: false,
                }
            );
            Ok(())
        });
    }

    #[test]
    fn ignores_basera_variables_that_are_not_config() {
        Jail::expect_with(|jail| {
            jail.set_env("BASERA_SOCKET", "/tmp/cli.sock");
            jail.set_env("BASERA_CONFIG", "/etc/basera/other.toml");
            jail.set_env("BASERA_DAEMON__SOCKET", "/tmp/d.sock");
            let c = Config::load(None).map_err(|e| e.to_string())?;
            assert_eq!(c.daemon.socket, PathBuf::from("/tmp/d.sock"));
            jail.set_env("BASERA_DAEMON__SOKET", "/tmp/typo.sock");
            assert!(
                Config::load(None).is_err(),
                "typos inside a section still fail"
            );
            Ok(())
        });
    }

    #[test]
    fn rejects_bad_input() {
        Jail::expect_with(|jail| {
            jail.create_file("bad-tenant.toml", "[host]\nowner_tenant = \"Not/Valid\"\n")?;
            assert!(Config::load(Some(Path::new("bad-tenant.toml"))).is_err());
            jail.create_file("typo.toml", "[daemon]\nstate_dri = \"/x\"\n")?;
            assert!(Config::load(Some(Path::new("typo.toml"))).is_err());
            assert!(Config::load(Some(Path::new("missing.toml"))).is_err());
            Ok(())
        });
    }
}
