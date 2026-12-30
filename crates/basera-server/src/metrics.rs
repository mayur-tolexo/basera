//! Prometheus metrics. One registry for the daemon; `GET /metrics` serves it in the OpenMetrics
//! text format. Labels are low-cardinality by design: tools, outcomes, runtimes and phases.
//! The one exception is the `basera_agent_*` family: per agent by intent, capped by
//! `metrics.agent_series_max`, and turned off with `metrics.agent_series = false`.

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prometheus_client::registry::Registry;
use std::sync::OnceLock;
use std::time::Duration;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct ToolLabels {
    pub tool: String,
    /// `ok`, or the error code (`policy_denied`, `exec_failed`, ...).
    pub outcome: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct ToolName {
    pub tool: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct StartLabels {
    pub runtime: String,
    /// `create`, `restore` or `thaw`.
    pub kind: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct RuntimeLabel {
    pub runtime: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct PhaseLabels {
    pub phase: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct TransitionLabels {
    pub to: String,
    pub reason: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct EgressLabels {
    pub allowed: String,
    /// The upstream a route sent it to, else `direct`.
    pub via: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct LayerLabels {
    pub layer: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct HttpLabels {
    pub method: String,
    /// The matched route template, e.g. `/apis/{group}/{version}/{plural}/{name}/tools/{tool}`.
    pub route: String,
    pub status: u16,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct OutcomeLabel {
    /// `saved`, `failed`, `skipped`, or `unfinished_at_stop` for a stopping chunk's.
    pub outcome: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct ResultLabel {
    /// `uploaded`, `unchanged`, `skipped` or `failed`.
    pub result: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct KindLabel {
    /// `orphan`, `checkpoint`, `image` or `snapshot`.
    pub kind: String,
}

/// One agent's series. Opt-out and capped (`metrics.agent_series`), since every agent adds one.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct AgentLabels {
    pub tenant: String,
    pub agent: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct AgentNetLabels {
    pub tenant: String,
    pub agent: String,
    /// `rx` or `tx`, from the agent's side.
    pub direction: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct AcceleratorLabels {
    pub class: String,
    /// `free`, `used` or `unavailable` (found, but no runsc here drives them).
    pub state: String,
}

pub type FloatCounter = Counter<f64, std::sync::atomic::AtomicU64>;
pub type FloatGauge = Gauge<f64, std::sync::atomic::AtomicU64>;

type Hist<L> = Family<L, Histogram, fn() -> Histogram>;

fn latency() -> Histogram {
    // 0.1 ms to ~52 s.
    Histogram::new(exponential_buckets(0.0001, 2.0, 20))
}

fn batch() -> Histogram {
    Histogram::new(exponential_buckets(1.0, 2.0, 10))
}

#[derive(Debug)]
pub struct Metrics {
    registry: Registry,
    pub tool_calls: Family<ToolLabels, Counter>,
    pub tool_duration: Hist<ToolName>,
    pub sandbox_start: Hist<StartLabels>,
    pub sandbox_start_failures: Family<RuntimeLabel, Counter>,
    pub restore_fallbacks: Family<RuntimeLabel, Counter>,
    pub warm_claims: Counter,
    pub warm_slots: Gauge,
    pub warm_source_errors: Counter,
    pub warm_source_downloads: Counter,
    pub recording_steps: Counter,
    pub recording_frame_bytes: Counter,
    pub recording_frame_errors: Counter,
    pub checkpoint_duration: Hist<RuntimeLabel>,
    pub transitions: Family<TransitionLabels, Counter>,
    pub agents: Family<PhaseLabels, Gauge>,
    pub live_agents: Family<RuntimeLabel, Gauge>,
    pub accelerators: Family<AcceleratorLabels, Gauge>,
    pub egress: Family<EgressLabels, Counter>,
    pub policy_denials: Family<LayerLabels, Counter>,
    pub journal_batch: Histogram,
    pub journal_commit: Histogram,
    pub http_requests: Family<HttpLabels, Counter>,
    pub http_duration: Hist<RuntimeLabel>,
    pub process_rss: Gauge,
    pub snapshot_uploads: Family<OutcomeLabel, Counter>,
    pub backups: Family<ResultLabel, Counter>,
    pub backup_age: FloatGauge,
    pub janitor_removed: Family<KindLabel, Counter>,
    pub janitor_bytes: Family<KindLabel, Counter>,
    pub agent_last_activity: Family<AgentLabels, FloatGauge>,
    pub agent_cpu: Family<AgentLabels, FloatCounter>,
    pub agent_memory: Family<AgentLabels, Gauge>,
    pub agent_disk: Family<AgentLabels, Gauge>,
    pub agent_network: Family<AgentNetLabels, Counter>,
    pub agent_series_dropped: Counter,
    pub chunk_disk_free: Gauge,
    pub chunk_disk_total: Gauge,
    pub chunk_disk_promised: Gauge,
    pub chunk_checkpoint_reserve: Gauge,
}

impl Metrics {
    fn new() -> Self {
        let mut registry = Registry::with_prefix("basera");
        let m = Self {
            tool_calls: Family::default(),
            tool_duration: Family::new_with_constructor(latency),
            sandbox_start: Family::new_with_constructor(latency),
            sandbox_start_failures: Family::default(),
            restore_fallbacks: Family::default(),
            warm_claims: Counter::default(),
            warm_slots: Gauge::default(),
            warm_source_errors: Counter::default(),
            warm_source_downloads: Counter::default(),
            recording_steps: Counter::default(),
            recording_frame_bytes: Counter::default(),
            recording_frame_errors: Counter::default(),
            checkpoint_duration: Family::new_with_constructor(latency),
            transitions: Family::default(),
            agents: Family::default(),
            live_agents: Family::default(),
            accelerators: Family::default(),
            egress: Family::default(),
            policy_denials: Family::default(),
            journal_batch: batch(),
            journal_commit: latency(),
            http_requests: Family::default(),
            http_duration: Family::new_with_constructor(latency),
            process_rss: Gauge::default(),
            snapshot_uploads: Family::default(),
            backups: Family::default(),
            backup_age: FloatGauge::default(),
            janitor_removed: Family::default(),
            janitor_bytes: Family::default(),
            agent_last_activity: Family::default(),
            agent_cpu: Family::default(),
            agent_memory: Family::default(),
            agent_disk: Family::default(),
            agent_network: Family::default(),
            agent_series_dropped: Counter::default(),
            chunk_disk_free: Gauge::default(),
            chunk_disk_total: Gauge::default(),
            chunk_disk_promised: Gauge::default(),
            chunk_checkpoint_reserve: Gauge::default(),
            registry: Registry::default(),
        };
        let r = &mut registry;
        r.register(
            "tool_calls",
            "Tool calls by tool and outcome",
            m.tool_calls.clone(),
        );
        r.register(
            "tool_call_duration_seconds",
            "Tool call latency, as the caller sees it",
            m.tool_duration.clone(),
        );
        r.register(
            "sandbox_start_duration_seconds",
            "Time to create, restore or thaw a sandbox",
            m.sandbox_start.clone(),
        );
        r.register(
            "sandbox_start_failures",
            "Sandboxes that failed to start",
            m.sandbox_start_failures.clone(),
        );
        r.register(
            "restore_fallbacks",
            "Checkpoints that would not restore: the agent started fresh over its files",
            m.restore_fallbacks.clone(),
        );
        r.register(
            "warm_claims",
            "Agents that started on a warm slot instead of booting",
            m.warm_claims.clone(),
        );
        r.register(
            "warm_source_errors",
            "Refills of a class with warmFrom that couldn't find its snapshot: it restores no slots",
            m.warm_source_errors.clone(),
        );
        r.register(
            "warm_source_downloads",
            "Downloads of a warm source snapshot; slots of one save share a download",
            m.warm_source_downloads.clone(),
        );
        r.register(
            "recording_steps",
            "Display calls recorded as steps",
            m.recording_steps.clone(),
        );
        r.register(
            "recording_frame_bytes",
            "Bytes of recorded frames written",
            m.recording_frame_bytes.clone(),
        );
        r.register(
            "recording_frame_errors",
            "Recorded frames that couldn't be stored: their step has none",
            m.recording_frame_errors.clone(),
        );
        r.register(
            "warm_slots",
            "Booted warm sandboxes waiting for an agent",
            m.warm_slots.clone(),
        );
        r.register(
            "checkpoint_duration_seconds",
            "Time to checkpoint a sandbox on suspend",
            m.checkpoint_duration.clone(),
        );
        r.register(
            "agent_transitions",
            "Agent phase changes by target phase and reason",
            m.transitions.clone(),
        );
        r.register("agents", "Agents by phase", m.agents.clone());
        r.register(
            "live_agents",
            "Agents with a sandbox (running or frozen) by runtime",
            m.live_agents.clone(),
        );
        r.register(
            "accelerators",
            "Accelerator devices on this node by class and state",
            m.accelerators.clone(),
        );
        r.register(
            "egress_decisions",
            "Egress gateway decisions",
            m.egress.clone(),
        );
        r.register(
            "policy_denials",
            "Denials Basera observed, by the layer that refused",
            m.policy_denials.clone(),
        );
        r.register(
            "journal_batch_size",
            "Writes per journal group commit",
            m.journal_batch.clone(),
        );
        r.register(
            "journal_commit_duration_seconds",
            "Time to commit one journal batch (fsync included)",
            m.journal_commit.clone(),
        );
        r.register(
            "http_requests",
            "API requests by method, route and status",
            m.http_requests.clone(),
        );
        r.register(
            "http_request_duration_seconds",
            "API request latency by route",
            m.http_duration.clone(),
        );
        r.register(
            "process_resident_memory_bytes",
            "Daemon resident memory",
            m.process_rss.clone(),
        );
        r.register(
            "backups",
            "Backup rounds of running agents by result",
            m.backups.clone(),
        );
        r.register(
            "backup_age_seconds",
            "Age of the oldest running agent's durable copy among those taking backups",
            m.backup_age.clone(),
        );
        r.register(
            "snapshot_uploads",
            "Single-daemon snapshot uploads after a suspend, by outcome",
            m.snapshot_uploads.clone(),
        );
        r.register(
            "janitor_removed",
            "Files and directories the janitor removed, by kind",
            m.janitor_removed.clone(),
        );
        r.register(
            "janitor_reclaimed_bytes",
            "Bytes the janitor reclaimed, by kind",
            m.janitor_bytes.clone(),
        );
        r.register(
            "agent_last_activity_timestamp_seconds",
            "When each agent last did work: a call, a running process or an open session",
            m.agent_last_activity.clone(),
        );
        r.register(
            "agent_cpu_seconds",
            "CPU each agent used, across its sandbox's restarts",
            m.agent_cpu.clone(),
        );
        r.register(
            "agent_memory_bytes",
            "Each running agent's memory",
            m.agent_memory.clone(),
        );
        r.register(
            "agent_disk_bytes",
            "Disk each running agent uses on its workspace and root disks",
            m.agent_disk.clone(),
        );
        r.register(
            "agent_network_bytes",
            "Bytes each agent received (rx) and sent (tx) through its egress gateway",
            m.agent_network.clone(),
        );
        r.register(
            "agent_series_dropped",
            "Samples not exported because metrics.agent_series_max was reached",
            m.agent_series_dropped.clone(),
        );
        r.register(
            "chunk_disk_free_bytes",
            "Free bytes on the filesystem holding the state dir",
            m.chunk_disk_free.clone(),
        );
        r.register(
            "chunk_disk_total_bytes",
            "Size of the filesystem holding the state dir",
            m.chunk_disk_total.clone(),
        );
        r.register(
            "chunk_disk_promised_bytes",
            "Workspace and root disk sizes of the agents on this node, running or suspended",
            m.chunk_disk_promised.clone(),
        );
        r.register(
            "chunk_checkpoint_reserve_bytes",
            "Memory of running agents: what suspending them would write to disk",
            m.chunk_checkpoint_reserve.clone(),
        );
        Self { registry, ..m }
    }

    pub fn encode(&self) -> String {
        self.process_rss.set(rss_bytes());
        let mut out = String::new();
        let _ = prometheus_client::encoding::text::encode(&mut out, &self.registry);
        out
    }

    pub fn tool(&self, tool: &str, outcome: &str, took: Duration) {
        self.tool_calls
            .get_or_create(&ToolLabels {
                tool: tool.into(),
                outcome: outcome.into(),
            })
            .inc();
        self.tool_duration
            .get_or_create(&ToolName { tool: tool.into() })
            .observe(took.as_secs_f64());
    }

    pub fn start(&self, runtime: &str, kind: &str, took: Duration) {
        self.sandbox_start
            .get_or_create(&StartLabels {
                runtime: runtime.into(),
                kind: kind.into(),
            })
            .observe(took.as_secs_f64());
    }

    pub fn transition(&self, to: &str, reason: &str) {
        self.transitions
            .get_or_create(&TransitionLabels {
                to: to.into(),
                reason: reason.into(),
            })
            .inc();
    }
}

fn rss_bytes() -> i64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .map(str::to_owned)
        })
        .and_then(|l| {
            l.split_whitespace()
                .nth(1)
                .and_then(|k| k.parse::<i64>().ok())
        })
        .map(|kib| kib * 1024)
        .unwrap_or(0)
}

/// The daemon's metrics.
pub fn get() -> &'static Metrics {
    static M: OnceLock<Metrics> = OnceLock::new();
    M.get_or_init(Metrics::new)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_with_prefix_and_labels() {
        let m = get();
        m.tool("exec", "ok", Duration::from_millis(2));
        m.start("light", "create", Duration::from_millis(5));
        let text = m.encode();
        assert!(
            text.contains("basera_tool_calls_total{tool=\"exec\",outcome=\"ok\"}"),
            "{text}"
        );
        assert!(text.contains("basera_tool_call_duration_seconds_bucket"));
        assert!(text.contains(
            "basera_sandbox_start_duration_seconds_count{runtime=\"light\",kind=\"create\"}"
        ));
        assert!(text.ends_with("# EOF\n"));
    }
}
