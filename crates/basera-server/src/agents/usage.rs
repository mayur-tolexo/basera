//! Per-agent activity and usage: when an agent last did work, and the CPU, memory and network
//! it used. A platform pauses idle sandboxes and bills by these. Totals survive the sandbox
//! stopping and starting again; memory is only reported while it runs.

use crate::metrics;
use basera_platform::SandboxStats;
use chrono::{DateTime, TimeZone, Utc};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct UsageConfig {
    /// Export `basera_agent_*` series labelled by tenant and agent.
    pub agent_series: bool,
    /// At most this many agents get series; the rest still answer `/stats`.
    pub max_series: usize,
    /// How often running agents are sampled.
    pub sample_every: Duration,
    /// CPU, in millicores averaged between samples, above which a running agent is active.
    pub active_cpu_millis: u64,
}

impl Default for UsageConfig {
    fn default() -> Self {
        Self {
            agent_series: true,
            max_series: 1000,
            sample_every: Duration::from_secs(10),
            active_cpu_millis: 50,
        }
    }
}

/// A sandbox's counters at one sample, to tell whether it worked by the next.
#[derive(Debug, Clone, Copy)]
pub struct Counters {
    pub at: Instant,
    /// `None` when the runtime couldn't report its CPU.
    pub cpu_usec: Option<u64>,
    pub rx: u64,
    pub tx: u64,
}

/// Whether the sandbox moved network bytes or averaged more than `cpu_millis` of CPU between
/// `prev` and `now`; `None` when that can't be told: a window under `min_window`, where CPU is
/// scheduler noise, or a CPU counter that is unknown or went down.
pub fn worked(
    prev: &Counters,
    now: &Counters,
    cpu_millis: u64,
    min_window: Duration,
) -> Option<bool> {
    let window = now.at.checked_duration_since(prev.at)?;
    if window < min_window {
        return None;
    }
    if now.rx != prev.rx || now.tx != prev.tx {
        return Some(true);
    }
    // An unknown or reset counter (a sandbox restored in place) can't show the work was absent.
    let used = match (prev.cpu_usec, now.cpu_usec) {
        (Some(a), Some(b)) if b >= a => b - a,
        _ => return None,
    };
    Some(u128::from(used) * 1000 > u128::from(cpu_millis) * window.as_micros())
}

/// What `GET .../agents/{name}/stats` answers.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AgentStats {
    /// The last API or tool call, bytes on an open session, or CPU or network use above the
    /// configured floor; `null` if never.
    pub last_activity: Option<DateTime<Utc>>,
    /// CPU used over the agent's life, across restarts.
    pub cpu_seconds: f64,
    /// Memory now; 0 when the sandbox isn't running.
    pub memory_bytes: u64,
    /// Bytes received and sent through the agent's egress gateway, over its life.
    pub net_rx: u64,
    pub net_tx: u64,
    /// Disk in use now, its workspace's and root's disks together; absent while it isn't
    /// running or has no disk.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_bytes: Option<u64>,
    /// Bytes of recorded frames the agent keeps; absent when it keeps none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recording_bytes: Option<u64>,
    pub sampled_at: Option<DateTime<Utc>>,
    pub running: bool,
}

#[derive(Debug, Default, Clone)]
struct Totals {
    tenant: String,
    name: String,
    last_activity_ms: Option<i64>,
    /// What earlier sandboxes of this agent used, folded in when each stopped.
    cpu_base_usec: u64,
    rx_base: u64,
    tx_base: u64,
    /// The running sandbox's own counters at the last sample.
    cpu_now_usec: u64,
    rx_now: u64,
    tx_now: u64,
    memory: u64,
    disk: Option<u64>,
    sampled_ms: Option<i64>,
    running: bool,
    sandbox: u64,
    retired: u64,
}

impl Totals {
    fn cpu_usec(&self) -> u64 {
        self.cpu_base_usec + self.cpu_now_usec
    }
    fn rx(&self) -> u64 {
        self.rx_base + self.rx_now
    }
    fn tx(&self) -> u64 {
        self.tx_base + self.tx_now
    }
}

/// One running agent's sample.
#[derive(Debug, Clone, Default)]
pub struct Sample {
    pub stats: SandboxStats,
    pub rx: u64,
    pub tx: u64,
    /// Disk in use on the agent's disks; `None` when it has none.
    pub disk_bytes: Option<u64>,
    pub last_activity_ms: i64,
    /// Which sandbox of the agent this came from; a retired one's samples are ignored.
    pub sandbox: u64,
}

#[derive(Debug, Default)]
pub struct Usage {
    cfg: RwLock<UsageConfig>,
    by_uid: Mutex<HashMap<String, Totals>>,
    /// Agents that have series, against `max_series`.
    exported: Mutex<HashSet<(String, String)>>,
}

fn ms_to_time(ms: i64) -> Option<DateTime<Utc>> {
    Utc.timestamp_millis_opt(ms).single()
}

pub fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

impl Usage {
    pub fn configure(&self, cfg: UsageConfig) {
        if let Ok(mut c) = self.cfg.write() {
            *c = cfg;
        }
    }

    pub fn config(&self) -> UsageConfig {
        self.cfg.read().map(|c| c.clone()).unwrap_or_default()
    }

    /// A running agent's latest counters. A counter lower than before means a new sandbox: the
    /// old one's usage was already folded in when it stopped.
    pub fn record(&self, uid: &str, tenant: &str, name: &str, s: Sample) {
        let Ok(mut m) = self.by_uid.lock() else {
            return;
        };
        let t = m.entry(uid.to_owned()).or_default();
        if s.sandbox != 0 && s.sandbox <= t.retired {
            return;
        }
        t.tenant = tenant.to_owned();
        t.name = name.to_owned();
        if !t.running || s.sandbox != t.sandbox {
            t.cpu_now_usec = 0;
            t.rx_now = 0;
            t.tx_now = 0;
        }
        t.sandbox = s.sandbox;
        t.running = true;
        t.cpu_now_usec = s.stats.cpu_usage_usec.max(t.cpu_now_usec);
        t.rx_now = s.rx.max(t.rx_now);
        t.tx_now = s.tx.max(t.tx_now);
        t.memory = s.stats.memory_bytes;
        t.disk = s.disk_bytes;
        if s.last_activity_ms > 0 {
            t.last_activity_ms = Some(t.last_activity_ms.unwrap_or(0).max(s.last_activity_ms));
        }
        t.sampled_ms = Some(now_ms());
        // Exported under the lock, so a concurrent `stopped` can't remove series first.
        let t = t.clone();
        self.export(&t);
    }

    /// Sandbox `sandbox` stopped (0: whichever runs): its usage joins the totals, and its memory
    /// and running series go.
    pub fn stopped(&self, uid: &str, sandbox: u64) {
        let Ok(mut m) = self.by_uid.lock() else {
            return;
        };
        let Some(t) = m.get_mut(uid) else {
            return;
        };
        if !t.running || (sandbox != 0 && sandbox != t.sandbox) {
            t.retired = t.retired.max(sandbox);
            return;
        }
        // Whoever stops it, a late sample of this sandbox must not count it again.
        t.retired = t.retired.max(t.sandbox);
        t.cpu_base_usec += t.cpu_now_usec;
        t.rx_base += t.rx_now;
        t.tx_base += t.tx_now;
        t.cpu_now_usec = 0;
        t.rx_now = 0;
        t.tx_now = 0;
        t.memory = 0;
        t.disk = None;
        t.running = false;
        let (tenant, name) = (t.tenant.clone(), t.name.clone());
        let reg = metrics::get();
        let l = metrics::AgentLabels {
            tenant: tenant.clone(),
            agent: name.clone(),
        };
        reg.agent_memory.remove(&l);
        reg.agent_disk.remove(&l);
        reg.agent_cpu.remove(&l);
        for direction in ["rx", "tx"] {
            reg.agent_network.remove(&metrics::AgentNetLabels {
                tenant: tenant.clone(),
                agent: name.clone(),
                direction: direction.into(),
            });
        }
    }

    /// The agent is gone: every series and total with it.
    pub fn deleted(&self, uid: &str) {
        self.stopped(uid, 0);
        let Some(t) = self.by_uid.lock().ok().and_then(|mut m| m.remove(uid)) else {
            return;
        };
        let l = metrics::AgentLabels {
            tenant: t.tenant.clone(),
            agent: t.name.clone(),
        };
        metrics::get().agent_last_activity.remove(&l);
        if let Ok(mut e) = self.exported.lock() {
            e.remove(&(t.tenant, t.name));
        }
    }

    /// Uids that are running here, by the signals' account.
    pub fn running(&self) -> Vec<String> {
        self.by_uid
            .lock()
            .map(|m| {
                m.iter()
                    .filter(|(_, t)| t.running)
                    .map(|(u, _)| u.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn stats(&self, uid: &str) -> AgentStats {
        let t = self
            .by_uid
            .lock()
            .ok()
            .and_then(|m| m.get(uid).cloned())
            .unwrap_or_default();
        AgentStats {
            last_activity: t.last_activity_ms.and_then(ms_to_time),
            cpu_seconds: t.cpu_usec() as f64 / 1e6,
            memory_bytes: t.memory,
            net_rx: t.rx(),
            net_tx: t.tx(),
            disk_bytes: t.disk,
            recording_bytes: None,
            sampled_at: t.sampled_ms.and_then(ms_to_time),
            running: t.running,
        }
    }

    fn export(&self, t: &Totals) {
        let cfg = self.config();
        if !cfg.agent_series {
            return;
        }
        let key = (t.tenant.clone(), t.name.clone());
        {
            let Ok(mut e) = self.exported.lock() else {
                return;
            };
            if !e.contains(&key) {
                if e.len() >= cfg.max_series {
                    metrics::get().agent_series_dropped.inc();
                    return;
                }
                e.insert(key);
            }
        }
        let m = metrics::get();
        let l = metrics::AgentLabels {
            tenant: t.tenant.clone(),
            agent: t.name.clone(),
        };
        if let Some(ms) = t.last_activity_ms {
            m.agent_last_activity.get_or_create(&l).set(ms as f64 / 1e3);
        }
        m.agent_memory.get_or_create(&l).set(t.memory as i64);
        match t.disk {
            Some(d) => {
                m.agent_disk.get_or_create(&l).set(d as i64);
            }
            None => {
                m.agent_disk.remove(&l);
            }
        }
        raise(&m.agent_cpu.get_or_create(&l), t.cpu_usec() as f64 / 1e6);
        for (direction, v) in [("rx", t.rx()), ("tx", t.tx())] {
            let c = m.agent_network.get_or_create(&metrics::AgentNetLabels {
                tenant: t.tenant.clone(),
                agent: t.name.clone(),
                direction: direction.into(),
            });
            raise_int(&c, v);
        }
    }
}

/// Moves a counter up to `total`; counters never go down.
fn raise(c: &metrics::FloatCounter, total: f64) {
    let now = c.get();
    if total > now {
        c.inc_by(total - now);
    }
}

fn raise_int(c: &prometheus_client::metrics::counter::Counter, total: u64) {
    let now = c.get();
    if total > now {
        c.inc_by(total - now);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(cpu: u64, mem: u64, rx: u64, tx: u64, active: i64) -> Sample {
        Sample {
            stats: SandboxStats {
                cpu_usage_usec: cpu,
                memory_bytes: mem,
                pids: 1,
            },
            rx,
            tx,
            disk_bytes: None,
            last_activity_ms: active,
            sandbox: 0,
        }
    }

    fn w(prev: &Counters, now: &Counters, cpu_millis: u64) -> Option<bool> {
        worked(prev, now, cpu_millis, Duration::from_secs(1))
    }

    fn at(base: Instant, secs: u64, cpu: Option<u64>, rx: u64, tx: u64) -> Counters {
        Counters {
            at: base + Duration::from_secs(secs),
            cpu_usec: cpu,
            rx,
            tx,
        }
    }

    #[test]
    fn work_is_cpu_above_the_floor_or_any_network_bytes() {
        let t = Instant::now();
        let prev = at(t, 0, Some(1_000_000), 10, 20);
        // 10 s at 50m is 500 ms of CPU: only more than that counts.
        assert_eq!(
            w(&prev, &at(t, 10, Some(1_500_000), 10, 20), 50),
            Some(false)
        );
        assert_eq!(
            w(&prev, &at(t, 10, Some(1_500_001), 10, 20), 50),
            Some(true)
        );
        assert_eq!(
            w(&prev, &at(t, 10, Some(1_000_100), 10, 20), 50),
            Some(false),
            "a quiet process"
        );
        assert_eq!(
            w(&prev, &at(t, 10, Some(1_000_000), 11, 20), 50),
            Some(true)
        );
        assert_eq!(
            w(&prev, &at(t, 10, Some(1_000_000), 10, 21), 50),
            Some(true)
        );
        assert_eq!(
            w(&prev, &at(t, 10, Some(1_200_000), 10, 20), 10),
            Some(true),
            "a lower floor"
        );
    }

    #[test]
    fn too_short_a_window_or_an_unknown_cpu_proves_nothing() {
        let t = Instant::now();
        let prev = at(t, 0, Some(0), 0, 0);
        let soon = Counters {
            at: t + Duration::from_millis(500),
            cpu_usec: Some(400_000),
            rx: 1,
            tx: 0,
        };
        assert_eq!(w(&prev, &soon, 50), None);
        assert_eq!(
            worked(&prev, &soon, 50, Duration::from_millis(100)),
            Some(true),
            "a short idle timeout judges shorter windows"
        );
        assert_eq!(w(&soon, &prev, 50), None, "out of order");
        assert_eq!(w(&prev, &at(t, 10, None, 0, 0), 50), None);
        assert_eq!(
            w(&at(t, 0, None, 0, 0), &at(t, 10, Some(9_000_000), 0, 0), 50),
            None
        );
        assert_eq!(
            w(&prev, &at(t, 10, None, 1, 0), 50),
            Some(true),
            "bytes still count without a CPU reading"
        );
        assert_eq!(
            w(
                &at(t, 0, Some(9_000_000), 0, 0),
                &at(t, 10, Some(1), 0, 0),
                50
            ),
            None,
            "restored in place: its counter starts again"
        );
    }

    #[test]
    fn the_cpu_floor_defaults_to_50_millicores() {
        assert_eq!(UsageConfig::default().active_cpu_millis, 50);
    }

    #[test]
    fn disk_in_use_is_reported_while_it_runs() {
        let s = Usage::default();
        s.configure(UsageConfig {
            agent_series: true,
            max_series: 100,
            sample_every: Duration::from_secs(1),
            active_cpu_millis: 50,
        });
        s.record("d1", "disk", "worker", sample(1, 64, 0, 0, 1));
        assert_eq!(s.stats("d1").disk_bytes, None, "no disk, no reading");
        let text = metrics::get().encode();
        assert!(
            !text.contains(r#"basera_agent_disk_bytes{tenant="disk""#),
            "{text}"
        );
        let mut with_disk = sample(1, 64, 0, 0, 1);
        with_disk.disk_bytes = Some(4096);
        s.record("d1", "disk", "worker", with_disk);
        assert_eq!(s.stats("d1").disk_bytes, Some(4096));
        let text = metrics::get().encode();
        assert!(
            text.contains(r#"basera_agent_disk_bytes{tenant="disk",agent="worker"} 4096"#),
            "{text}"
        );
        s.stopped("d1", 0);
        assert_eq!(s.stats("d1").disk_bytes, None);
        let text = metrics::get().encode();
        assert!(
            !text.contains(r#"basera_agent_disk_bytes{tenant="disk""#),
            "gone while suspended: {text}"
        );
    }

    #[test]
    fn totals_carry_across_a_restart_and_memory_only_while_running() {
        let s = Usage::default();
        s.record("u1", "acme", "a", sample(2_000_000, 100, 10, 5, 1_000));
        s.record("u1", "acme", "a", sample(3_000_000, 120, 20, 6, 2_000));
        let st = s.stats("u1");
        assert_eq!(st.cpu_seconds, 3.0);
        assert_eq!((st.memory_bytes, st.net_rx, st.net_tx), (120, 20, 6));
        assert!(st.running);
        assert_eq!(st.last_activity.map(|t| t.timestamp_millis()), Some(2_000));

        s.stopped("u1", 0);
        let st = s.stats("u1");
        assert!(!st.running);
        assert_eq!(st.memory_bytes, 0, "no memory while suspended");
        assert_eq!(st.cpu_seconds, 3.0, "usage kept");
        assert_eq!(
            st.last_activity.map(|t| t.timestamp_millis()),
            Some(2_000),
            "last activity kept"
        );

        // A new sandbox starts its counters from zero.
        s.record("u1", "acme", "a", sample(500_000, 50, 1, 1, 0));
        let st = s.stats("u1");
        assert_eq!(st.cpu_seconds, 3.5);
        assert_eq!((st.net_rx, st.net_tx), (21, 7));
        assert_eq!(st.last_activity.map(|t| t.timestamp_millis()), Some(2_000));
    }

    #[test]
    fn a_late_sample_from_a_retired_sandbox_is_not_counted_twice() {
        let s = Usage::default();
        let mut first = sample(2_000_000, 100, 0, 0, 1);
        first.sandbox = 1;
        s.record("u3", "acme", "c", first.clone());
        s.stopped("u3", 1);
        // The sampler read the same sandbox just before it stopped.
        s.record("u3", "acme", "c", first);
        assert_eq!(s.stats("u3").cpu_seconds, 2.0);
        assert!(!s.stats("u3").running);
        let mut second = sample(1_000_000, 10, 0, 0, 1);
        second.sandbox = 2;
        s.record("u3", "acme", "c", second);
        assert_eq!(s.stats("u3").cpu_seconds, 3.0);
        assert!(s.stats("u3").running);
    }

    #[test]
    fn a_sweep_stopping_the_sandbox_first_does_not_double_its_usage() {
        let s = Usage::default();
        let mut run = sample(2_000_000, 100, 10, 0, 1);
        run.sandbox = 7;
        s.record("u4", "acme", "d", run.clone());
        // The sweep saw the agent gone before its suspend took the last sample.
        s.stopped("u4", 0);
        s.record("u4", "acme", "d", run);
        s.stopped("u4", 7);
        let st = s.stats("u4");
        assert_eq!((st.cpu_seconds, st.net_rx), (2.0, 10));
        assert!(!st.running);
    }

    #[test]
    fn unknown_agents_have_empty_stats_and_deletion_forgets() {
        let s = Usage::default();
        let st = s.stats("nope");
        assert_eq!(st.last_activity, None);
        assert_eq!(st.cpu_seconds, 0.0);
        s.record("u2", "acme", "b", sample(1, 1, 1, 1, 5));
        s.deleted("u2");
        assert_eq!(s.stats("u2").sampled_at, None);
        assert!(s.running().is_empty());
    }

    #[test]
    fn series_are_capped_and_follow_the_sandbox() {
        let s = Usage::default();
        s.configure(UsageConfig {
            agent_series: true,
            max_series: 1,
            sample_every: Duration::from_secs(1),
            active_cpu_millis: 50,
        });
        s.record("c1", "capt", "first", sample(1_000_000, 64, 3, 4, 1_500));
        s.record("c2", "capt", "second", sample(1_000_000, 64, 3, 4, 1_500));
        let text = metrics::get().encode();
        assert!(
            text.contains(r#"basera_agent_memory_bytes{tenant="capt",agent="first"} 64"#),
            "{text}"
        );
        assert!(!text.contains(r#"agent="second""#), "capped: {text}");
        assert!(text.contains(r#"basera_agent_cpu_seconds_total{tenant="capt",agent="first"} 1"#));
        assert!(text.contains(
            r#"basera_agent_network_bytes_total{tenant="capt",agent="first",direction="rx"} 3"#
        ));
        s.stopped("c1", 0);
        let text = metrics::get().encode();
        assert!(
            !text.contains(r#"basera_agent_memory_bytes{tenant="capt",agent="first"}"#),
            "memory series gone while suspended: {text}"
        );
        assert!(
            text.contains(
                r#"basera_agent_last_activity_timestamp_seconds{tenant="capt",agent="first"} 1.5"#
            ),
            "last activity kept: {text}"
        );
    }
}
