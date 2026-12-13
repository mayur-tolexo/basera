use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProbeStatus {
    Ok,
    /// The kernel or host could provide it, but it is switched off.
    Disabled,
    Missing,
    /// The probe could not run; `detail` says why.
    Unknown,
    /// Not applicable on this operating system.
    Unsupported,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Probe {
    pub name: String,
    pub status: ProbeStatus,
    pub detail: String,
}

impl Probe {
    pub fn new(name: &str, status: ProbeStatus, detail: impl Into<String>) -> Self {
        Self {
            name: name.to_owned(),
            status,
            detail: detail.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostReport {
    pub os: String,
    pub arch: String,
    pub kernel: String,
    pub probes: Vec<Probe>,
}

impl HostReport {
    pub fn probe(&self, name: &str) -> Option<&Probe> {
        self.probes.iter().find(|p| p.name == name)
    }
}

/// Every probe name, in display order. Each OS backend reports all of them.
pub const PROBE_NAMES: &[&str] = &[
    "landlock",
    "seccomp",
    "cgroup-v2",
    "user-namespaces",
    "network-namespaces",
    "runsc",
    "runsc-checkpoint",
    "sandbox-root",
    "kvm",
    "ebpf",
];
