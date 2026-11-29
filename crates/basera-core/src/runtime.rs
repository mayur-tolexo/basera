use serde::{Deserialize, Serialize};

/// Sandbox tiers, from lightest to strongest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Tier {
    Light,
    Wasm,
    Gvisor,
    Microvm,
}

/// What a runtime's boundary actually guarantees. Drivers report it; it is never
/// configurable, so a misconfiguration cannot promote access control to a tenant boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Isolation {
    /// Shares the host kernel with no separate kernel surface: single-tenant only.
    AccessControl,
    TenantBoundary,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Checkpoint {
    /// Full memory and process state.
    Memory,
    /// Processes are stopped; only the workspace survives.
    FilesystemOnly,
    None,
}
