//! Policy rules as written by users. Resolution and intersection live in `basera-policy` (M2).

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "kebab-case")]
pub enum FsAccess {
    Read,
    Write,
    Execute,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct FsRule {
    pub path: PathBuf,
    pub access: Vec<FsAccess>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "kebab-case")]
pub enum NetProto {
    #[default]
    Tcp,
    Udp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NetRule {
    #[serde(default)]
    pub proto: NetProto,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    /// Enforced only by the egress gateway; kernels see addresses, not names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    /// A named set of hosts, such as a package registry's (`pypi`, `npm`, `debian`), in place of
    /// `port` and `host`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PolicyLayer {
    /// Omitted: this layer adds no filesystem restriction. Empty: no filesystem access at all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fs: Option<Vec<FsRule>>,
    /// Omitted: this layer adds no network restriction. Empty: no connections at all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net: Option<Vec<NetRule>>,
}

/// Applied in field order; each layer may only narrow the ones before it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyLayers {
    pub platform: PolicyLayer,
    pub tenant: PolicyLayer,
    pub agent: PolicyLayer,
}
