//! Policy layers (RFC-0001, "Policy layers").
//!
//! Effective access is platform ∩ tenant ∩ agent. On the Light tier the kernel computes that
//! intersection, because `basera-exec` stacks one Landlock ruleset per layer. [`effective`]
//! computes the same thing in userspace for tiers without Landlock and for explaining a
//! denial. Its result is never wider than any single layer.

#[cfg(target_os = "linux")]
pub mod fdpass;
#[cfg(target_os = "linux")]
pub mod fsat;
#[cfg(target_os = "linux")]
pub mod watch;
pub mod wire;

use basera_core::{FsAccess, FsRule, NetProto, PolicyLayer, PolicyLayers};
use serde::{Deserialize, Serialize};
use std::net::IpAddr;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PolicyError {
    #[error("{layer} layer: path {path:?} must be absolute and normalised (no `.`, `..` or `//`)")]
    BadPath { layer: &'static str, path: PathBuf },
    #[error("{layer} layer: rule for {path:?} grants no access")]
    NoAccess { layer: &'static str, path: PathBuf },
    #[error("{layer} layer: tcp/udp rules need a port (1-65535) or a host")]
    NoPort { layer: &'static str },
    #[error("{layer} layer: no preset {preset:?}; known: {known}")]
    UnknownPreset {
        layer: &'static str,
        preset: String,
        known: String,
    },
    #[error("{layer} layer: a preset rule takes no port or host")]
    PresetWithTarget { layer: &'static str },
}

/// Hosts that package managers reach, by name, so a policy can allow installs in one line. An
/// empty host is any host on that port.
pub const PRESETS: &[(&str, &[(&str, u16)])] = &[
    ("internet", &[("", 80), ("", 443)]),
    (
        "pypi",
        &[("pypi.org", 443), ("files.pythonhosted.org", 443)],
    ),
    ("npm", &[("registry.npmjs.org", 443)]),
    (
        "yarn",
        &[("registry.yarnpkg.com", 443), ("repo.yarnpkg.com", 443)],
    ),
    (
        "debian",
        &[
            ("deb.debian.org", 80),
            ("deb.debian.org", 443),
            ("security.debian.org", 80),
            ("security.debian.org", 443),
        ],
    ),
    (
        "ubuntu",
        &[
            ("archive.ubuntu.com", 80),
            ("archive.ubuntu.com", 443),
            ("security.ubuntu.com", 80),
            ("security.ubuntu.com", 443),
            ("ports.ubuntu.com", 80),
            ("ports.ubuntu.com", 443),
        ],
    ),
    (
        "alpine",
        &[
            ("dl-cdn.alpinelinux.org", 80),
            ("dl-cdn.alpinelinux.org", 443),
        ],
    ),
    (
        "crates",
        &[
            ("index.crates.io", 443),
            ("static.crates.io", 443),
            ("crates.io", 443),
        ],
    ),
    ("go", &[("proxy.golang.org", 443), ("sum.golang.org", 443)]),
    (
        "github",
        &[
            ("github.com", 443),
            ("codeload.github.com", 443),
            ("objects.githubusercontent.com", 443),
            ("raw.githubusercontent.com", 443),
        ],
    ),
];

/// Read, write and execute as a small bit set, so intersections are cheap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct Access(u8);

impl Access {
    pub const READ: Access = Access(1);
    pub const WRITE: Access = Access(2);
    pub const EXECUTE: Access = Access(4);

    pub fn from_rule(access: &[FsAccess]) -> Self {
        access.iter().fold(Access(0), |a, x| {
            a | match x {
                FsAccess::Read => Access::READ,
                FsAccess::Write => Access::WRITE,
                FsAccess::Execute => Access::EXECUTE,
            }
        })
    }

    pub fn contains(self, other: Access) -> bool {
        self.0 & other.0 == other.0
    }

    pub fn is_empty(self) -> bool {
        self.0 == 0
    }
}

impl std::ops::BitOr for Access {
    type Output = Access;
    fn bitor(self, o: Access) -> Access {
        Access(self.0 | o.0)
    }
}

impl std::ops::BitAnd for Access {
    type Output = Access;
    fn bitand(self, o: Access) -> Access {
        Access(self.0 & o.0)
    }
}

/// A grant on a directory or file and everything beneath it, as Landlock's path-beneath rules.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    pub path: PathBuf,
    pub access: Access,
}

/// One allowed destination: a port, optionally limited to one host. Kernels enforce the port;
/// only the egress gateway can enforce the host.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PortGrant {
    pub proto: NetProto,
    /// [`ANY_PORT`] on a host grant: every port of that host.
    pub port: u16,
    pub host: Option<String>,
}

/// One validated layer. `None` means the layer does not restrict that dimension.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Layer {
    pub fs: Option<Vec<Grant>>,
    pub net: Option<Vec<PortGrant>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Layers {
    pub platform: Layer,
    pub tenant: Layer,
    pub agent: Layer,
}

impl Layers {
    pub fn iter(&self) -> impl Iterator<Item = (&'static str, &Layer)> {
        [
            ("platform", &self.platform),
            ("tenant", &self.tenant),
            ("agent", &self.agent),
        ]
        .into_iter()
    }
}

/// True for absolute paths made only of normal components. Checked on the raw bytes because
/// `Path::components` silently drops interior `.` segments.
pub fn is_normal_absolute(p: &Path) -> bool {
    let bytes = p.as_os_str().as_encoded_bytes();
    let Some(rest) = bytes.strip_prefix(b"/") else {
        return false;
    };
    rest.is_empty()
        || rest
            .split(|b| *b == b'/')
            .all(|seg| !seg.is_empty() && seg != b"." && seg != b"..")
}

/// `p` is `root` or lies beneath it, compared component by component (so `/usrx` is not
/// beneath `/usr`).
pub fn is_beneath(p: &Path, root: &Path) -> bool {
    p.starts_with(root)
}

fn layer(name: &'static str, l: &PolicyLayer, presets: &Presets) -> Result<Layer, PolicyError> {
    let fs =
        l.fs.as_ref()
            .map(|rules| {
                rules
                    .iter()
                    .map(|FsRule { path, access }| {
                        if !is_normal_absolute(path) {
                            return Err(PolicyError::BadPath {
                                layer: name,
                                path: path.clone(),
                            });
                        }
                        let access = Access::from_rule(access);
                        if access.is_empty() {
                            return Err(PolicyError::NoAccess {
                                layer: name,
                                path: path.clone(),
                            });
                        }
                        Ok(Grant {
                            path: path.clone(),
                            access,
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?;
    let net = l
        .net
        .as_ref()
        .map(|rules| {
            let mut grants = Vec::new();
            for r in rules {
                match (&r.preset, r.port) {
                    (Some(_), _) if r.port.is_some() || r.host.is_some() => {
                        return Err(PolicyError::PresetWithTarget { layer: name });
                    }
                    (Some(p), _) => {
                        let hosts: Vec<(Option<String>, u16)> =
                            match PRESETS.iter().find(|(n, _)| n == p) {
                                Some((_, h)) => h
                                    .iter()
                                    .map(|(host, port)| {
                                        ((!host.is_empty()).then(|| (*host).to_owned()), *port)
                                    })
                                    .collect(),
                                None => presets.get(p).cloned().ok_or_else(|| {
                                    PolicyError::UnknownPreset {
                                        layer: name,
                                        preset: p.clone(),
                                        known: PRESETS
                                            .iter()
                                            .map(|(n, _)| *n)
                                            .chain(presets.keys().map(String::as_str))
                                            .collect::<Vec<_>>()
                                            .join(", "),
                                    }
                                })?,
                            };
                        grants.extend(hosts.into_iter().map(|(host, port)| PortGrant {
                            proto: NetProto::Tcp,
                            port,
                            host,
                        }));
                    }
                    // A host without a port is every port of that host, and `*` every host, so
                    // `{host: "*"}` is all egress, said outright; the gateway enforces both.
                    (None, None) if r.host.is_some() => grants.push(PortGrant {
                        proto: r.proto,
                        port: ANY_PORT,
                        host: any_host(&r.host),
                    }),
                    (None, None) | (None, Some(ANY_PORT)) => {
                        return Err(PolicyError::NoPort { layer: name });
                    }
                    (None, Some(port)) => grants.push(PortGrant {
                        proto: r.proto,
                        port,
                        host: any_host(&r.host),
                    }),
                }
            }
            Ok(grants)
        })
        .transpose()?;
    Ok(Layer { fs, net })
}

/// Presets an operator defines, by name: hosts (`None` for any) and ports.
pub type Presets = std::collections::BTreeMap<String, Vec<(Option<String>, u16)>>;

/// One entry of an operator's preset: `host:port`, where the host may be `*.example.com`, or
/// `*` for any host.
pub fn parse_preset_entry(s: &str) -> Result<(Option<String>, u16), String> {
    let (host, port) = s
        .rsplit_once(':')
        .ok_or_else(|| format!("{s:?} is not host:port"))?;
    let port: u16 = port
        .parse()
        .ok()
        .filter(|p| *p != 0)
        .ok_or_else(|| format!("{s:?}: {port:?} is not a port"))?;
    match host {
        "" => Err(format!("{s:?} has no host; use * for any host")),
        "*" => Ok((None, port)),
        h => Ok((Some(h.to_owned()), port)),
    }
}

/// `*` as a rule's host is any host.
fn any_host(host: &Option<String>) -> Option<String> {
    host.clone().filter(|h| h != "*")
}

/// Whether `name` is a built-in preset, which an operator's can't replace.
pub fn is_builtin_preset(name: &str) -> bool {
    PRESETS.iter().any(|(n, _)| *n == name)
}

pub fn validate(layers: &PolicyLayers) -> Result<Layers, PolicyError> {
    validate_with(layers, &Presets::new())
}

/// [`validate`], with the operator's own presets beside the built-in ones.
pub fn validate_with(layers: &PolicyLayers, presets: &Presets) -> Result<Layers, PolicyError> {
    Ok(Layers {
        platform: layer("platform", &layers.platform, presets)?,
        tenant: layer("tenant", &layers.tenant, presets)?,
        agent: layer("agent", &layers.agent, presets)?,
    })
}

/// Intersection of two grant sets under path-beneath semantics: a grant survives only where
/// both sides grant, on the deeper of the two paths, with the access both allow.
fn intersect_fs(a: &[Grant], b: &[Grant]) -> Vec<Grant> {
    let mut out = vec![];
    for x in a {
        for y in b {
            let (path, ok) = if is_beneath(&x.path, &y.path) {
                (&x.path, true)
            } else if is_beneath(&y.path, &x.path) {
                (&y.path, true)
            } else {
                (&x.path, false)
            };
            let access = x.access & y.access;
            if ok && !access.is_empty() {
                out.push(Grant {
                    path: path.clone(),
                    access,
                });
            }
        }
    }
    out
}

/// Same protocol and port; a host on either side narrows the result to that host.
fn intersect_ports(a: &[PortGrant], b: &[PortGrant]) -> Vec<PortGrant> {
    let mut out = vec![];
    for x in a {
        for y in b {
            let port = match (x.port, y.port) {
                (p, q) if p == q => p,
                (ANY_PORT, q) => q,
                (p, ANY_PORT) => p,
                _ => continue,
            };
            if x.proto != y.proto {
                continue;
            }
            let host = match (&x.host, &y.host) {
                (None, h) | (h, None) => h.clone(),
                // Wildcards narrow too: *.example.com and api.example.com meet at api.example.com.
                (Some(p), Some(q)) if host_matches(p, q) || p.eq_ignore_ascii_case(q) => {
                    Some(q.clone())
                }
                (Some(p), Some(q)) if host_matches(q, p) => Some(p.clone()),
                _ => continue,
            };
            let g = PortGrant {
                proto: x.proto,
                port,
                host,
            };
            if !out.contains(&g) {
                out.push(g);
            }
        }
    }
    out
}

fn meet<T: Clone>(
    a: &Option<Vec<T>>,
    b: &Option<Vec<T>>,
    f: impl Fn(&[T], &[T]) -> Vec<T>,
) -> Option<Vec<T>> {
    match (a, b) {
        (None, None) => None,
        (Some(x), None) | (None, Some(x)) => Some(x.clone()),
        (Some(x), Some(y)) => Some(f(x, y)),
    }
}

/// platform ∩ tenant ∩ agent.
pub fn effective(l: &Layers) -> Layer {
    let fs = meet(
        &meet(&l.platform.fs, &l.tenant.fs, intersect_fs),
        &l.agent.fs,
        intersect_fs,
    );
    let net = meet(
        &meet(&l.platform.net, &l.tenant.net, intersect_ports),
        &l.agent.net,
        intersect_ports,
    );
    Layer { fs, net }
}

/// Access the effective policy grants on `path`: the union of every grant covering it.
pub fn allowed(fs: &Option<Vec<Grant>>, path: &Path) -> Access {
    match fs {
        None => Access::READ | Access::WRITE | Access::EXECUTE,
        Some(gs) => gs
            .iter()
            .filter(|g| is_beneath(path, &g.path))
            .fold(Access(0), |a, g| a | g.access),
    }
}

/// Which layer refuses `want` on `path`, for an actionable denial message.
pub fn denied_by(l: &Layers, path: &Path, want: Access) -> Option<&'static str> {
    l.iter()
        .find(|(_, layer)| !allowed(&layer.fs, path).contains(want))
        .map(|(n, _)| n)
}

#[cfg(test)]
mod tests;

/// The platform layer every agent starts from: system directories readable and executable,
/// the workspace and /tmp writable, and nothing of the host beyond what the sandbox mounts.
pub fn platform_default() -> PolicyLayer {
    use FsAccess::*;
    let rule = |path: &str, access: &[FsAccess]| FsRule {
        path: path.into(),
        access: access.to_vec(),
    };
    PolicyLayer {
        fs: Some(vec![
            rule("/usr", &[Read, Execute]),
            rule("/bin", &[Read, Execute]),
            rule("/sbin", &[Read, Execute]),
            rule("/lib", &[Read, Execute]),
            rule("/lib64", &[Read, Execute]),
            rule("/lib32", &[Read, Execute]),
            rule("/etc", &[Read]),
            rule("/proc", &[Read]),
            rule("/dev", &[Read, Write]),
            rule("/tmp", &[Read, Write, Execute]),
            rule("/workspace", &[Read, Write, Execute]),
        ]),
        net: None,
    }
}

/// The port of a host grant that covers every port of its host. Never a real destination.
pub const ANY_PORT: u16 = 0;

/// Whether `pattern` covers `host`: an exact name, `*.example.com` for any subdomain (not
/// `example.com` itself), or an IP address or network (`203.0.113.0/24`) for an address or
/// network inside it. Names are case-insensitive and a trailing dot is ignored.
pub fn host_matches(pattern: &str, host: &str) -> bool {
    if let Some(net) = ip_net(pattern) {
        // An address grant reaches addresses only, so the resolver answers no names for it.
        return ip_net(host).is_some_and(|h| net_contains(net, h));
    }
    let p = pattern.trim_end_matches('.').to_ascii_lowercase();
    let h = host.trim_end_matches('.').to_ascii_lowercase();
    match p.strip_prefix("*.") {
        Some(suffix) => {
            h.len() > suffix.len()
                && h.ends_with(suffix)
                && h.as_bytes()[h.len() - suffix.len() - 1] == b'.'
        }
        None => p == h,
    }
}

/// Why a grant's host can't be one, if it can't: one written like an address or network
/// (`/`, `:`, or only digits and dots) must parse as one, without brackets or a zone. Checked
/// when a policy is written, not when stored ones apply, where such a host matches nothing.
pub fn check_host(host: &str) -> Result<(), String> {
    let address_like = host.contains(['/', ':', '[', ']', '%'])
        || host.bytes().all(|b| b.is_ascii_digit() || b == b'.');
    match !address_like || ip_net(host).is_some() {
        true => Ok(()),
        false => Err(format!(
            "host {host:?} is not a valid IP address or network (address/prefix length)"
        )),
    }
}

/// Whether `name` is an IP address or network rather than a name: a resolver has no answer
/// for it that a grant could trust.
pub fn is_address(name: &str) -> bool {
    ip_net(name.trim_end_matches('.')).is_some()
}

/// [`check_host`] for every `net` rule of a written policy (`{fs, net}` as JSON).
pub fn bad_hosts(policy: &serde_json::Value) -> Vec<String> {
    policy["net"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| r["host"].as_str())
        .filter_map(|h| check_host(h).err())
        .collect()
}

/// What is wrong with an agent's written `egressRoutes` (a JSON array of `{hosts, via}`).
pub fn bad_routes(routes: &serde_json::Value) -> Vec<String> {
    let mut errors = Vec::new();
    for (i, r) in routes.as_array().into_iter().flatten().enumerate() {
        if r["via"].as_str().is_none_or(str::is_empty) {
            errors.push(format!("egressRoutes[{i}].via must name an upstream"));
        }
        let hosts = r["hosts"].as_array().map(Vec::as_slice).unwrap_or_default();
        if hosts.is_empty() {
            errors.push(format!(
                "egressRoutes[{i}].hosts must name at least one host"
            ));
        }
        for h in hosts {
            match h.as_str().filter(|h| !h.is_empty()) {
                None => errors.push(format!("egressRoutes[{i}]: hosts must be non-empty names")),
                // Upstreams are asked for a name, so routes match names only.
                Some(h) if is_address(h) || check_host(h).is_err() => errors.push(format!(
                    "egressRoutes[{i}]: host {h:?} must be a name or *.name, not an address"
                )),
                Some(_) => {}
            }
        }
    }
    errors
}

/// Whether the route host `pattern` covers `host`: `*` every name, else as [`host_matches`].
pub fn route_matches(pattern: &str, host: &str) -> bool {
    pattern == "*" || host_matches(pattern, host)
}

/// An address or `address/length` as an IPv6 prefix, IPv4 mapped into `::ffff:0:0/96` so both
/// forms of an IPv4 address compare equal.
fn ip_net(s: &str) -> Option<(u128, u32)> {
    let (addr, len) = match s.split_once('/') {
        Some((a, l)) if !l.is_empty() && l.bytes().all(|b| b.is_ascii_digit()) => {
            (a, Some(l.parse::<u32>().ok()?))
        }
        Some(_) => return None,
        None => (s, None),
    };
    match addr.parse::<IpAddr>().ok()? {
        IpAddr::V4(a) => {
            let len = len.unwrap_or(32);
            (len <= 32).then(|| (u128::from(a.to_ipv6_mapped()), len + 96))
        }
        IpAddr::V6(a) => {
            let len = len.unwrap_or(128);
            (len <= 128).then(|| (u128::from(a), len))
        }
    }
}

/// Whether the network `outer` holds all of `inner`, an address being a full-length network.
fn net_contains((net, len): (u128, u32), (addr, addr_len): (u128, u32)) -> bool {
    let mask = u128::MAX.checked_shl(128 - len).unwrap_or(0);
    addr_len >= len && (net ^ addr) & mask == 0
}

/// Whether the effective policy lets an agent reach `host:port` over TCP. Egress is denied
/// unless some grant covers it; a grant without a host allows any host on its port.
pub fn egress_allowed(net: &Option<Vec<PortGrant>>, host: &str, port: u16) -> bool {
    egress_allowed_over(net, NetProto::Tcp, host, port)
}

/// [`egress_allowed`] for either protocol.
pub fn egress_allowed_over(
    net: &Option<Vec<PortGrant>>,
    proto: NetProto,
    host: &str,
    port: u16,
) -> bool {
    let Some(grants) = net else { return false };
    grants.iter().any(|g| {
        g.proto == proto
            && (g.port == port || g.port == ANY_PORT)
            && g.host.as_deref().is_none_or(|p| host_matches(p, host))
    })
}

/// Whether some grant could reach `host` at all: what an agent's resolver answers names for.
pub fn name_granted(net: &Option<Vec<PortGrant>>, host: &str) -> bool {
    let Some(grants) = net else { return false };
    grants
        .iter()
        .any(|g| g.host.as_deref().is_none_or(|p| host_matches(p, host)))
}
