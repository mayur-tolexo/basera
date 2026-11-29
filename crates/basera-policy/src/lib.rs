//! Policy layers (RFC-0001, "Policy layers").
//!
//! Effective access is platform ∩ tenant ∩ agent. On the Light tier the kernel computes that
//! intersection, because `basera-exec` stacks one Landlock ruleset per layer. [`effective`]
//! computes the same thing in userspace for tiers without Landlock and for explaining a
//! denial. Its result is never wider than any single layer.

#[cfg(target_os = "linux")]
pub mod fdpass;
pub mod wire;

use basera_core::{FsAccess, FsRule, NetProto, NetRule, PolicyLayer, PolicyLayers};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PolicyError {
    #[error("{layer} layer: path {path:?} must be absolute and normalised (no `.`, `..` or `//`)")]
    BadPath { layer: &'static str, path: PathBuf },
    #[error("{layer} layer: rule for {path:?} grants no access")]
    NoAccess { layer: &'static str, path: PathBuf },
    #[error("{layer} layer: tcp/udp rules need a port")]
    NoPort { layer: &'static str },
}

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

fn layer(name: &'static str, l: &PolicyLayer) -> Result<Layer, PolicyError> {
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
    if let Some(rules) = &l.net
        && rules.iter().any(|r| r.port.is_none())
    {
        return Err(PolicyError::NoPort { layer: name });
    }
    let net = l.net.as_ref().map(|rules| {
        rules
            .iter()
            .filter_map(|NetRule { proto, port, host }| {
                port.map(|port| PortGrant {
                    proto: *proto,
                    port,
                    host: host.clone(),
                })
            })
            .collect()
    });
    Ok(Layer { fs, net })
}

pub fn validate(layers: &PolicyLayers) -> Result<Layers, PolicyError> {
    Ok(Layers {
        platform: layer("platform", &layers.platform)?,
        tenant: layer("tenant", &layers.tenant)?,
        agent: layer("agent", &layers.agent)?,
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
            if x.proto != y.proto || x.port != y.port {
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
                port: x.port,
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

/// Whether `pattern` covers `host`: an exact name, or `*.example.com` for any subdomain (not
/// `example.com` itself). Case-insensitive; a trailing dot is ignored.
pub fn host_matches(pattern: &str, host: &str) -> bool {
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

/// Whether the effective policy lets an agent reach `host:port` over TCP. Egress is denied
/// unless some grant covers it; a grant without a host allows any host on its port.
pub fn egress_allowed(net: &Option<Vec<PortGrant>>, host: &str, port: u16) -> bool {
    let Some(grants) = net else { return false };
    grants.iter().any(|g| {
        g.proto == NetProto::Tcp
            && g.port == port
            && g.host.as_deref().is_none_or(|p| host_matches(p, host))
    })
}
