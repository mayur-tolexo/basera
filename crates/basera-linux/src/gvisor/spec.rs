//! The OCI bundle for an agent's gVisor sandbox. gVisor implements no Landlock, so the policy
//! layers are intersected first and the result becomes the mount table: a path the policy
//! doesn't grant isn't in the sandbox at all, read-only grants are mounted `ro`, and grants
//! without execute are `noexec`.

use basera_policy::{Access, Layer, wire};
use serde_json::{Value, json};
use std::path::Path;

/// Paths the sandbox always provides itself, whatever the grants say.
const PROVIDED: &[&str] = &["/proc", "/dev", "/tmp", "/sys"];

fn bind(dest: &str, src: &Path, access: Access) -> Value {
    let mut opts = vec!["rbind", "nosuid", "nodev"];
    if !access.contains(Access::WRITE) {
        opts.push("ro");
    }
    if !access.contains(Access::EXECUTE) {
        opts.push("noexec");
    }
    json!({"destination": dest, "type": "bind", "source": src, "options": opts})
}

/// Builds `config.json`. `run_dir` holds the zygote binary, its request and the control socket;
/// `egress_socket` is the gateway's socket for this agent, if it has one.
/// Where the sandbox sits on the host, beyond its mounts.
#[derive(Debug, Default, Clone, Copy)]
pub struct Host<'a> {
    /// Its own cgroup, as runsc's `linux.cgroupsPath`.
    pub cgroups_path: Option<&'a str>,
    /// The root is an OCI image, so host paths aren't bound in.
    pub image_root: bool,
}

pub fn config(
    hostname: &str,
    rootfs: &Path,
    workspace: &Path,
    run_dir: &Path,
    egress_socket: Option<&Path>,
    effective: &Layer,
    host: Host<'_>,
) -> Value {
    let Host {
        cgroups_path,
        image_root,
    } = host;
    let mut mounts = vec![
        json!({"destination": "/proc", "type": "proc", "source": "proc"}),
        json!({"destination": "/dev", "type": "tmpfs", "source": "tmpfs", "options": ["nosuid", "strictatime", "mode=755", "size=65536k"]}),
        json!({"destination": "/dev/pts", "type": "devpts", "source": "devpts", "options": ["nosuid", "noexec", "newinstance", "ptmxmode=0666", "mode=0620"]}),
        json!({"destination": "/dev/shm", "type": "tmpfs", "source": "shm", "options": ["nosuid", "noexec", "nodev", "mode=1777", "size=65536k"]}),
        json!({"destination": "/sys", "type": "sysfs", "source": "sysfs", "options": ["nosuid", "noexec", "nodev", "ro"]}),
        json!({"destination": "/tmp", "type": "tmpfs", "source": "tmpfs", "options": ["nosuid", "nodev", "mode=1777"]}),
    ];
    // Grants, shallowest first so a nested grant mounts over its parent.
    let mut grants: Vec<_> = effective.fs.iter().flatten().collect();
    grants.sort_by_key(|g| g.path.components().count());
    for g in grants {
        let Some(dest) = g.path.to_str() else {
            continue;
        };
        if PROVIDED
            .iter()
            .any(|p| Path::new(dest) == Path::new(p) || g.path.starts_with(p))
        {
            continue;
        }
        // With an image as root, host paths stay out: the image brings its own /usr and /etc.
        if image_root && !g.path.starts_with("/workspace") {
            continue;
        }
        if let Ok(rel) = g.path.strip_prefix("/workspace") {
            // The workspace (or part of it), from the agent's host directory.
            let src = if rel.as_os_str().is_empty() {
                workspace.to_path_buf()
            } else {
                workspace.join(rel)
            };
            mounts.push(bind(dest, &src, g.access));
        } else if g.path.exists() {
            mounts.push(bind(dest, &g.path, g.access));
        }
    }
    mounts.push(json!({"destination": wire::SANDBOX_RUN_DIR, "type": "bind", "source": run_dir, "options": ["rbind", "nosuid", "nodev"]}));
    if let Some(sock) = egress_socket {
        mounts.push(json!({"destination": wire::EGRESS_SOCKET, "type": "bind", "source": sock, "options": ["bind"]}));
    }
    json!({
        "ociVersion": "1.0.2",
        "process": {
            "terminal": false,
            "user": {"uid": 0, "gid": 0},
            "args": [format!("{}/basera-exec", wire::SANDBOX_RUN_DIR), "--sandbox", format!("{}/init.json", wire::SANDBOX_RUN_DIR)],
            "env": ["PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"],
            "cwd": "/",
            "noNewPrivileges": true,
            // Only what pid 1 needs to start commands as the agent user, who has none.
            "capabilities": {
                "bounding": ["CAP_SETUID", "CAP_SETGID"],
                "effective": ["CAP_SETUID", "CAP_SETGID"],
                "permitted": ["CAP_SETUID", "CAP_SETGID"],
            },
        },
        "root": {"path": rootfs, "readonly": false},
        "hostname": hostname,
        "mounts": mounts,
        "linux": linux(cgroups_path),
    })
}

/// The sandbox's namespaces, and its own cgroup when the daemon has one to give: runsc puts
/// the Sentry and gofer there, so the kernel enforces the agent's limits on all of it.
fn linux(cgroups_path: Option<&str>) -> Value {
    let mut l = json!({"namespaces": [{"type": "pid"}, {"type": "network"}, {"type": "ipc"}, {"type": "uts"}, {"type": "mount"}]});
    if let Some(p) = cgroups_path {
        l["cgroupsPath"] = json!(p);
    }
    l
}

#[cfg(test)]
mod tests {
    use super::*;
    use basera_policy::Grant;

    fn find<'a>(c: &'a Value, dest: &str) -> Option<&'a Value> {
        c["mounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["destination"] == dest)
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn policy_becomes_mounts() {
        let g = |p: &str, a: Access| Grant {
            path: p.into(),
            access: a,
        };
        let eff = Layer {
            fs: Some(vec![
                g("/usr", Access::READ | Access::EXECUTE),
                g("/etc", Access::READ),
                g("/workspace", Access::READ | Access::WRITE | Access::EXECUTE),
                g("/workspace/ro", Access::READ),
                g("/proc", Access::READ),
                g("/does/not/exist", Access::READ),
            ]),
            net: None,
        };
        let c = config(
            "a",
            Path::new("/r"),
            Path::new("/ws"),
            Path::new("/run-a"),
            None,
            &eff,
            Host {
                cgroups_path: Some("/basera/agent-a"),
                image_root: false,
            },
        );
        assert_eq!(c["linux"]["cgroupsPath"], "/basera/agent-a");
        let opts = |d: &str| {
            find(&c, d).unwrap()["options"]
                .as_array()
                .unwrap()
                .iter()
                .map(|o| o.as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        };
        assert!(opts("/usr").contains(&"ro".into()) && !opts("/usr").contains(&"noexec".into()));
        assert!(
            opts("/etc").contains(&"ro".into()) && opts("/etc").contains(&"noexec".into()),
            "read without execute"
        );
        assert!(!opts("/workspace").contains(&"ro".into()));
        assert_eq!(find(&c, "/workspace").unwrap()["source"], "/ws");
        assert_eq!(find(&c, "/workspace/ro").unwrap()["source"], "/ws/ro");
        assert!(opts("/workspace/ro").contains(&"ro".into()));
        assert_eq!(
            find(&c, "/proc").unwrap()["type"],
            "proc",
            "provided, not bound from the host"
        );
        assert!(find(&c, "/does/not/exist").is_none());
        assert!(find(&c, "/home").is_none(), "ungranted paths are absent");
        let order: Vec<_> = c["mounts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["destination"].as_str().unwrap().to_string())
            .collect();
        assert!(
            order.iter().position(|d| d == "/workspace")
                < order.iter().position(|d| d == "/workspace/ro")
        );
    }
}
