//! The OCI bundle for an agent's gVisor sandbox. gVisor implements no Landlock, so the policy
//! layers are intersected first and the result becomes the mount table: a path the policy
//! doesn't grant isn't in the sandbox at all, read-only grants are mounted `ro`, and grants
//! without execute are `noexec`.

use basera_policy::{Access, Layer, wire};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

/// The OCI version the sandbox spec declares. A checkpoint is stamped with it, so changing it
/// makes older checkpoints refuse to restore (see `stamp`).
pub const OCI_VERSION: &str = "1.0.2";

/// A container root's default capabilities (as Docker grants them), inside the sandbox only.
const ROOT_CAPS: &[&str] = &[
    "CAP_CHOWN",
    "CAP_DAC_OVERRIDE",
    "CAP_FSETID",
    "CAP_FOWNER",
    "CAP_MKNOD",
    "CAP_NET_RAW",
    "CAP_SETGID",
    "CAP_SETUID",
    "CAP_SETFCAP",
    "CAP_SETPCAP",
    "CAP_NET_BIND_SERVICE",
    "CAP_SYS_CHROOT",
    "CAP_KILL",
    "CAP_AUDIT_WRITE",
];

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
    /// Commands run as root, with the capabilities a container's root has by default.
    pub root: bool,
    /// Host paths to cover where a grant would show them, and whether each is a directory.
    pub hidden: &'a [(PathBuf, bool)],
    /// An empty, read-only file to cover hidden files with.
    pub empty_file: Option<&'a Path>,
    /// CPU features the sandbox may use, from `runsc cpu-features`: the same on every node, so
    /// its checkpoint restores on any of them.
    pub cpu_features: Option<&'a str>,
    /// The display bundle to bind at `basera_api::display::MOUNT`, for an agent with a display.
    pub display: Option<&'a Path>,
    /// The network namespace to join, for an agent with a transparent link; else a new empty one.
    pub netns: Option<&'a str>,
    /// Mount the run directory read-write, only to restore a checkpoint that had it so.
    pub writable_run: bool,
    /// What its memory-backed mounts may hold.
    pub sizes: Sizes,
}

/// The bounds on the mounts held in an agent's memory. `None` mounts one as checkpoints from
/// before its bound had it, since a restore must match.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sizes {
    /// An unprivileged agent's `/tmp`; `None` leaves it unbounded.
    pub tmp: Option<u64>,
    /// `/dev/shm`; `None` is 64 MiB.
    pub shm: Option<u64>,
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
        root,
        hidden,
        empty_file,
        cpu_features,
        display,
        netns,
        writable_run,
        sizes,
    } = host;
    let shm = sizes
        .shm
        .map_or_else(|| "size=65536k".to_string(), |n| format!("size={n}"));
    let mut mounts = vec![
        json!({"destination": "/proc", "type": "proc", "source": "proc"}),
        json!({"destination": "/dev", "type": "tmpfs", "source": "tmpfs", "options": ["nosuid", "strictatime", "mode=755", "size=65536k"]}),
        json!({"destination": "/dev/pts", "type": "devpts", "source": "devpts", "options": ["nosuid", "noexec", "newinstance", "ptmxmode=0666", "mode=0620"]}),
        json!({"destination": "/dev/shm", "type": "tmpfs", "source": "shm", "options": ["nosuid", "noexec", "nodev", "mode=1777", shm]}),
        json!({"destination": "/sys", "type": "sysfs", "source": "sysfs", "options": ["nosuid", "noexec", "nodev", "ro"]}),
    ];
    // A root agent's /tmp is on its root disk, as on a machine: builds that unpack there
    // would otherwise fill its memory. Bound explicitly, since runsc mounts a tmpfs at an
    // empty /tmp the spec leaves out. Another agent's root is read-only, so /tmp is memory.
    if root {
        mounts.push(bind(
            "/tmp",
            &rootfs.join("tmp"),
            Access::READ | Access::WRITE | Access::EXECUTE,
        ));
    } else {
        let mut opts = vec!["nosuid".to_string(), "nodev".into(), "mode=1777".into()];
        // Its files are the agent's memory: past the bound a write fails, not the sandbox.
        if let Some(n) = sizes.tmp {
            opts.push(format!("size={n}"));
        }
        mounts.push(
            json!({"destination": "/tmp", "type": "tmpfs", "source": "tmpfs", "options": opts}),
        );
    }
    // Grants, shallowest first so a nested grant mounts over its parent.
    let mut grants: Vec<_> = effective.fs.iter().flatten().collect();
    grants.sort_by_key(|g| g.path.components().count());
    let mut bound: Vec<&Path> = Vec::new();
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
            bound.push(&g.path);
        }
    }
    // The daemon's own files under a bound host directory: an empty tmpfs over a directory, an
    // empty file over a file.
    for (h, is_dir) in hidden {
        let (Some(dest), true) = (h.to_str(), bound.iter().any(|b| h.starts_with(b))) else {
            continue;
        };
        // Inside a hidden directory it is already out of sight; a mount of its own would follow
        // links that change (a Secret's timestamped directory) and break restores.
        if hidden
            .iter()
            .any(|(d, dir)| *dir && d != h && h.starts_with(d))
        {
            continue;
        }
        if *is_dir {
            mounts.push(json!({"destination": dest, "type": "tmpfs", "source": "tmpfs", "options": ["ro", "nosuid", "nodev", "noexec", "size=4k", "mode=0755"]}));
        } else if let Some(empty) = empty_file {
            mounts.push(json!({"destination": dest, "type": "bind", "source": empty, "options": ["bind", "ro", "nosuid", "nodev", "noexec"]}));
        }
    }
    // Read-only: it is on the host's disk, outside the agent's disk limit.
    let run_opts: &[&str] = if writable_run {
        &["rbind", "nosuid", "nodev"]
    } else {
        &["rbind", "ro", "nosuid", "nodev"]
    };
    mounts.push(json!({"destination": wire::SANDBOX_RUN_DIR, "type": "bind", "source": run_dir, "options": run_opts}));
    // Read-only with exec allowed: the controller and X run from it as the agent's user.
    if let Some(dir) = display {
        mounts.push(json!({"destination": basera_api::display::MOUNT, "type": "bind", "source": dir, "options": ["rbind", "ro", "nosuid", "nodev"]}));
    }
    if let Some(sock) = egress_socket {
        mounts.push(json!({"destination": wire::EGRESS_SOCKET, "type": "bind", "source": sock, "options": ["bind"]}));
    }
    let caps: &[&str] = if root {
        ROOT_CAPS
    } else {
        &["CAP_SETUID", "CAP_SETGID", "CAP_KILL"]
    };
    // A linked agent resolves through its gateway, which answers only names its grants allow.
    if netns.is_some() {
        mounts.push(json!({"destination": "/etc/resolv.conf", "type": "bind",
            "source": run_dir.join("resolv.conf"), "options": ["ro", "rbind"]}));
    }
    let mut config = json!({
        "ociVersion": OCI_VERSION,
        "process": {
            "terminal": false,
            "user": {"uid": 0, "gid": 0},
            "args": [format!("{}/basera-exec", wire::SANDBOX_RUN_DIR), "--sandbox", format!("{}/init.json", wire::SANDBOX_RUN_DIR)],
            "env": ["PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"],
            "cwd": "/",
            "noNewPrivileges": true,
            // Only what pid 1 needs to start commands as the agent user, who has none, and to
            // signal them (a timeout, a kill); a root agent's commands get a container root's
            // defaults, so package managers work. A command that changes user loses these.
            "capabilities": {
                "bounding": caps,
                "effective": caps,
                "permitted": caps,
            },
        },
        "root": {"path": rootfs, "readonly": false},
        "hostname": hostname,
        "mounts": mounts,
        "linux": linux(cgroups_path, netns),
    });
    if let Some(f) = cpu_features {
        config["annotations"] = json!({"dev.gvisor.internal.cpufeatures": f});
    }
    config
}

/// The sandbox's namespaces, and its own cgroup when the daemon has one to give: runsc puts
/// the Sentry and gofer there, so the kernel enforces the agent's limits on all of it.
fn linux(cgroups_path: Option<&str>, netns: Option<&str>) -> Value {
    let network = match netns {
        Some(p) => json!({"type": "network", "path": p}),
        None => json!({"type": "network"}),
    };
    let mut l = json!({"namespaces": [{"type": "pid"}, network, {"type": "ipc"}, {"type": "uts"}, {"type": "mount"}]});
    if let Some(p) = cgroups_path {
        l["cgroupsPath"] = json!(p);
    }
    l
}

#[cfg(test)]
mod tests {
    use super::*;
    use basera_policy::Grant;

    /// The hidden-path tests use real directories under the checkout, which must not be under
    /// a path the sandbox provides itself (as when these tests run inside a Basera agent).
    fn provided_checkout() -> bool {
        let here = Path::new(env!("CARGO_MANIFEST_DIR"));
        let provided =
            here.starts_with("/workspace") || PROVIDED.iter().any(|p| here.starts_with(p));
        if provided {
            eprintln!(
                "SKIP: the checkout is under a path the sandbox provides: {}",
                here.display()
            );
        }
        provided
    }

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
                ..Default::default()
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

    /// A root agent's /tmp is on its own root disk, as on a machine; any other agent's is in
    /// memory, since its root is read-only.
    #[test]
    #[allow(clippy::unwrap_used)]
    fn only_a_root_agents_tmp_is_on_disk() {
        for root in [false, true] {
            let c = config(
                "a",
                Path::new("/r"),
                Path::new("/ws"),
                Path::new("/run-a"),
                None,
                &Layer::default(),
                Host {
                    root,
                    image_root: root,
                    ..Default::default()
                },
            );
            let tmp = find(&c, "/tmp").unwrap();
            if root {
                assert_eq!(tmp["type"], "bind");
                assert_eq!(tmp["source"], "/r/tmp", "the root's own /tmp");
            } else {
                assert_eq!(tmp["type"], "tmpfs");
            }
        }
    }

    /// pid 1 signals its commands (a timeout, `process_kill`), which run as another user: without
    /// CAP_KILL its kill(2) fails with EPERM and every signal is silently lost.
    #[test]
    #[allow(clippy::unwrap_used)]
    fn pid_1_can_signal_the_commands_it_starts() {
        for root in [false, true] {
            let c = config(
                "a",
                Path::new("/r"),
                Path::new("/ws"),
                Path::new("/run-a"),
                None,
                &Layer::default(),
                Host {
                    root,
                    ..Default::default()
                },
            );
            for set in ["bounding", "effective", "permitted"] {
                let caps = c["process"]["capabilities"][set].as_array().unwrap();
                assert!(
                    caps.iter().any(|v| v == "CAP_KILL"),
                    "root={root}, {set}: {caps:?}"
                );
            }
        }
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn dev_shm_is_sized_as_given_or_64_mib() {
        let shm = |shm| {
            let c = config(
                "a",
                Path::new("/r"),
                Path::new("/ws"),
                Path::new("/run-a"),
                None,
                &Layer::default(),
                Host {
                    sizes: Sizes {
                        shm,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            );
            find(&c, "/dev/shm").unwrap()["options"].clone()
        };
        assert!(
            shm(Some(256 << 20))
                .as_array()
                .unwrap()
                .contains(&json!("size=268435456"))
        );
        assert!(
            shm(None)
                .as_array()
                .unwrap()
                .contains(&json!("size=65536k")),
            "an older checkpoint's /dev/shm restores as it was"
        );
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn an_unprivileged_agents_tmp_is_bounded_when_given_a_size() {
        let tmp = |root, tmp: Option<u64>| {
            let c = config(
                "a",
                Path::new("/r"),
                Path::new("/ws"),
                Path::new("/run-a"),
                None,
                &Layer::default(),
                Host {
                    root,
                    sizes: Sizes {
                        tmp,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            );
            find(&c, "/tmp").unwrap().clone()
        };
        let bounded = tmp(false, Some(64 << 20));
        assert_eq!(bounded["type"], "tmpfs");
        assert!(
            bounded["options"]
                .as_array()
                .unwrap()
                .contains(&json!("size=67108864"))
        );
        let open = tmp(false, None);
        assert!(
            !open["options"]
                .as_array()
                .unwrap()
                .iter()
                .any(|o| o.as_str().unwrap().starts_with("size=")),
            "an older checkpoint's /tmp restores as it was"
        );
        assert_eq!(
            tmp(true, Some(64 << 20))["type"],
            "bind",
            "a root agent's /tmp is on its disk"
        );
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn the_run_directory_is_read_only_unless_a_restore_needs_it_writable() {
        let opts = |writable_run| {
            let c = config(
                "a",
                Path::new("/r"),
                Path::new("/ws"),
                Path::new("/run-a"),
                None,
                &Layer::default(),
                Host {
                    writable_run,
                    ..Default::default()
                },
            );
            let m = find(&c, wire::SANDBOX_RUN_DIR).unwrap().clone();
            assert_eq!(m["source"], "/run-a");
            m["options"].as_array().unwrap().clone()
        };
        let ro = opts(false);
        for want in ["ro", "nosuid", "nodev"] {
            assert!(ro.contains(&json!(want)), "{want}: {ro:?}");
        }
        let rw = opts(true);
        assert!(!rw.contains(&json!("ro")), "{rw:?}");
        assert!(
            rw.contains(&json!("nosuid")) && rw.contains(&json!("nodev")),
            "{rw:?}"
        );
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn only_an_agent_with_a_display_gets_the_bundle() {
        let spec = |display| {
            config(
                "a",
                Path::new("/r"),
                Path::new("/ws"),
                Path::new("/run-a"),
                None,
                &Layer::default(),
                Host {
                    display,
                    ..Default::default()
                },
            )
        };
        let mount = basera_api::display::MOUNT;
        assert!(find(&spec(None), mount).is_none());
        let c = spec(Some(Path::new("/usr/share/basera/display/ab12")));
        let m = find(&c, mount).unwrap();
        assert_eq!(m["source"], "/usr/share/basera/display/ab12");
        let opts: Vec<_> = m["options"].as_array().unwrap().iter().collect();
        for want in ["ro", "nosuid", "nodev"] {
            assert!(opts.contains(&&json!(want)), "{want}: {opts:?}");
        }
        assert!(!opts.contains(&&json!("noexec")), "X runs from it");
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn a_cpu_feature_baseline_is_passed_to_gvisor() {
        let spec = |host| {
            config(
                "a",
                Path::new("/r"),
                Path::new("/ws"),
                Path::new("/run-a"),
                None,
                &Layer::default(),
                host,
            )
        };
        let c = spec(Host {
            cpu_features: Some("sse4_2,avx2"),
            ..Default::default()
        });
        assert_eq!(
            c["annotations"]["dev.gvisor.internal.cpufeatures"],
            "sse4_2,avx2"
        );
        assert!(
            spec(Host::default()).get("annotations").is_none(),
            "no baseline: the spec is as it was"
        );
    }

    /// A file inside a hidden directory is already out of sight: no mount of its own, so the
    /// mounts don't change when a Kubernetes Secret's timestamped directory does, and a
    /// checkpoint restores after the pod restarts.
    #[test]
    #[allow(clippy::unwrap_used)]
    fn files_inside_a_hidden_directory_get_no_mount_of_their_own() {
        if provided_checkout() {
            return;
        }
        let root = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let conf = root.path().join("basera");
        std::fs::create_dir_all(conf.join("admin")).unwrap();
        let token = conf.join("admin/token");
        std::fs::write(&token, "s3cret").unwrap();
        let eff = Layer {
            fs: Some(vec![basera_policy::Grant {
                path: root.path().to_path_buf(),
                access: Access::READ,
            }]),
            net: None,
        };
        let hidden = vec![(conf.clone(), true), (token.clone(), false)];
        let c = config(
            "a",
            Path::new("/r"),
            Path::new("/ws"),
            Path::new("/run-a"),
            None,
            &eff,
            Host {
                hidden: &hidden,
                empty_file: Some(Path::new("/run-a/empty")),
                ..Default::default()
            },
        );
        assert_eq!(find(&c, conf.to_str().unwrap()).unwrap()["type"], "tmpfs");
        let inside: Vec<_> = c["mounts"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|m| m["destination"].as_str())
            .filter(|d| Path::new(d).starts_with(&conf) && Path::new(d) != conf)
            .collect();
        assert!(inside.is_empty(), "covered by the directory: {inside:?}");
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn hidden_paths_are_covered_inside_grants() {
        if provided_checkout() {
            return;
        }
        let secret_dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let secret_file = secret_dir.path().join("token");
        std::fs::write(&secret_file, "s3cret").unwrap();
        let eff = Layer {
            fs: Some(vec![basera_policy::Grant {
                path: secret_dir.path().to_path_buf(),
                access: Access::READ,
            }]),
            net: None,
        };
        let sub = secret_dir.path().join("pool");
        std::fs::create_dir(&sub).unwrap();
        let hidden = vec![
            (sub.clone(), true),
            (secret_file.clone(), false),
            ("/elsewhere/key".into(), false),
        ];
        let c = config(
            "a",
            Path::new("/r"),
            Path::new("/ws"),
            Path::new("/run-a"),
            None,
            &eff,
            Host {
                hidden: &hidden,
                empty_file: Some(Path::new("/run-a/empty")),
                ..Default::default()
            },
        );
        let at = |d: &Path| find(&c, d.to_str().unwrap()).cloned();
        let dir = at(&sub).expect("a hidden directory is covered");
        assert_eq!(dir["type"], "tmpfs");
        assert!(dir["options"].as_array().unwrap().contains(&"ro".into()));
        let file = at(&secret_file).expect("a hidden file is covered");
        assert_eq!(file["source"], "/run-a/empty");
        assert!(
            find(&c, "/elsewhere/key").is_none(),
            "nothing to cover outside the grants"
        );
        let order: Vec<_> = c["mounts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["destination"].as_str().unwrap().to_string())
            .collect();
        let pos = |p: &Path| order.iter().position(|d| d == p.to_str().unwrap());
        assert!(
            pos(secret_dir.path()) < pos(&sub),
            "covered after the grant is bound"
        );
    }
}
