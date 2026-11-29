# Architecture

This page describes what exists in the code today. The full design is in
[RFC-0001](rfcs/0001-core-model.md), and [PLAN.md](PLAN.md) says which milestone adds what.

## Crates (as of M0)

| Crate | Role |
|---|---|
| `basera-core` | Validated names (`TenantId`, `AgentName`), `Tier`, `Isolation`, `Checkpoint`, policy rule types. No I/O. |
| `basera-platform` | The driver traits (`Isolator`, `Snapshotter`, `NetPolicy`, `FsPolicy`), capability types, `HostReport`, and stubs for systems without a backend. |
| `basera-linux` | Linux host probes. The Light and gVisor drivers land here in M2 and M3. Everything is gated on `target_os = "linux"`. |
| `baserad` | Daemon: configuration, logging, `/healthz` and `/doctor` on a private Unix socket. |
| `basera-cli` | The `basera` binary: `basera doctor`. |

Dependencies point one way: binaries → `basera-linux` / `basera-platform` → `basera-core`. The core
never depends on an OS crate.

## Host probes

`basera doctor` and `GET /doctor` return the same `HostReport`. Each probe makes the real call and
reports what happened (ADR-011):

| Probe | How |
|---|---|
| landlock | `landlock_create_ruleset(NULL, 0, LANDLOCK_CREATE_RULESET_VERSION)`. `EOPNOTSUPP` means disabled at boot, `ENOSYS` means not built in. |
| seccomp | `seccomp(SECCOMP_GET_ACTION_AVAIL, 0, SECCOMP_RET_KILL_PROCESS)` |
| cgroup-v2 | Finds the cgroup2 mount in `/proc/self/mountinfo` and our own cgroup in `/proc/self/cgroup`, then checks whether that directory is writable (delegated) |
| user-namespaces, network-namespaces | `unshare()` in a forked child, so the probing process is never changed |
| runsc, runsc-checkpoint | `runsc --version`, `runsc help checkpoint` |
| kvm | Opens `/dev/kvm` read-write |
| ebpf | Reads `kernel.unprivileged_bpf_disabled`. Reported only; never required. |

## Configuration

Defaults, then `/etc/basera/basera.toml` (or `--config`), then `BASERA_*` variables. Unknown keys
are rejected, so a typo fails at startup instead of being ignored.

## Control socket

The daemon listens on a Unix socket with mode `0600`. Any directory it creates for the socket has
mode `0700`, which closes the window between `bind()` and `chmod()`. Sandboxes never see this
socket: the mount namespace keeps it out of their view (RFC-0001, Risks).
