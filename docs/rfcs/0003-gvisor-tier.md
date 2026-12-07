# RFC-0003: The gVisor tier

| | |
|---|---|
| Status | Implemented in 0.1.0 (ADR-027). Since then: checkpoints are stamped with the runsc and spec that wrote them, restore after an upgrade under the previous runsc kept beside the new one, move between nodes that share a CPU feature baseline (ADR-053), and leave the node encrypted (RFC-0008); this answers open question 3 and the note on encrypting checkpoint images |
| Builds on | RFC-0001 (drivers, phases), ADR-025 (zygote), ADR-026 (freeze) |
| Milestone | M6 |

## Summary

A second runtime, `gvisor`, runs each agent in a gVisor sandbox: a user-space kernel (the
Sentry) between the agent and the host. It adds two things the Light tier can't give:

1. **A tenant boundary.** Agents of different tenants can share a host, because a sandbox escape
   needs a gVisor bug and then a host-kernel bug. This is the runtime M7's multi-tenancy runs on.
2. **Suspend that keeps memory.** A suspended agent is checkpointed to disk. Resuming restores its
   processes and memory, even after a daemon restart, in tens of milliseconds.

It reuses Basera's design: the same tools, phases, journal and egress gateway, and the same zygote
idea for fast commands.

## Measurements that shaped it

`runsc` release-20261123.2, Docker Desktop arm64 VM, root. The PoC script is in the RFC's
pull request.

| Operation | Result |
|---|---|
| Start a sandbox (`runsc run`, detached) | 36 ms |
| `runsc exec` per command | 13 to 19 ms (a new Go process each time) |
| pause / resume | 12 / 14 ms |
| Checkpoint, 50 MiB of random memory | 53 ms, 54 MB image |
| Restore, 50 MiB | 41 ms, memory intact (a counter continued where it stopped) |
| Checkpoint / restore, 200 MiB | 152 ms, 204 MB / 77 ms |
| Restore without root (`--rootless`) | Refused: "rootless mode not supported with restore" |
| Host Unix socket from inside (`--host-uds=open`) | Works |
| Landlock inside the sandbox | Not implemented by gVisor (ABI -1) |
| seccomp inside the sandbox | Implemented |

## Design

```mermaid
flowchart LR
    D["baserad<br/>as root"]:::cp -->|"runsc run · pause · checkpoint · restore"| S["gVisor Sentry<br/>user-space kernel"]:::star
    subgraph sandbox["gVisor sandbox (network=none)"]
        Z["basera-exec zygote<br/>pid 1 in the sandbox"]:::dp
        R["egress relay<br/>127.0.0.1:3128"]:::dp
        P["agent programs"]:::dp
    end
    S --- sandbox
    D <-->|"host Unix socket<br/>framed Spawn · Output · Exited"| Z
    Z -->|"fork + exec"| P
    R -->|"host Unix socket"| GW["egress gateway"]:::cp

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

| Concern | Light tier | gVisor tier |
|---|---|---|
| Boundary | Namespaces, seccomp and Landlock on the host kernel | gVisor's Sentry, with the same namespaces around it |
| Who can run it | Any user | root (checkpoint and restore require it) |
| Commands | pid 1 forks them; stdio passed as descriptors | pid 1 forks them; stdio **framed** over the socket, since descriptors can't cross gVisor's host-socket bridge |
| File policy | Three Landlock rulesets | **Mounts**: only paths the effective policy grants exist; read-only grants are `ro`, grants without execute are `noexec`, write grants are `rw` |
| Network | Private netns, relay to the gateway | `--network=none`, relay to the gateway over a host socket |
| Freeze | cgroup freezer, 0.05 ms | `runsc pause`/`resume`, about 13 ms each |
| Suspend | Stop; files kept | **Checkpoint**: files, processes and memory kept on disk |
| Resume | New sandbox, about 5 ms | **Restore**, 41 to 77 ms for 50 to 200 MiB |

**File policy as mounts.** Landlock isn't available inside gVisor, so the three layers are
intersected first (`basera_policy::effective`), and the result becomes the sandbox's mount table.
A path the policy doesn't grant isn't there at all. That's stricter than Landlock's "present but
refused", and still fails closed. Execute is enforced with `noexec`.

**Checkpoint images** go in `state_dir/checkpoints/<tenant>/<uid>`, owned by root with mode 0700.
Encrypting them per tenant is M7 (RFC-0001's encrypted snapshots).

**The zygote** is `basera-exec` in a new `sandbox` mode. It skips namespace and root setup (gVisor
provides both) and Landlock (unsupported). It keeps seccomp, which gVisor enforces for sandboxed
programs. It connects to the daemon's per-agent socket and multiplexes each command's stdout and
stderr as frames.

## Driver interface changes

| Change | Why |
|---|---|
| `Isolator::checkpoint(worker, dir)` and `Isolator::restore(agent, workspace, spec, dir)`, with defaults returning `Unsupported` | Suspend and resume that keep memory. `capabilities().checkpoint = Checkpoint::Memory` advertises them. |
| The manager suspends with `checkpoint` and resumes with `restore` when the runtime advertises `Memory`, falling back to stop and create | Light keeps today's behaviour |
| `RuntimeCapabilities.isolation = TenantBoundary` for gvisor | Lifts the single-tenant guard for agents on this runtime |

## Alternatives considered

| Alternative | Why not |
|---|---|
| `runsc exec` per command | 13 to 19 ms per call against about 1 ms with the zygote |
| Rootless gVisor | Checkpoint and restore refuse to run rootless, which is half of the reason for the tier |
| CRIU for the Light tier | Needs `CAP_CHECKPOINT_RESTORE` too, is fragile with nested user namespaces, and adds no tenant boundary |
| Firecracker or Cloud Hypervisor microVMs | A stronger boundary, but they need KVM (absent on many cloud VMs and in CI), boot slower, and cost more memory per agent. They stay a later driver behind the same trait. |

## Open questions

1. The Sentry costs memory per sandbox. It sets how many gVisor agents fit per host. *Measured:*
   about 21 MiB on arm64 and 10.5–17 MiB elsewhere (PERFORMANCE.md).
2. Checkpoint images are as large as the agent's memory. Should old ones be compressed or
   evicted, and when?
3. Restore needs a matching `runsc` version. Upgrades must drain or re-create checkpoints.
