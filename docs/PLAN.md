# Plan

Basera is a language-agnostic agent OS: any program in any language runs in an agent's sandbox,
and any agent framework can drive it over HTTP or MCP. The design is in
[RFC-0001](rfcs/0001-core-model.md); decisions and their reasons are in
[DECISIONS.md](DECISIONS.md). The latest release is 0.12.2.

| Milestone | Delivers | Status |
|---|---|---|
| M0 Skeleton | Workspace, configuration, host probes, `basera doctor`, CI on Linux, macOS and Windows | Done |
| M1 Store + API | SQLite resources and append-only journal, generic resource API with watch, `ResourceDefinition` | Done |
| M2 Light tier | `basera-exec` (namespaces, seccomp, three stacked Landlock rulesets), the Light runtime, the agent manager (start on demand, idle parking, scrub on delete), the 14 agent tools over HTTP, `basera up`, `exec`, `cp`, `python`, `ps`, `logs`, `kill`, and `basera mcp` | Done |
| M3 Safe internet | Egress gateway inside each agent's network namespace; per-tenant and per-agent host allowlists; every connection journalled; HTTP(S) proxy environment set for agents | Done |
| M4 Install anywhere | Release binaries for Linux x86_64 and aarch64, an install script, a container image for macOS and Windows hosts, a systemd unit, and an AppArmor profile | Done |
| M5 Performance and freezing | Zygote exec, group-commit journal, `basera bench`; idle agents frozen in place (memory kept) | Done |
| M6 gVisor tier | `gvisor` runtime: tenant boundary, policy as mounts, zygote in the sandbox, suspend by checkpoint and resume by restore (memory kept); checkpoints that survive runsc upgrades and pod restarts and move between nodes with a shared CPU baseline (ADR-053) | Done |
| M7 Multi-tenant | Done: bearer tokens, a TCP API with TLS, per-tenant quotas, encrypted snapshots and checkpoints ([RFC-0008](rfcs/0008-encrypted-snapshots.md), ADR-055); egress routes through an upstream proxy that is told the calling agent (ADR-093). Next: Cedar authorization for tenants and tool calls (cedar-for-agents, RFC-0002); agentgateway integration (MCP over HTTP, trusted endpoints) | In progress |
| M8a Kubernetes, one node | Helm chart: a StatefulSet with a volume, Light or gVisor, an admin token Secret, API and metrics Services, ServiceMonitor | Done |
| M7b Runtime hardening | Configurable journal durability; per-sandbox cgroups on gVisor; OCI images (BYOI) with a confined unpacker and offline cache; sandbox-death detection, `restartPolicy`, checkpoint on clean stop; release artifacts for both image variants and the Helm chart | Done |
| M7c Storage and extensions | Done: `SnapshotStore`, local and S3, with superseded snapshots deleted on record (ADR-038); snapshots for a single daemon, restored when an agent's files are gone and carrying each agent's record so `basera snapshots restore` rebuilds a lost database (env values sealed with `secret_key_file`, or left out), S3 listing, and a janitor for orphaned files and disk images, stale checkpoints, the image cache and snapshots without an agent (ADR-044). Next: lifecycle webhooks (`pre-start`, `post-checkpoint`, `pre-restore`) | In progress |
| M8b Kubernetes, many nodes | [RFC-0004](rfcs/0004-cluster-mode.md). Done: chunks, a stateless router, Postgres cluster store, leases, Helm `mode: cluster` (ADR-037); snapshots in object storage, waking agents on any chunk, a controller for lost chunks (ADR-038); pools and credential-free chunks (ADR-039); lifecycle events, the route feed and the gateway at routers (ADR-040); authenticator, admission and placement plugins (ADR-041); pool sizing with warm headroom, scalers and capacity metrics (ADR-042); scaled pools pack, scale-down releases sleeping agents, and placements wait briefly for room (ADR-043); per-agent activity and usage, an audit trail in CloudEvents with Standard Webhooks signing, and a command trace on Light (ADR-047); agents wait for a lost chunk instead of failing, move to their last backup after `moveAfter`, returning chunks keep newer copies as `rescued-*` snapshots, and running agents back up their changed files without pausing ([RFC-0009](rfcs/0009-lost-chunks.md), ADR-065); router and chunk restarts fail no call (ADR-066); unreferenced snapshots are swept (ADR-070). Next: a gVisor runtime trace; deduplicated backup uploads; timed checkpoints of running agents once runtimes can checkpoint without stopping | In progress |
| Interpreter results and contexts | [RFC-0006](rfcs/0006-interpreters.md): a cell's value and figures as MIME results, streamed output, `timeout_ms` and `envs` per call, contexts listed, restarted and deleted, contexts of an agent run concurrently | Done |
| Displays | [RFC-0010](rfcs/0010-display.md): `spec.display` gives a gVisor agent an X display from a read-only bundle, on any image; screenshots, mouse and keyboard over the API, the CLI and two more tools (16), a live view over VNC; kept across suspend, snapshots, forks and moves; warm slots boot with it (ADR-072) | Done |
| Interpreters | Persistent interpreters beyond Python: a `language` field on `interpreter_run` (node, bash built in) and interpreters of your own as an extension, `basera repl --lang` | Planned |
| Agent spec | Per-agent `env` (kept out of the journal and of tenants' reads), private registries (`RegistryCredential`, `imagePullSecret`, platform credentials), workspace `disk` sizes, and live resize, moving a cluster agent when its chunk lacks room (ADR-046) | Done |
| M8c Exec, attach and file transfer | Streamed exec and followed process logs, `attach` terminals over WebSocket with reattach, `files/raw` with `Range`, `Content-Range` and `HEAD` for resumable transfers; on the API and through routers. Platform protocols are adapters outside Basera, with runnable examples and a user guide (ADR-045, GUIDE.md). `stdin` for exec and background processes (at most 512 KiB, then end of input). Preview ports: an agent's servers by slug or path, the sandbox network kept closed (ADR-048). File watches as NDJSON, run inside the sandbox on gVisor (ADR-068). Pipe attach for binary stdio, TCP tunnels to any port, `basera exec -i` and `basera port-forward` (ADR-069). | Done |
| M9 Snapshots and fork | Done: named snapshots (files, and memory on gVisor) in the snapshot store with `spec.snapshots.keep`, rollback in place, fork from a snapshot onto any chunk with room, in a single daemon and in cluster mode (ADR-049); background processes carried across suspend, snapshot and fork on gVisor; a fork starts at once. Next: fork at a journal position (replay), journal blobs and their retention | In progress |
| Agents that install | Done: `root: true` on gVisor, a persistent overlay root carried by snapshots, moves and forks (ADR-051); `policy.net` presets (`pypi`, `npm`, `internet`, your own); the daemon's own files hidden from every sandbox (ADR-050); env values sealed in snapshots; `basera exec -it`; `status.image` | Done |
| Burst starts | Group commit for store writes (ADR-052); warm pools of started sandboxes per class (RFC-0005) that refill once a burst pauses; placement that counts each chunk's free slots, so a burst spreads across chunks; pools for root classes and disks, and for agents that repeat their class's values; slots boot at the lowest CPU priority until claimed | Done |
| Real workloads | `scripts/workloads.py` runs real workloads against a running Basera. Fixed from it: a sandbox out of memory no longer takes its chunk down and the call says so; builds fit in a sandbox's memory (a root agent's `/tmp` on disk, gVisor sees the limit); `localhost` in image sandboxes; a named agent user that `su` works for; errors that say what happened (`too_large`, `agent_suspended`, `outside_workspace`) | Done |
| Accelerators | [RFC-0007](rfcs/0007-accelerators.md). Done (E1, experimental): whole devices by class (`spec.resources.accelerators`) through per-vendor `Accelerator` drivers and CDI, NVIDIA on gVisor first; driver and runsc compatibility checked before a device is offered (`DriverAging`, `AcceleratorsUnavailable`, `basera doctor --accelerators`); placement by free devices per class and chunk model labels; a Helm GPU pool; GPU agents suspend with their files only. Next (E2): checkpoints stamped with driver and model, deprecated when nothing can restore them, upgraded to files-only, and GPU memory checkpoints once proven | In progress |
| M10 Replay | Replay a journal onto a fresh agent and report where results diverge | Planned |

Tier 0 (Wasm) was dropped (ADR-020): it runs only Python and Wasm modules, and Basera's point is
running anything.

## Crates

| Crate | Role |
|---|---|
| `basera-core` | Names, phases, tiers, isolation levels, policy rule types. No I/O. |
| `basera-api` | Wire types: the object envelope, built-in kinds, the tool catalogue, watch and journal events. |
| `basera-store` | SQLite resources and the append-only journal. |
| `basera-policy` | Policy layer validation and intersection, and the `basera-exec` request format. |
| `basera-platform` | Driver traits, capabilities, the shared Python interpreter protocol, host-report types. |
| `basera-linux` | Linux host probes, the Light runtime and the gVisor runtime. |
| `basera-image` | OCI image pull and unpack. |
| `basera-exec` | The policy helper binary. Synchronous, no network. |
| `basera-server` | The resource API, the agent manager, the tool endpoints, the gateway listener and the chunk side of cluster mode. |
| `basera-cluster` | The Postgres cluster store and chunk leases. |
| `basera-router` | The cluster router: placement, forwarding, the controller, plugins and the pool scaler. |
| `basera-snapshot` | Snapshot stores (local, S3) and the snapshot tar format. |
| `baserad` | The daemon: configuration, bootstrap defaults, the private socket. |
| `basera-cli` | The `basera` binary, including `up`, `mcp`, `bench` and `router`. |
