# Performance

Every number here comes from `basera bench`. It drives a running daemon through the same HTTP API,
policy checks and journal every client uses, so it measures what a caller actually waits for, not
an inner loop. Run it on your own host:

```sh
basera up &                 # or the systemd service
basera bench                # add --json for machine-readable output
```

It creates and deletes `bench-*` agents. Pass `--density N` to start more agents at once,
`--concurrency N` for more parallel callers, and `--runtime gvisor` for the gVisor tier. With a
snapshot store configured (`[snapshots]`) it also measures named snapshots, rollback and fork.
Its classes keep no warm pool, so `cold_start` is a boot, not a claim (ADR-056).

Runtime-level numbers come from the Linux tests, which print `MEASURE` lines:
`crates/basera-exec/tests/light.rs`, `light_cgroup.rs` and `gvisor.rs`, run with
`scripts/linux-test.sh`.

## Results

Release build, daemon as an unprivileged user, every journal entry durable before the call
answers (`journal_sync = "always"`), no cgroup limits.

| Host | |
|---|---|
| **x86_64** | GitHub Actions `ubuntu-24.04` runner, 4 vCPUs, kernel 7.0 (CI's `bench` job, on every pull request) |
| **arm64** | Docker Desktop Linux VM on an Apple M4 Pro, 12 CPUs, kernel 7.0 |

### Latency (milliseconds)

| Operation | What it includes | x86_64 p50 | x86_64 p99 | arm64 p50 | arm64 p99 |
|---|---|---|---|---|---|
| `cold_start` | New agent: create the sandbox (namespaces, root, policy), run `true` | 4.40 | 4.85 | 7.04 | 9.35 |
| `exec` | Run `true` on a running agent | 1.49 | 1.92 | 1.92 | 2.65 |
| `fs_write` | Write 4 KiB, journalled | 0.65 | 0.95 | 1.15 | 2.21 |
| `fs_read` | Read 4 KiB | 0.51 | 0.71 | 0.89 | 1.46 |
| `interpreter_first` | First Python cell: starts `python3` | 19.96 | | 18.93 | |
| `interpreter` | Python cell on a warm interpreter | 0.60 | 0.88 | 0.90 | 1.79 |
| `resume` | Suspended agent: new sandbox, first command, workspace intact | 4.93 | 5.53 | 7.91 | 9.98 |
| thaw (runtime) | Frozen agent back to running, processes and memory intact (`MEASURE` from `light_cgroup.rs`, `light.rs`) | | | 0.046 (cgroup), 0.15 (signals) | |
| `snapshot` | Named snapshot of a running agent, until it answers again (needs `[snapshots]`) | | | 3.36 | 4.62 |
| `rollback` | Roll a running agent back to a snapshot, first command | | | 7.53 | 16.05 |
| `fork` | New agent from a snapshot, first command | | | 7.64 | 8.68 |
| `fork_running` | New agent from a running one as it is now (Basera snapshots it first), first command | | | 11.79 | 17.84 |
| `snapshot_delete` | Delete a named snapshot | | | 1.05 | 1.92 |

`snapshot`, `rollback` and `fork` run when the daemon has a snapshot store (here a local one);
otherwise bench skips them and says so. CI's x86_64 numbers for them come from its next bench
run.

### Throughput and density

| | x86_64 (4 vCPU) | arm64 (12 CPU) |
|---|---|---|
| `exec` calls/s, 32 callers over 16 agents | 3,353 | 3,025 (4,089 with 64 callers) |
| `fs_read` calls/s, 32 callers | 11,063 | 9,045 (12,691 with 64 callers) |
| Sandboxes started per second (200 agents, 32 at a time) | 554 | 324 |
| Memory per idle agent (PSS of pid 1 and the egress relay) | 275 KiB | 247 KiB |
| 1,000 agents running at once | not measured | started in 5.6 s, 238 KiB each |
| Daemon RSS after the run | 29 MiB | 38 MiB |

### Where the time goes

An `exec` on a running agent is about 1 ms inside the runtime. The rest is the HTTP request, the
agent lookup, and two durable journal entries (`tool_call` before, `tool_result` after).

```mermaid
flowchart LR
    C["client"]:::star -->|"HTTP on the socket"| A["API<br/>policy checks"]:::cp
    A --> J1[("tool_call<br/>group commit")]:::store
    J1 --> Z["pid 1 forks<br/>prepared seccomp + Landlock"]:::dp
    Z --> P["execve true"]:::dp
    P --> J2[("tool_result<br/>group commit")]:::store
    J2 --> C

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

## How it got here

The first design measured 3.8 ms per `exec`, and throughput stopped at about 580 calls/s however
many callers there were. ADR-025 records the investigation. In short:

| Change | Effect |
|---|---|
| The agent's pid 1 forks commands itself (a zygote), with seccomp and Landlock prepared once | The daemon no longer forks per command (address-space lock contention), and per-command helper startup, six `setns` calls and ruleset rebuilds are gone. Runtime exec went from 3.1 ms to 1.0 ms. |
| Group commit for agent journal entries | Concurrent calls share one transaction and one fsync. Each caller still waits for its own entry to be durable. |
| Read-only connection pool | Reads no longer queue behind a writer's fsync |
| Running-agent fast path | No database read on calls to a running agent |

| Same arm64 host | Before | After |
|---|---|---|
| `exec` p50 | 3.79 ms | 1.92 ms |
| `exec` calls/s, 32 callers | 554 | 3,025 to 3,636 |
| `fs_read` calls/s, 32 callers | 1,784 | 9,045 to 9,394 |
| Sandboxes per second | 196 | 324 to 345 |

## Compared with Agent Substrate

[Agent Substrate](https://github.com/agent-substrate/substrate) runs agents on Kubernetes 1.36 or
later, suspending idle ones to object storage and resuming them onto a pool of warm gVisor or Cloud
Hypervisor workers, many per worker. Its published figures:

| Agent Substrate (published) | Source |
|---|---|
| Resumes "in less than 500ms", "more than 500 activations per second" | [Substrate README](https://github.com/agent-substrate/substrate#what-is-agent-substrate) |
| 90% of sandbox allocations within 200 ms, 300 sandboxes/s per cluster | [GKE launch blog](https://cloud.google.com/blog/products/containers-kubernetes/bringing-you-agent-sandbox-on-gke-and-agent-substrate) (Agent Sandbox on GKE) |
| Kernel limits from about 800 concurrent sandboxes per node | [GKE docs](https://docs.cloud.google.com/kubernetes-engine/ai-ml/about-agent-substrate) |

These are different things, so this is not a like-for-like race.

| | Basera Light (measured) | Agent Substrate (published) |
|---|---|---|
| New sandbox | 4.4 ms p50 (x86), 7.0 ms (arm64) | 200 ms p90 allocation from a warm pool |
| Wake a parked agent | 4.9 ms p50 (x86): files kept, processes and memory not | under 500 ms: files and memory restored from a snapshot |
| Creation rate | 554/s on one 4-vCPU node | 300/s per cluster (GKE blog); over 500 activations/s (README) |
| Agents per node | 1,000 measured at about 240 KiB each, no limit hit | about 800 before kernel limits |
| Isolation | Namespaces, seccomp and Landlock on the host kernel. **Single tenant.** | gVisor or microVM. **Multi-tenant boundary.** |
| Scope | One host, no Kubernetes | Kubernetes cluster, scheduler, storage |

**What the comparison supports.**
- For a single trusted owner on one machine, Basera starts and wakes agents about 45 to 100 times
  faster than Agent Substrate's published allocation and resume figures.
- It runs more agents per node, at a fraction of the memory.

**What it doesn't support.**
- Basera Light doesn't restore process memory after a suspend. Within `suspendAfter` (default
  1h) an idle agent is frozen, not suspended, and thaws with its memory (ADR-026); after that, a
  woken agent has its files but restarts its processes.
- It isn't a boundary between tenants. Basera's gVisor tier (M6, below) is the like-for-like
  comparison: 36 ms to a new agent, 36 ms to restore one with its memory.
- These are Basera's measurements next to Agent Substrate's published claims. Neither was run on
  the other's hardware.

## The gVisor tier

`basera bench --runtime gvisor`, root daemon, same arm64 VM:

| Operation | gVisor p50 | Light p50 |
|---|---|---|
| `cold_start` | 35.7 ms | 7.0 ms |
| `exec` | 3.9 ms | 2.0 ms |
| `fs_read` / `fs_write` | 0.89 / 1.09 ms | 0.88 / 1.16 ms |
| `interpreter` (warm) | 1.12 ms | 0.85 ms |
| `thaw` (after idle) | 8.4 ms (`runsc resume`) | about 4 ms |
| `resume` from suspend | **36.4 ms, processes and memory restored from a checkpoint** | 7.7 ms, new sandbox, files only |
| `exec` throughput, 16 callers | 975 calls/s | 3,000+ calls/s |
| Memory per idle agent | about 21 MiB (Sentry and gofer) | about 250 KiB |

At the runtime level (`MEASURE` from `gvisor.rs`), checkpoint and restore take 33 and 38 ms with
25 MB of interpreter state. Restoring 200 MiB of incompressible memory took 77 ms in
[RFC-0003](rfcs/0003-gvisor-tier.md)'s experiment.

Against Agent Substrate's published resume in "less than 500ms" (no percentile given), Basera's
gVisor tier restores a suspended agent with its memory in about 36 ms p50, from local disk. The two still differ in scope: one host here, a
Kubernetes cluster there.

## On Kubernetes

The Helm chart on kind (Kubernetes 1.35, a single node on the same arm64 VM), with `basera bench`
run inside the pod. The install time is `scripts/k8s-smoke.sh`'s `MEASURE` line, which CI's
`kubernetes` job prints for both runtimes:

| | Light | gVisor |
|---|---|---|
| `helm install` to the first command's output | **5.3 s** | **4.2 s** |
| `cold_start` p50 | 6.0 ms | 36.8 ms |
| `exec` p50 / p99 | 2.05 / 3.17 ms | 3.83 / 5.60 ms |
| `thaw` p50 | 4.2 ms | 9.2 ms |
| `resume` p50 | 6.8 ms (files only) | 39.3 ms (memory restored) |
| `exec` throughput, 32 callers | 3,632 calls/s | 956 calls/s |
| 100 agents started concurrently | 0.22 s (458/s) | 0.86 s (116/s) |
| Memory per idle agent | 263 KiB | 10.5 MiB |

Running in a pod costs nothing measurable: every row is within run-to-run noise of the host
numbers above. The install time assumes the image is already on the node, so add its pull time
(about 240 MB compressed) on a fresh node.

## On a 32-core x86 server

`basera bench --runtime gvisor` in the Helm chart's pod on a 32-core x86 server (kernel 6.8, local
NVMe), with per-sandbox cgroups (1 CPU, 2 GiB, 4096 pids; bench's own class sets no
`resources`, so give the `bench` class these to reproduce it) and `journal_sync = "interval"`:

| Operation | p50 |
|---|---|
| New sandbox, first command | 33 ms |
| `exec` on a running sandbox | 2.8 ms |
| `fs_read` / `fs_write` 4 KiB | 0.06 ms |
| Warm interpreter call | 0.1 ms (no fsync per call with `interval`) |
| Resume a suspended sandbox, memory restored | 59 ms |
| Throughput | 2,212 `exec`/s, 14,722 `fs_read`/s |
| 100 sandboxes started concurrently | 0.33 s |
| Memory per idle sandbox | 17 MiB |

**From an OCI image.** Timed by hand, not by a script in the repo, so treat it as indicative: an
agent's first command on an image never pulled (pull and unpack), then on the cached image:

| Image (compressed) | First use | Cached |
|---|---|---|
| python:3.12-slim (43 MB) | 3.3 s | 0.04 s |
| python:3.12 (412 MB) | 8.0 s | 0.04 s |
| node:20-bookworm (398 MB) | 8.5 s | 0.04 s |
| tensorflow:2.17.0 (561 MB) | 23.3 s (9.8 s in an earlier run) | 0.04 s |

A first pull is dominated by registry bandwidth. A cached image starts as fast as no image, and
without contacting the registry.

`journal_sync = "always"` adds two fsyncs per call; on this server's NVMe, 10 ms (ADR-032).

## Cluster mode

What the router costs on a tool call, measured by `scripts/cluster-e2e.sh`. The setup is
Postgres, two chunks and a router in Docker on one arm64 machine (Apple M4 Pro, Docker Desktop).
`scripts/cluster-bench.py` runs 500 sequential `exec true` calls on one agent from inside the
network, once through the router and once straight to the agent's chunk, over keep-alive
connections.

| Path | p50 | p95 | p99 |
|---|---|---|---|
| Through the router | 0.71 ms | 0.86 ms | 1.11 ms |
| Straight to the chunk | 0.65 ms | 0.75 ms | 0.83 ms |
| **Router adds** | **+0.06 ms** | **+0.12 ms** | |

Waking an agent on another chunk after its own chunk was lost took **77 ms** from the call to
its answer: the compare-and-set that claims it, creating it on the new chunk, downloading and
unpacking its snapshot from S3-compatible storage (a small Light-tier workspace), resuming it,
and running the call: under 100 ms for a small workspace. A larger snapshot takes longer to
download and unpack.

A tool call through the router is a token check and a route lookup in memory, then one forwarded
request: no Postgres access. Create, suspend, resume and delete each add one Postgres
transaction. The CI `cluster` job reruns this on every pull request.

## Frozen versus suspended

Idle agents are frozen first (ADR-026). The thaw itself costs 0.05 ms. Over the API, a call to a
frozen agent costs what any call costs after the same idle pause. On Docker Desktop's VM, the
first call after 2 s idle takes 5 to 7 ms whether or not the agent was frozen, against 1.6 ms back
to back: the host, not Basera. `basera bench` reports this as `thaw`, measured after the freeze's
idle wait.

## Caveats

- **arm64 runs inside Docker Desktop's VM**, so they include virtualised I/O. The x86 runner is a
  shared cloud VM, and its numbers vary between runs by roughly 10 to 20%.
- **`interpreter_first` is one sample per run.** It is dominated by `python3` start-up.
- **Memory is PSS** of each agent's pid 1 and relay (on gVisor, its Sentry and gofer) while idle.
  It excludes the agent's own programs, which cost what they cost anywhere.
- **Resource limits were off** except in the 32-core section. With a delegated cgroup, creating
  an agent also creates its cgroup leaf, which adds a little to `cold_start`.
- **Durability is not traded away.** Every `tool_call` is durable before the tool runs, the
  default `journal_sync = "always"` (ADR-032); on Linux commits share fsyncs (ADR-052). The 32-core server section uses `interval`, which
  answers first and may lose up to one window on a crash.
