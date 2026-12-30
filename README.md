<p align="center">
  <img src="docs/assets/hero.svg" width="100%" alt="Basera, with Bas the mascot bird waving from its sandbox: sandboxes for AI agents that start, sleep and wake in milliseconds. Sandbox cubes appear in 4 ms, run, freeze when idle and wake in 0.05 ms; about 275 KiB per idle agent, 36 ms for a gVisor agent.">
</p>

<p align="center">
  <a href="https://github.com/mayur-tolexo/basera/actions/workflows/ci.yml"><img src="https://github.com/mayur-tolexo/basera/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache-2.0"></a>
</p>

An AI agent needs somewhere to run code: install packages, write files, start a server, keep a
Python session going. Basera gives every agent its own isolated sandbox with a persistent
`/workspace`. Sandboxes are cheap: they start when there is work, freeze when idle, and wake on
the next call with their files (and, on gVisor, their memory) intact. Everything an agent does is
recorded.

*Basera* (बसेरा) is where birds roost for the night and leave in the morning.

> **Status: early development.** Works today on Linux, in Docker (macOS and Windows), and on
> Kubernetes with the Helm chart. The API (`basera.dev/v1alpha1`) may still change.

## Try it in a minute

**macOS, Windows or Linux with Docker:**

```sh
docker run -d --name basera \
  --security-opt seccomp=unconfined --security-opt apparmor=unconfined --security-opt systempaths=unconfined \
  -v basera:/home/basera/.basera ghcr.io/mayur-tolexo/basera
alias basera='docker exec -i basera basera'
```

**Linux without Docker** (kernel 5.13 or newer, no root needed):

```sh
curl -fsSL https://raw.githubusercontent.com/mayur-tolexo/basera/main/scripts/install.sh | sh
```

The installer starts Basera as a systemd user service. Where it can't (no systemd, or a
container), it says so; then run `basera up &` before the commands below. To upgrade or remove
Basera later, installed any of these ways, see
[Upgrade and uninstall](docs/INSTALL.md#upgrade-and-uninstall).

Then feel it:

```sh
basera exec demo -- python3 -c 'print("hello from a sandbox")'   # creates agent "demo" on first use
basera exec demo -- node -e 'console.log(6 * 7)'                 # any program the sandbox has
basera python demo -c 'x = 41'
basera python demo -c 'x + 1'                                    # 42: the interpreter keeps state
basera start demo -- python3 -m http.server 8000                 # a background process
basera ls                                                        # your agents and their phases
basera suspend demo && basera resume demo                        # files kept, back in milliseconds
basera events demo                                               # everything it did, recorded
```

`basera run demo script.py` copies a local script in and runs it (`.py`, `.js`, `.sh`, `.c`, ...;
with the Docker alias the file must be inside the container). `basera --help` lists every command
by group, and `basera <command> --help` shows examples.

Give Claude Code (or any MCP client) a sandbox of its own:

```sh
claude mcp add basera -- docker exec -i basera basera mcp --agent my-project   # Docker
claude mcp add basera -- basera mcp --agent my-project                          # Linux install
```

Leave `demo` alone for a minute and it freezes; call it again and it thaws in 0.05 ms (the runtime
step; the call costs what any call does), processes and memory exactly as they were. After an
hour it suspends and frees its memory; the next call starts it again on the same files.

<p align="center">
  <img src="docs/assets/bas-awake.svg" width="150" alt="Bas, the Basera bird, awake and waving from its sandbox">
  <img src="docs/assets/bas-asleep.svg" width="150" alt="Bas asleep in its sandbox in a nightcap">
  <img src="docs/assets/bas-waking.svg" width="150" alt="Bas waking up in 0.05 ms">
  <br><sub>Meet <b>Bas</b>: busy, asleep when idle, awake again in 0.05 ms.</sub>
</p>

## How it works

```mermaid
flowchart LR
    C["basera CLI · MCP client<br/>your code over HTTP"]:::cp --> D["Basera daemon<br/>resource API · agent manager"]:::cp
    D --> S1["agent demo<br/>Light sandbox<br/>/workspace"]:::dp
    D --> S2["agent researcher<br/>gVisor sandbox<br/>/workspace"]:::dp
    D --> J[("resources and journal<br/>SQLite")]:::store
    D -.->|"suspend copies<br/>snapshots · forks"| SN[("snapshot store<br/>directory or S3")]:::store
    S2 -->|"proxy or its own link<br/>the only way out"| GW["egress gateway<br/>allowlist · no internal addresses"]:::cp
    GW --> NET(("allowed hosts")):::star

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

- **An agent is a record**, not a process: its spec, policy, workspace and journal. A sandbox
  exists only while the agent has work; the record outlives it.
- **A tool call** is one HTTP request: authenticated, checked against the agent's policy, run in
  its sandbox (started or woken first if needed) and journalled.
- **Suspending** keeps the files and, on gVisor, the memory and background processes, which
  come back with their ids on the next call. With a snapshot store, that copy outlives the host.

[ARCHITECTURE.md](docs/ARCHITECTURE.md) has a diagram for every subsystem.

## On Kubernetes

<p align="center">
  <img src="docs/assets/how-it-works.svg" width="100%" alt="Calls flow from apps through stateless routers to pools of chunks; each chunk is one pod holding many agents that run, sleep and wake in milliseconds">
</p>

- **Many agents per pod.** Kubernetes schedules a few *chunks* (Basera daemons of a fixed size).
  Basera packs agents inside them, so creating or waking an agent never waits for a pod.
- **Routers in front.** Stateless, any number of them, under 0.1 ms added per call at p50. They
  place new agents, wake sleeping ones and forward calls. Tool calls never touch the database.
- **Pools keep tenants apart.** A pool can be shared or dedicated to one tenant, in its own
  namespace. Chunks hold only their pool's secret: no database or storage credentials.
- **Nothing is lost with a chunk.** With snapshots configured (`cluster.snapshots`), suspended
  agents are kept in object storage and running ones back up their files; if a chunk dies, its
  sleeping agents wake on another one at the next call, in under 100 ms, and the rest wait for
  it before waking from their backup.
- **Restarts fail no call.** Restart a router or a chunk and calls wait, then go through. CI does
  this under load and counts zero failures.
- **Partitions lose no agents.** A chunk cut off from the routers keeps its agents running. If it
  stays away past `moveAfter` (15 min), agents with a backup wake on another chunk, and its newer
  copies are kept as snapshots when it returns.
- **Warm headroom.** With pool scaling on (`scaling.enabled`), each pool keeps spare empty
  chunks, so new agents land on a warm one, and empty chunks are given back. Inside a chunk, a
  class's `warmPool` keeps sandboxes booted (root and disk agents too), so a create claims one.

Try the whole thing:

```sh
helm install basera oci://ghcr.io/mayur-tolexo/charts/basera \
  --set mode=cluster --set postgres.bundled=true      # routers, Postgres and a shared pool
```

The bundled Postgres needs a storage class: the cluster's default, or `postgres.storageClassName`.

A single daemon is the default (`helm install basera oci://ghcr.io/mayur-tolexo/charts/basera`).
Dedicated pools, S3 snapshots and scaling are in [INSTALL.md](docs/INSTALL.md#kubernetes); the
design is [RFC-0004](docs/rfcs/0004-cluster-mode.md). On one machine,
`scripts/cluster-e2e.sh` runs a full cluster in Docker Compose.

## Plug it in anywhere

<p align="center">
  <img src="docs/assets/adapters.svg" width="100%" alt="Basera in the middle, with adapters for identity, admission, placement, events, edges, scaling, snapshots and sandboxes, and tools and custom kinds">
</p>

Every seam has built-in implementations and a plain HTTP way to bring your own. Nothing pluggable
runs on a tool call except authentication, which is cached.

| Bring your own | How |
|---|---|
| **Identity** | Basera tokens, OIDC/JWT from your IdP, or a verify webhook (`--plugins`) |
| **Quotas, billing, policy** | Cluster-wide quotas built in; an admission webhook approves creates and starts |
| **Placement** | `spread` or `pack`, and `placement.selector` to pick chunks by label |
| **Events** | Signed webhooks get every lifecycle change, in order, at least once; or watch the stream |
| **Edge or gateway** | The route feed lets Envoy or any proxy call chunks directly; routers speak the gateway tool protocol |
| **Scaling** | The Kubernetes scaler, a scale webhook for any orchestrator, or KEDA/HPA on the metrics |
| **Snapshots** | S3-compatible storage or a local directory |
| **Sandboxes** | Light (namespaces, Landlock, seccomp) or gVisor; the `Isolator` trait for more |
| **Accelerators** | Experimental: whole NVIDIA GPUs for gVisor agents (`resources.accelerators`), placed by free devices and model; the `Accelerator` trait for other vendors |
| **Your own kinds** | A `ResourceDefinition` gets validation, storage, a journal and watch; a controller in any language does the work |

The [extension catalogue](docs/EXTENDING.md#extension-points) walks through each one, with runnable examples.

## Call it from anything

Each tool is one HTTP call. No SDK needed:

```sh
curl -H "Authorization: Bearer $BASERA_TOKEN" \
  -X POST $BASERA_URL/apis/basera.dev/v1alpha1/agents/demo/tools/exec \
  -d '{"program": "node", "args": ["-e", "console.log(6 * 7)"]}'
# {"exit_code":0,"stderr":"","stdout":"42\n","truncated":false}
```

Every agent has 14 tools: `exec`, `fs_read`, `fs_write`, `fs_list`, `fs_stat`, `fs_exists`,
`fs_remove`, `fs_move`, `process_start`, `process_get`, `process_list`, `process_logs`,
`process_kill` and `interpreter_run`. Where a snapshot store is set up, `snapshot_save`,
`snapshot_rollback` and `snapshot_list` let an agent undo its own steps. An agent with a display
(`spec.display`, on gVisor) also has `display_screenshot` and `display_act`, which see and
drive its screen. [examples/](examples) has dependency-free Python and Node
clients.

For long-lived work, an agent also offers streams:

- `exec` streams a command's output as it runs.
- `attach` opens a terminal.
- `attach?pty=false` carries a program's binary stdin and stdout, which scp and rsync need.
- `ports/{port}/connect` tunnels TCP to any port in the agent (`basera port-forward`).
- `files/watch` streams changes to the agent's files.

See [working with a running agent](docs/GUIDE.md#working-with-a-running-agent).

## Safe by default

| Tier | Boundary | Use it for |
|---|---|---|
| **Light** | Namespaces, Landlock, seccomp, cgroups v2 on the host kernel, no root | Your own agents, one trusted owner |
| **gVisor** | A user-space kernel (`runsc`); suspend keeps processes and memory | Untrusted code, many tenants |
| microVM | Firecracker / Cloud Hypervisor | Planned |

- **Files:** only `/workspace` and a scratch `/tmp` are writable; the rest of the host doesn't
  exist inside. On gVisor, `root: true` gives an agent a root filesystem of its own instead, so
  it can `apt-get install` and keep what it installs across sleeps, moves, snapshots and forks
  ([guide](docs/GUIDE.md#let-agents-install-packages)).
- **Network:** none until a policy allows a host (`{preset: pypi}`, `internet`, or your own); then
  only through an egress gateway that refuses internal addresses such as cloud metadata. Proxy
  clients get out by default; with `egress: transparent` on a gVisor class, any TCP or UDP client
  and `ping` do too ([guide](docs/GUIDE.md#let-agents-install-packages)). Routed hosts can leave
  through an upstream proxy that is told which agent is calling
  ([guide](docs/GUIDE.md#send-traffic-through-an-upstream-proxy)).
- **Limits:** CPU, memory, disk and connections per agent. An agent over its memory loses its
  largest process to Basera, before the kernel's OOM killer could take down the daemon and its
  neighbours ([guide](docs/GUIDE.md#memory-and-running-out-of-it)).
- **Secrets:** nothing of the daemon's own (its config, tokens, keys) is ever visible inside a
  sandbox.
- **Policy:** platform, tenant and agent layers, each able only to narrow the one before.
- **Audit:** every tool call, file write, process and denial goes in the agent's journal.

```yaml
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: researcher}
spec:
  class: default
  policy:
    net:
      - {proto: tcp, port: 443, host: pypi.org}
      - {proto: tcp, port: 443, host: "*.pythonhosted.org"}
```

```sh
basera apply -f researcher.yaml
basera exec researcher -- pip download requests     # allowed
basera exec researcher -- curl https://example.com  # 403 from the gateway, and recorded
```

## Fast, measured

| | Light | gVisor |
|---|---|---|
| New agent, first command | 4.4 ms | 36 ms |
| Command on a running agent | 1.5 ms | 3.9 ms |
| Wake | 0.05 ms (frozen, runtime thaw) · 4.9 ms (suspended, files kept) | 36 ms (suspended, **memory kept**) |
| Idle agent | ~275 KiB | 11–21 MiB |

<sub>p50. Light: an x86_64 4-vCPU CI runner. gVisor: an arm64 VM; idle memory spans the hosts in
PERFORMANCE.md.</sub>

On one 4-vCPU node: **3,353** commands/s, **11,063** file reads/s, **554** sandboxes started/s.
In a cluster, routers add under 0.1 ms per call at p50, and an agent from a lost chunk wakes on
another in under 100 ms (77 ms measured). Measure your own machine with `basera bench`;
[PERFORMANCE.md](docs/PERFORMANCE.md) has the method, arm64 and server numbers, and a comparison
with Agent Substrate.

## Watch it

Prometheus metrics, OpenTelemetry traces and a ready Grafana dashboard:

```sh
cd examples/observability && docker compose up -d --build
```

![The Basera dashboard in Grafana](docs/assets/grafana-dashboard.png)

[OBSERVABILITY.md](docs/OBSERVABILITY.md) lists every metric with suggested alerts.

## Concepts

| | |
|---|---|
| **Agent** | A durable agent: identity, workspace, desired state, policy and an optional startup command. A record, not a process. |
| **AgentClass** | A template: runtime, image and its pull policy, resources, idle timeout, default policy and warm pool. |
| **RuntimeClass** | A sandbox driver, and what it can do on this host. |
| **Policy** | File and network rules in three narrowing layers. |
| **Journal** | Everything an agent did, append-only. |
| **ResourceDefinition** | Your own kind, served by the same API. |

Everything is a resource (`apiVersion`, `kind`, `metadata`, `spec`, `status`) behind one generic
API: [RFC-0001](docs/rfcs/0001-core-model.md), [Architecture](docs/ARCHITECTURE.md).

## Documents

| Document | For |
|---|---|
| [Installing](docs/INSTALL.md) | The install script, container image, Kubernetes (single daemon and cluster), AppArmor, cgroups |
| [Guide](docs/GUIDE.md) | Task walkthroughs, listed below the table |
| [Reference](docs/REFERENCE.md) | Every CLI command and configuration option |
| [Snapshots, rollback and fork](docs/SNAPSHOTS.md) | Save an agent, roll it back, fork copies of it: a guide and the API |
| [Architecture](docs/ARCHITECTURE.md) | The high-level design, with a diagram for every subsystem |
| [Extending Basera](docs/EXTENDING.md) | The [catalogue of extension points](docs/EXTENDING.md#extension-points), each with a default and a runnable example |
| [Performance](docs/PERFORMANCE.md) | Benchmarks, method, and a comparison with Agent Substrate |
| [Observability](docs/OBSERVABILITY.md) | Metrics (including per-agent activity and usage), traces, the audit trail, the dashboard and alerts |
| [Examples](examples) | Runnable clients, manifests, a controller, webhooks and a runtime skeleton |
| [RFCs](docs/rfcs) and [decisions](docs/DECISIONS.md) | Why it is built the way it is |
| [Plan](docs/PLAN.md) | What is done and what is next |

In the guide:

- [**Configure an agent**](docs/GUIDE.md#configure-an-agent-environment-images-disk-resizing-memory-and-warm-pools):
  environment, private images, image pull policy, disk size, resizing, memory, warm pools.
- [**Let agents install packages**](docs/GUIDE.md#let-agents-install-packages), and reach the
  network with any client.
- [**Run agents on GPUs**](docs/GUIDE.md#run-agents-on-gpus).
- [**Work with a running agent**](docs/GUIDE.md#working-with-a-running-agent): streamed
  commands, terminals, binary pipes, port forwarding, its display and browser, background
  processes, a startup command, file transfer and watches, the protocol and protocol adapters.
- [**Share a port**](docs/GUIDE.md#share-a-port-from-an-agent) and
  [**see what an agent is using**](docs/GUIDE.md#see-what-an-agent-is-using).
- **Audit:** [send the trail to your system](docs/GUIDE.md#send-the-audit-trail-to-your-system),
  [add your own identity details](docs/GUIDE.md#add-your-own-identity-details-to-audit) and
  [trace the commands an agent runs](docs/GUIDE.md#trace-the-commands-an-agent-runs).
- [**Extend Basera**](docs/GUIDE.md#extend-basera): where to start.

## Develop

```sh
cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
scripts/e2e.sh target/debug      # a real daemon and CLI: languages, isolation, egress, MCP
scripts/cluster-e2e.sh           # cluster mode in Docker Compose: pools, events, loss and restore
scripts/k8s-smoke.sh             # the Helm chart on kind
scripts/k8s-ha.sh                # cluster mode on kind: a router and a chunk restarted under load
BASERA_URL=... BASERA_TOKEN=... python3 scripts/workloads.py   # real workloads on a running Basera
```

`scripts/workloads.py` runs what agents do every day against a live daemon or router, each with
an assertion: running out of memory, filling a disk, suspending mid-work, forking, egress, pip
and npm installs by default, and a large Rust build (`rust`) or TypeScript typecheck (`dax`) when
named. It prints one JSON line per workload and exits 1 on any failure.

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Apache-2.0. See [LICENSE](LICENSE).
