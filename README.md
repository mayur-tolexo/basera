<p align="center">
  <img src="docs/assets/basera-mascot.svg" width="180" alt="Basera mascot: a small bird asleep on a branch under a crescent moon">
</p>

<h1 align="center">Basera</h1>

<p align="center"><em>Where agents rest, and wake on demand.</em></p>

<p align="center">
  <a href="https://github.com/mayur-tolexo/basera/actions/workflows/ci.yml"><img src="https://github.com/mayur-tolexo/basera/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache-2.0"></a>
</p>

Basera is a language-agnostic agent OS. It runs any program, in any language, inside isolated,
suspendable sandboxes. Any agent framework can drive those sandboxes over HTTP or MCP.

An agent is a durable record, not a process. Basera starts its sandbox when there is work, parks
it when it goes idle, and wakes it on the next call with its files intact. Everything the agent
does is recorded in its journal.

*Basera* (बसेरा) is the place birds roost for the night and leave in the morning.

> **Status: early development.** The Light and gVisor tiers run on Linux: on a host, in Docker,
> or on Kubernetes with the Helm chart. The API (`basera.dev/v1alpha1`) may still change.

```mermaid
flowchart LR
    subgraph you["Your side"]
        CC["Claude Code · Cursor<br/>any MCP client"]:::cp
        APP["your app or agent loop<br/>any language"]:::cp
    end
    subgraph basera["baserad (one per host, no root)"]
        API["API + journal"]:::cp
        GW["egress gateway"]:::cp
    end
    subgraph boxes["Sandboxes"]
        A["agent<br/>/workspace · any program"]:::dp
    end
    NET(("internet")):::star
    CC -->|"basera mcp"| API
    APP -->|"HTTP: private socket,<br/>or TCP with tokens"| API
    API -->|"start · exec · park"| A
    A -->|"allowlisted hosts"| GW
    GW --> NET

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

## Concepts

| Concept | What it is |
|---|---|
| Agent | A durable agent: identity, workspace, desired state and its own policy. Addressed by tenant and name. |
| AgentClass | A template: runtime class, environment, idle timeout, resources and default policy. |
| RuntimeClass | A sandbox driver. Its `status` says what the driver can do on this host. |
| Policy | File and network rules in three layers (platform, tenant, agent). Each layer can only narrow the one before. |
| Tools | The 14 verbs every agent has: `exec`, the `fs_*` and `process_*` families, and `interpreter_run`. |
| Journal | An append-only record of every tool call, file write, process, network decision and denial. |
| ResourceDefinition | Adds your own kind with a JSON Schema, served by the same API, so controllers can build on Basera without changing it. |

Everything is a resource with `apiVersion`, `kind`, `metadata`, `spec` and `status`, served by one
generic API. The design is in [RFC-0001](docs/rfcs/0001-core-model.md), and the high-level design
is in [Architecture](docs/ARCHITECTURE.md).

## Sandbox tiers

Every tier runs any Linux program, so agents can use whatever language or tool the task needs.

| Tier | Mechanism | Boundary | Status |
|---|---|---|---|
| Light | Landlock + seccomp + cgroups v2 + namespaces, no root | Access control on the host kernel. **Single tenant only.** | Available |
| gVisor | `runsc` user-space kernel, needs root | Tenant boundary for untrusted, multi-tenant use. Suspend keeps processes and memory (checkpoint and restore). | Available |
| microVM | Firecracker / Cloud Hypervisor | Strongest isolation, full OS, GPU | Interface only |

## Install

> The install script and the image are published by the release workflow. Until the first
> release is tagged, build from source, or build the image with `docker build -t basera .`.

**Linux** (kernel 5.13 or newer; no root needed):

```sh
curl -fsSL https://raw.githubusercontent.com/mayur-tolexo/basera/main/scripts/install.sh | sh
```

The script:
- installs static binaries for x86_64 or aarch64 to `~/.local/bin`, after checking their SHA-256;
- starts `basera up` as a systemd user service with a delegated cgroup, so per-agent CPU, memory
  and pid limits work;
- on Ubuntu 23.10 and later, installs Basera's AppArmor profile (with sudo) so it can create user
  namespaces.

Run it with `--help` for options. Details are in [docs/INSTALL.md](docs/INSTALL.md).

<a id="on-macos-or-windows"></a>**macOS or Windows** (Docker Desktop, Podman, OrbStack and the like):

```sh
docker run -d --name basera --restart unless-stopped \
  --security-opt seccomp=unconfined --security-opt apparmor=unconfined --security-opt systempaths=unconfined \
  -v basera:/home/basera/.basera ghcr.io/mayur-tolexo/basera
alias basera='docker exec -i basera basera'
claude mcp add basera -- docker exec -i basera basera mcp --agent my-project
```

The container doesn't need `--privileged`. The daemon inside runs as an ordinary user, and agents
can use the image's Python, Node, git, curl and C toolchain.

**Kubernetes** (Helm: one daemon, or `--set mode=cluster` for chunks behind routers):

```sh
helm install basera oci://ghcr.io/mayur-tolexo/charts/basera   # add --set runtime=gvisor for untrusted tenants
kubectl exec basera-0 -- basera exec demo -- uname -a
```

The chart includes a persistent volume, an admin token in a Secret, Services for the API and
`/metrics`, Prometheus annotations, and an optional ServiceMonitor. On kind it takes 5.3 s from
`helm install` to the first command's output. See [docs/INSTALL.md](docs/INSTALL.md#kubernetes).

**From source:** `cargo build --release`, then put `target/release` on your `PATH`.

## Try it

```sh
basera up        # skip this if the service or the container is already running
```

In another terminal:

```sh
basera exec demo -- sh -c 'echo hello from $(hostname); uname -r'
basera exec demo -- python3 -c 'import sys; print(sys.version)'
basera cp app.c demo:app.c && basera exec demo -- sh -c 'cc -o app app.c && ./app'
basera python demo -c 'x = 41'
basera python demo -c 'x + 1'                       # 42: the interpreter keeps state
basera start demo -- python3 -m http.server 8000    # background process
basera ps demo
basera events demo                                  # everything the agent did
```

The agent `demo` is created on first use from the `default` class. Its files persist in
`/workspace` between calls.
- **After a minute idle, it freezes:** processes and memory are kept, and the next call thaws it in
  microseconds.
- **After an hour frozen, it suspends:** memory is released, and the next call starts a fresh
  sandbox over the same files.

### Give Claude Code (or any MCP client) a sandbox

```sh
claude mcp add basera -- basera mcp --agent my-project
```

The agent gets the 14 tools: `exec`, `fs_read`, `fs_write`, `fs_list`, `fs_stat`, `fs_exists`,
`fs_remove`, `fs_move`, `process_start`, `process_get`, `process_list`, `process_logs`,
`process_kill` and `interpreter_run`. Every call runs inside the sandbox and is journalled.

### Let an agent reach the internet, safely

Agents start with no network. Grant hosts in the agent's (or its class's) policy:

```yaml
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata:
  name: researcher
spec:
  class: default
  policy:
    net:
      - {proto: tcp, port: 443, host: pypi.org}
      - {proto: tcp, port: 443, host: "*.pythonhosted.org"}
      - {proto: tcp, port: 443, host: "*.github.com"}
```

```sh
basera apply -f researcher.yaml
basera exec researcher -- pip download requests     # allowed
basera exec researcher -- curl https://example.com  # 403 from the gateway
basera events researcher | grep net_                # every decision, recorded
```

Tools such as curl, pip, npm, git, Python, Go and Node pick up the gateway on their own through
the standard proxy variables. Loopback, private and link-local addresses (including cloud
metadata) are refused even if listed.

### Run untrusted agents behind gVisor

On a host where Basera runs as root with [`runsc`](https://gvisor.dev) installed, agents can run
behind gVisor's user-space kernel. That's a tenant boundary, and suspending such an agent
checkpoints it to disk with its processes and memory:

```yaml
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: untrusted}
spec:
  runtimeClass: gvisor
  image: docker.io/library/python:3.12   # optional: any OCI image as the root filesystem
  resources: {cpu: "1", memory: 2Gi}     # enforced per sandbox (gvisor.cgroups = true)
  restartPolicy: Always                  # restart a crashed or OOM-killed sandbox, with backoff
  idleTimeout: 1m
  suspendAfter: 10m
```

`install.sh --gvisor` sets up such a host in one command (see [INSTALL.md](docs/INSTALL.md#gvisor-hosts)).

| gVisor tier | p50 |
|---|---|
| New agent, first command | 36 ms |
| Command on a running agent | 3.9 ms |
| Suspended agent back, **memory intact** | 36 ms |

Agent commands run as an unprivileged user inside the sandbox (ADR-031). An idle agent costs
11 to 21 MiB, against about 250 KiB on the Light tier.
[docs/rfcs/0003-gvisor-tier.md](docs/rfcs/0003-gvisor-tier.md) has the design.

### Call it from any language

Each tool is one HTTP endpoint on the daemon's socket:

```sh
curl --unix-socket ~/.basera/run/basera.sock \
  -X POST http://basera/apis/basera.dev/v1alpha1/agents/demo/tools/exec \
  -d '{"program": "node", "args": ["-e", "console.log(6 * 7)"]}'
# {"stdout":"42\n","stderr":"","exit_code":0,"truncated":false}
```

Remotely (another host, Kubernetes), the same request goes over TCP with a token:

```sh
curl -H "Authorization: Bearer $BASERA_TOKEN" \
  -X POST $BASERA_URL/apis/basera.dev/v1alpha1/agents/demo/tools/exec -d '{"program": "uname"}'
```

[examples/](examples) has dependency-free Python and Node clients that do both.

### What the sandbox enforces

| | |
|---|---|
| Files | Only `/workspace` is writable. System directories are read-only, and the rest of the host (your home, the daemon's socket and state) does not exist inside. |
| Policy | Three stacked Landlock rulesets (platform, tenant, agent). A later layer can only narrow an earlier one. |
| Network | A private network namespace. The only way out is the egress gateway, which allows the hosts the policy lists and refuses internal addresses such as cloud metadata. |
| Syscalls | `no_new_privs`, plus a seccomp filter that blocks mount, namespace, ptrace, BPF and kernel-admin calls. |
| Resources | cgroup v2 CPU, memory and pid limits when the host delegates a cgroup. |
| Audit | Every tool call, file write, process and denial goes in the journal (`basera events`). |

## Performance

**3,353** exec/s &nbsp;·&nbsp; **11,063** file ops/s &nbsp;·&nbsp; **554** sandboxes started/s &nbsp;·&nbsp;
**~275 KiB** per idle agent &nbsp;·&nbsp; **0.05 ms** to thaw a parked agent

```mermaid
%%{init: {"themeVariables": {"xyChart": {"plotColorPalette": "#12a594"}}}}%%
xychart-beta
    title "p50 latency in milliseconds (lower is better)"
    x-axis ["thaw", "fs_read", "Python cell", "fs_write", "exec", "new agent", "resume"]
    y-axis "ms" 0 --> 5
    bar [0.05, 0.51, 0.60, 0.65, 1.49, 4.40, 4.93]
```

| Operation | p50 | What you get |
|---|---|---|
| **Thaw** a frozen agent | 0.05 ms | Processes, memory and interpreter state exactly as they were |
| **Read** / **write** a file | 0.51 / 0.65 ms | Policy-checked, journalled, durable |
| Run a **Python cell** | 0.60 ms | Persistent interpreter, variables kept between calls |
| **Run a command** | 1.49 ms | Any program, in a fresh process under seccomp and Landlock |
| **New agent** | 4.40 ms | Namespaces, private root, policy, first command run |
| **Resume** a suspended agent | 4.93 ms | New sandbox, files intact |

These are end-to-end numbers: the HTTP API, policy checks and an fsync'd journal entry before and
after every call. They come from a 4-vCPU x86_64 GitHub Actions runner, a release build, running
unprivileged. Thaw is the runtime's own cost, from the cgroup freezer; over the API, a call to a
frozen agent costs what any call costs after the same idle pause.

Measure your own machine:

```sh
basera up &
basera bench            # about 30 s; creates and deletes bench-* agents
basera bench --json     # for dashboards and regressions
```

<details>
<summary>Sample output</summary>

```
OPERATION                 N    P50 ms    P95 ms    P99 ms    MAX ms  WHAT
cold_start               30      4.40      4.66      4.85      4.85  new agent: sandbox created + first exec `true`
exec                    150      1.49      1.83      1.92      2.21  exec `true` on a running agent
fs_write                150      0.65      0.77      0.95      1.20  fs_write 4 KiB (journalled)
fs_read                 150      0.51      0.65      0.71      1.24  fs_read 4 KiB
interpreter             150      0.60      0.75      0.88      1.26  interpreter_run on a warm interpreter
resume                   20      4.93      5.36      5.53      5.53  suspended agent: new sandbox + first exec, files intact

throughput             3353 exec calls/s (32 concurrent callers, 16 agents)
                      11063 fs_read calls/s (no process: API, policy check and journal only)
density           200 agents running, started in 0.36s (554 sandboxes/s, 32 at a time)
memory per agent  275 KiB PSS (sandbox init + egress relay, idle)
```
</details>

[docs/PERFORMANCE.md](docs/PERFORMANCE.md) has arm64 results, how each number is measured, what
made it fast, and an honest comparison with Agent Substrate.

On Kubernetes the numbers are the same: `basera bench` inside the Helm chart's pod matches the
host within noise ([PERFORMANCE.md](docs/PERFORMANCE.md#on-kubernetes)).

On a 32-core x86 server with per-sandbox limits on, the gVisor tier starts a sandbox in 33 ms,
starts one from a cached 400 MB image in 40 ms, and pauses and resumes it with its memory in about
50 ms each ([PERFORMANCE.md](docs/PERFORMANCE.md#on-a-32-core-x86-server)).

## Observe it

Prometheus metrics, OpenTelemetry traces and a ready Grafana dashboard. One command brings up the
whole stack:

```sh
cd examples/observability && docker compose up -d --build
```

![The Basera dashboard in Grafana](docs/assets/grafana-dashboard.png)

Each part is also available on its own:
- `basera metrics` prints the metrics in the terminal.
- `[metrics] listen = "0.0.0.0:9464"` serves them to Prometheus.
- `[tracing] otlp_endpoint` sends spans to any OpenTelemetry collector.
- On Kubernetes, the Helm chart annotates the pod for Prometheus and can add a ServiceMonitor.

[docs/OBSERVABILITY.md](docs/OBSERVABILITY.md) lists every metric, with suggested alerts.

## Extend it

| You want to | Use | Guide |
|---|---|---|
| Drive agents from your code | The HTTP API: plain JSON, any language, no SDK | [Python](examples/python/basera_client.py), [Node](examples/node/basera-client.mjs) |
| Standard sandboxes for a team | `AgentClass` and `Policy` YAML | [manifests](examples/manifests/data-agent.yaml) |
| Your own concept, with lifecycle and audit | `ResourceDefinition` plus a controller | [notebook controller](examples/controller) |
| A new capability for every agent | A tool | [EXTENDING.md](docs/EXTENDING.md#5-add-a-tool) |
| A new isolation technology | An `Isolator` driver | [EXTENDING.md](docs/EXTENDING.md#6-add-a-sandbox-driver) |

A `ResourceDefinition` gives your kind validation, storage, a journal, watch and `/status` without
any change to Basera. A controller in any language then does the work through agent tools:

```yaml
apiVersion: basera.dev/v1alpha1
kind: ResourceDefinition
metadata:
  name: notebooks.example.com
spec:
  group: example.com
  kind: Notebook
  plural: notebooks
  scope: Tenant
  versions:
    - name: v1
      schema:
        type: object
        required: [packages]
        properties:
          packages: {type: array, items: {type: string}}
          setup: {type: string}
```

```sh
basera apply -f examples/controller/notebook.yaml
python3 examples/controller/notebook_controller.py &   # ~60 lines: watch, run in a sandbox, write status
basera get notebooks stats -o yaml                     # status: {phase: Ready, output: "1,234,567"}
```

## CLI

| Command | Does |
|---|---|
| `basera up` | Start a per-user daemon in the foreground |
| `basera doctor [--json]` | Report kernel, Landlock, seccomp, cgroups, namespaces, runsc and KVM support |
| `basera exec AGENT [-e K=V] [-w DIR] [--timeout S] -- CMD...` | Run a command, stream its output, exit with its code. Creates the agent on first use. |
| `basera python AGENT [-c CODE \| FILE] [--context NAME]` | Run Python in the agent's persistent interpreter |
| `basera cp SRC DST` | Copy files in or out: `app.py demo:app.py` or `demo:out.csv .` |
| `basera start AGENT -- CMD...`, `ps`, `logs [-f]`, `kill [-s N]` | Background processes |
| `basera tool AGENT TOOL [JSON]` | Call any tool directly |
| `basera mcp [--agent NAME]` | Serve the tools over MCP on stdio |
| `basera new AGENT [--class C]` | Create an agent |
| `basera apply -f FILE`, `get KIND [NAME] [-o yaml\|json]`, `delete KIND NAME` | Manage any resource, including your own kinds |
| `basera events NAME [--resource KIND] [-f]` | An object's journal |
| `basera metrics [FILTER]` | The daemon's Prometheus metrics |
| `basera token create NAME --tenant T` | Issue an API token (`list`, `revoke`) |
| `basera --url URL --token T ...` | Any command against a remote daemon |
| `basera api-resources` | The kinds the daemon serves |

## Configuration

`basera up` needs none. A system daemon (`baserad`) reads `/etc/basera/basera.toml` (or
`--config`), and `BASERA_<SECTION>__<KEY>` variables override it:

```toml
[daemon]
state_dir = "/var/lib/basera"
socket = "/run/basera/basera.sock"
log_level = "info"            # RUST_LOG overrides per module
log_format = "text"           # or json

[host]
owner_tenant = "me"           # the only tenant allowed on the Light tier

[light]
cgroups = true                # use a delegated cgroup v2 subtree for per-agent limits
allow_without_cgroup = false  # run agents without limits when no cgroup is delegated
# exec_path = "/usr/libexec/basera-exec"   # defaults to the one next to baserad

[api]
# listen = "0.0.0.0:7878"     # network API, bearer tokens required
# tls_cert = "/etc/basera/tls.crt"
# tls_key = "/etc/basera/tls.key"

[metrics]
# listen = "0.0.0.0:9464"     # also serve /metrics over TCP for Prometheus

[tracing]
# otlp_endpoint = "http://otel-collector:4318"   # OpenTelemetry traces over OTLP/HTTP

[agents]
idle_timeout = "1m"           # freeze agents (processes and memory kept) after this long idle
suspend_after = "1h"          # then release their memory after this long frozen
journal_sync = "always"       # or "interval": calls don't wait for the disk (see below)
journal_interval = "5ms"      # with interval: how much journal a crash can lose

[gvisor]
runsc = "/usr/local/bin/runsc"
cgroups = false               # true: each sandbox gets its own cgroup, so resources are enforced
# ignore_cgroups = true       # only where runsc can't manage cgroups at all

[images]                      # spec.image (gVisor tier)
registries = ["docker.io", "ghcr.io", "quay.io", "registry.k8s.io", "public.ecr.aws", "mcr.microsoft.com", "gcr.io"]
```

**Journal durability.** With `always`, a tool call answers once its journal entries are on disk.
Each call waits for two fsyncs, about 10 ms on a drive without power-loss protection. With
`interval`, the journal is written in the background every `journal_interval`. Calls don't wait,
and a crash loses at most that window. A clean stop flushes everything.

## Develop

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
scripts/linux-test.sh      # in a Linux container: tests, real sandboxes as root and uid 1000, doctor
scripts/e2e.sh target/debug   # a real daemon and CLI: languages, isolation, egress, MCP, journal
scripts/k8s-smoke.sh          # the Helm chart on kind: install, exec, remote API, restart, upgrade
```

The workspace builds and tests on Linux, macOS and Windows. Agent flows are tested everywhere
against a fake runtime; real sandboxes need Linux. See [EXTENDING.md](docs/EXTENDING.md#building-and-testing)
and [CONTRIBUTING.md](CONTRIBUTING.md).

## Documents

| Document | For |
|---|---|
| [Architecture](docs/ARCHITECTURE.md) | The high-level design, with a diagram for every subsystem |
| [Extending Basera](docs/EXTENDING.md) | API clients, MCP, templates, custom kinds and controllers, tools, drivers, probes |
| [Examples](examples) | Runnable clients, manifests and a controller |
| [Observability](docs/OBSERVABILITY.md) | Metrics, traces, the Grafana dashboard and alerts |
| [Performance](docs/PERFORMANCE.md) | Benchmarks on x86_64 and arm64, method, and a comparison with Agent Substrate |
| [Installing](docs/INSTALL.md) | The install script, container image, Kubernetes (Helm), AppArmor, cgroups, release artifacts |
| [Helm chart](deploy/helm/basera) | Basera on Kubernetes: `values.yaml` documents every option |
| [RFC-0001: core model](docs/rfcs/0001-core-model.md) | The design rationale |
| [RFC-0002: integrations](docs/rfcs/0002-integrations.md) | Cedar tool policies (cedar-for-agents) and agentgateway, proposed for M5 |
| [Plan](docs/PLAN.md) | Milestones: what is done and what is next |
| [Decisions](docs/DECISIONS.md) | Every significant decision and why |
| [Light tier design](docs/design/m2-light-tier.md) | The sandbox's detailed design |
| [Tier 0 PoC findings](poc/FINDINGS.md) | Why Wasm was measured and dropped |

## License

Apache-2.0. See [LICENSE](LICENSE).
