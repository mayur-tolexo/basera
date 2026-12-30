# Extending Basera

Basera is built to be extended the way Kubernetes is: data as typed resources, behaviour in
controllers that watch them, and a small set of driver traits underneath. This guide covers every
extension point, from the one that needs no code to the ones that need a pull request, and the
HTTP hooks of cluster mode.
[ARCHITECTURE.md](ARCHITECTURE.md) explains how the pieces fit, and every snippet below comes from
a runnable file in [`examples/`](../examples).

## Extension points

Every point works out of the box with a built-in default. To bring your own, you use one of
three ways:
- **Config**: a setting or a manifest, no code.
- **HTTP**: a small web service that Basera calls (a *webhook*), in any language.
- **Rust**: code compiled into Basera, usually an implementation of one of its interfaces
  (Rust calls them *traits*).

Points marked *cluster* exist only in cluster mode, where routers place agents on many daemons
(*chunks*) and talk to your webhooks.

| Point | What it decides | Built in | Bring your own | Example |
|---|---|---|---|---|
| Authenticators (*cluster*) | Who a caller is and which tenant they act for | Basera tokens; OIDC/JWT from your identity provider (`[[auth.oidc]]`) | HTTP: a verify webhook answering a `TokenReview` (`[[auth.webhook]]`). Rust: `Authenticator` in `basera-router` | [auth-webhook](../examples/auth-webhook) |
| Admission (*cluster*) | Whether an agent may be created or started | Tenant `Quota` (`maxAgents`, `maxRunning`) across the cluster | HTTP: an admission webhook answering an `AdmissionReview` (`[[admission.webhook]]`). Rust: `Admission` | [admission-webhook](../examples/admission-webhook) |
| Placement (*cluster*) | Which chunk an agent runs on | `spread` (default) or `pack` (default for scaled pools); `placement.selector` matches chunk `labels` | Config: `[placement] strategy`, `[cluster] labels` on chunks, `placement.selector` on agents or classes | [section 8](#8-cluster-plugins-and-webhooks) |
| Pool scaling (*cluster*) | How many chunks a pool has | The Kubernetes scaler, keeping `headroom` empty chunks between `min` and `max` | HTTP: a scale webhook answering a `ScaleRequest` (`--pool-scale pool=webhook:url`). Config: an HPA or KEDA on the router's capacity metrics (`--metrics-listen`) | [scale-webhook](../examples/scale-webhook) |
| Lifecycle event sinks (*cluster*) | Where agent lifecycle changes go | Signed webhooks (`--event-webhook`); a stream tenants read (`GET /cluster/v1/events?watch=true`) | HTTP: any receiver. Rust: `EventSink` | [event-receiver](../examples/event-receiver) |
| Shared-port edges (*cluster*) | Who carries traffic for an agent's shared ports | Routers serve `<slug>.<preview domain>` and `.../ports/{port}/proxy/` | HTTP: an edge proxy that follows the route feed (`GET /cluster/v1/routes`, each route listing its ports) and sends slug hosts straight to chunks | [Share a port](GUIDE.md#share-a-port-from-an-agent) |
| Snapshot stores | Where suspended agents are kept between machines | A local directory; S3-compatible storage | Config: `[snapshots]`, or `--snapshots-kind` on routers. Rust: `SnapshotStore` in `basera-snapshot`; display recordings also need its file methods (`presign_put_file`, `read_file`, `list_dirs`, `delete_dir`), which default to refusing | [INSTALL](INSTALL.md#snapshots-and-disk-housekeeping) |
| Runtimes | How an agent is isolated | Light (namespaces, Landlock, seccomp); gVisor | Rust: `Isolator` in `basera-platform`, registered under a `RuntimeClass` | [custom-runtime](../examples/custom-runtime) |
| Accelerators | Which devices agents can ask for by class, and how a sandbox gets them | NVIDIA GPUs on gVisor (nvproxy), from CDI specs | Rust: `Accelerator` in `basera-platform`, registered in `accelerator_drivers()` ([section 6](#accelerator-drivers)) | [custom-accelerator](../examples/custom-accelerator) |
| Custom kinds and controllers | New resource types with their own lifecycle | `ResourceDefinition`: validation, storage, journal, watch, `/status` | Config: the definition. HTTP: a controller in any language that watches it | [controller](../examples/controller) |
| Tools | The verbs every agent gets | The catalogue: `exec`, `fs_*`, `process_*`, `interpreter_run` | Rust: a catalogue entry and a dispatch arm ([section 5](#5-add-a-tool)) | [section 5](#5-add-a-tool) |
| Clients | How your app or agent loop drives agents | The HTTP API; MCP (`basera mcp`) | HTTP: any language, no SDK | [python](../examples/python), [node](../examples/node) |
| Protocol adapters | Your platform's own SDK, REST or terminal protocol | The Basera API: tools, `exec`, `attach`, `files/raw`, logs | HTTP: an adapter service that speaks your protocol and calls Basera ([Protocol adapters](GUIDE.md#protocol-adapters)) | [protocol-adapter](../examples/protocol-adapter) |
| Audit sinks | Where the audit trail goes: every journal entry, as CloudEvents | The journal (always, read with `GET /audit`); a signed webhook, a JSON-lines file or stdout (`[audit] sinks`); on routers, the event webhooks (`--event-webhook-audit`) | HTTP: any receiver that checks Standard Webhooks signatures. Rust: `EventSink::deliver_journal` in `basera-router`. OpenTelemetry logs: next | [audit-receiver](../examples/audit-receiver), [guide](GUIDE.md#send-the-audit-trail-to-your-system) |

The Python examples use only the standard library. Each has a README (what it does, how to run
it, what you should see, how to extend it) and a `test_example.py` that starts it on a free port
and sends it the requests Basera would; CI runs them all. Webhook signatures are checked by one
shared helper, [`examples/_shared/webhooks.py`](../examples/_shared/webhooks.py).

```mermaid
flowchart LR
    subgraph nocode["No Basera code changes"]
        U1["1 · call the API<br/>from any language"]:::cp
        U2["2 · MCP<br/>for agent frameworks"]:::cp
        U3["3 · classes and policies<br/>YAML"]:::cp
        U4["4 · custom kinds<br/>ResourceDefinition + controller"]:::star
    end
    subgraph code["In this repository"]
        C1["5 · a new tool"]:::dp
        C2["6 · a new sandbox driver<br/>Isolator"]:::dp
        C3["7 · a host probe"]:::dp
    end
    subgraph cluster["Cluster mode, over HTTP"]
        W["8 · plugins and webhooks<br/>auth · admission · events · scaling"]:::star
    end
    U1 --> API["baserad API"]:::cp
    U2 --> API
    U3 --> API
    U4 --> API
    C1 --> API
    C2 --> API
    C3 --> API
    W --> R["basera router"]:::cp

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

| You want to | Use | Code in Basera |
|---|---|---|
| Drive agents from your app or agent loop | The HTTP API (1) or MCP (2) | None |
| Serve your platform's own SDK, REST or terminal protocol | A [protocol adapter](GUIDE.md#protocol-adapters) (1) | None |
| Give a team a standard sandbox: network, env, limits | `AgentClass` and `Policy` (3) | None |
| Model your own concept (notebooks, evals, jobs) with lifecycle and audit | `ResourceDefinition` plus a controller (4) | None |
| Add a capability every agent gets | A tool (5) | A few dozen lines |
| Run agents on a new isolation technology | A driver (6) | One trait |
| Give agents another vendor's devices | An accelerator driver (6) | One trait |
| Teach `basera doctor` about a host feature | A probe (7) | One function |

## 1. Call the API from any language

The daemon speaks plain HTTP and JSON, so any language with an HTTP client works. There is no
SDK to install.

| Where | Address |
|---|---|
| `basera up` | Unix socket `~/.basera/run/basera.sock` |
| A system daemon | Unix socket `/run/basera/basera.sock` |
| Override | `$BASERA_SOCKET` |
| Remote: another host, or the Helm chart's Service | `$BASERA_URL` (TCP, TLS optional), with `Authorization: Bearer $BASERA_TOKEN` |

The routes are the same either way. Remote calls carry a token from `basera token create`, and
the token decides the tenant.

```sh
S=~/.basera/run/basera.sock
A=http://basera/apis/basera.dev/v1alpha1/agents

curl -s --unix-socket $S -X PUT $A/demo \
  -d '{"apiVersion":"basera.dev/v1alpha1","kind":"Agent","metadata":{"name":"demo"},"spec":{"class":"default"}}'
curl -s --unix-socket $S -X POST $A/demo/tools/exec -d '{"program":"uname","args":["-a"]}'
curl -s --unix-socket $S -N -X POST "$A/demo/tools/exec?stream=true" -d '{"program":"sh","args":["-c","for i in 1 2 3; do echo $i; sleep 1; done"]}'
curl -s --unix-socket $S $A/demo/tools                  # tools this agent supports, with schemas
curl -s --unix-socket $S $A/demo/events                 # the journal
```

With a snapshot store (`[snapshots]`, or `cluster.snapshots`), agents can be saved under a name,
rolled back and forked ([SNAPSHOTS.md](SNAPSHOTS.md) has the guide and the full API):

```sh
curl -s --unix-socket $S -X POST $A/demo/snapshots -d '{"name":"before"}'   # {snapshot, size, memory, created_at}
curl -s --unix-socket $S $A/demo/snapshots                                  # {"items": [...]}, oldest first
curl -s --unix-socket $S -X POST $A/demo/rollback -d '{"snapshot":"before"}'
curl -s --unix-socket $S -X DELETE $A/demo/snapshots/before
curl -s --unix-socket $S -X PUT $A/try -d '{"apiVersion":"basera.dev/v1alpha1","kind":"Agent","metadata":{"name":"try"},
  "spec":{"class":"default","from":{"agent":"demo","snapshot":"before"}}}'  # a fork: new uid, same files
```

A snapshot answers 409 `snapshot_in_progress` while another snapshot or rollback of the agent
runs and 409 `snapshot_exists` for a name in use, 404 for an unknown agent or snapshot, 507
`insufficient_storage` when the disk or store is out of room, and 501 `snapshots_unavailable`
without a store. `spec.snapshots.keep: N` keeps the newest N.

Ready-made clients using only the standard library:

| Language | File |
|---|---|
| Python 3.8+ | [`examples/python/basera_client.py`](../examples/python/basera_client.py) |
| Node 18+ | [`examples/node/basera-client.mjs`](../examples/node/basera-client.mjs) |

Both read `BASERA_URL`, `BASERA_TOKEN` and `BASERA_CA` when set, and the socket otherwise.

```python
from basera_client import Basera
b = Basera()                      # or Basera(url="https://basera.example.com:7878", token="bsr_...")
b.agent("demo")
b.tool("demo", "fs_write", path="hello.rs", content='fn main() { println!("hi"); }')
print(b.exec("demo", "sh", "-c", "rustc hello.rs && ./hello")["stdout"])
```

The contract every client relies on:

- **Tool JSON** is defined once in [`basera_api::tools`](../crates/basera-api/src/tools.rs), and
  `GET .../tools` returns the same schemas. Field names follow the hosted sandbox catalogue, so a
  client can move between the two by changing only its endpoint.
- **Errors** are `{code, message, details}` with stable codes (ARCHITECTURE section 6). Branch on
  `code`, not on `message`.
- **A non-zero exit is a result, not an error.** `exec` returns `200` with `exit_code`. Errors are
  reserved for calls Basera itself could not complete.

Limits, and the errors that are easy to mistake for failures of the sandbox (the full list is in
the guide's [protocol reference](GUIDE.md#protocol-reference)):

| Case | Answer |
|---|---|
| A request body over 1 MiB | `413 too_large`, as JSON. Raw file uploads (`files/raw`, up to 4 GiB a request) and shared-port proxying stream instead. |
| `exec` `stdin` over 512 KiB | `422 validation_failed` |
| `program`, `args` and `env` (the class's included) over 192 KiB together | `422 validation_failed`, before anything starts; pass more as `stdin` or a file |
| A call cut short because the agent was suspended | `409 agent_suspended`, as for a call to an agent already suspended by its owner |
| A call cut short because the agent was deleted | `404 not_found`, as for a call to a deleted agent |
| A path, or a symlink on it, that leads out of `/workspace` | `403 outside_workspace` |
| A sandbox killed for memory | The call's error message ends with `out of memory (OOMKilled)` |

### Behind a gateway

A platform that already authenticates callers and routes them (an API gateway, a service mesh)
can put Basera behind it without its clients changing. Basera then acts as a thin runtime:

```toml
[gateway]
listen = "0.0.0.0:44772"      # reachable only by the gateway (NetworkPolicy)
tenant = "gateway"            # one tenant: the platform owns tenancy
agent_header = "x-sandbox-id" # set by the gateway, never by the caller

[agents]
journal_sync = "off"          # tool calls aren't journalled (phase changes still are)
idle_timeout = "off"          # the platform pauses and resumes agents itself
suspend_after = "off"
```

```mermaid
flowchart LR
    CL["clients"]:::star --> GW["your gateway<br/>authenticates · routes"]:::star
    GW -->|"POST /v1/tools/call<br/>x-sandbox-id: AGENT"| GL["gateway listener :44772<br/>checks no credentials"]:::cp
    GW -->|"create · spec.state · delete<br/>bearer token"| API["Basera API :7878"]:::cp
    GL --> SB["agent sandbox"]:::dp
    API --> SB

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

The listener speaks the sandbox-daemon tool protocol:

| Route | Does |
|---|---|
| `POST /v1/tools/call` | `{"tool": "fs.read", "args": {...}}` (dotted names map to Basera's: `fs.read` is `fs_read`), answered with `{"result": ...}` or `{"reason_code", "message"}` |
| `POST /v1/tools/list` | The catalogue, with dotted names and input schemas |
| `GET /v1/stats` | The agent's activity and usage, without starting it |
| `GET /healthz` | `ok` |

- **Headers.** The agent is named in `agent_header` (`403 permission_denied` without it).
  `X-Protocol-Version` may be 1 to 3 or absent; anything else is `412`.
  `X-Basera-Principal` names the end user for the journal, else it records `gateway`.
- **Reason codes.** Basera's statuses map onto the protocol's: 400 and 422 are `invalid_argument`
  (400), 401 and 403 `permission_denied` (403), 404 `not_found`, 409 and 412
  `failed_precondition` (412), 429 and 507 `resource_exhausted` (429), 502 and 503 `unavailable`
  (503), 504 `deadline_exceeded`, anything else `internal` (500).

The platform manages agents through the normal API with a token: create, set `spec.state` to
pause or resume, and delete. The listener serves only the tool protocol; exec, attach and file
transfer are on the resource API. In a cluster, routers serve the same listener (Helm:
`gateway.enabled`; [INSTALL](INSTALL.md#kubernetes)).

### Exec, attach and file transfer

Besides tool calls, a running agent serves streamed commands (`POST exec`), terminals and
binary pipes (`GET attach`), TCP tunnels to its ports (`GET ports/{port}/connect`), followed
process logs (`POST processes/logs`) and file transfer that resumes
(`GET`/`HEAD`/`PUT files/raw`). The guide's
[Working with a running agent](GUIDE.md#working-with-a-running-agent) shows each from the CLI
and curl, and specifies the protocol exactly.

### Your own SDK or protocol

A platform with its own sandbox SDK, REST API or terminal protocol serves it from a protocol
adapter that maps it onto the tools and the calls above. [GUIDE.md](GUIDE.md#protocol-adapters)
has the mapping for a typical SDK, the authentication pattern and a runnable example.

### Share a port from an agent

A server an agent runs (a web app, a notebook) can be shared without opening the sandbox's
network: list it in `spec.ports`, then reach it at `https://SLUG.PREVIEW_DOMAIN` or through
`/apis/basera.dev/v1alpha1/agents/{name}/ports/{port}/proxy/...`. The
[guide](GUIDE.md#share-a-port-from-an-agent) walks through it, with the exact fields and errors.

## 2. MCP for agent frameworks

```sh
claude mcp add basera -- basera mcp --agent my-project      # Claude Code
```

For any other client that launches stdio servers:

```json
{"mcpServers": {"basera": {"command": "basera", "args": ["mcp", "--agent", "my-project"]}}}
```

```mermaid
flowchart LR
    C["MCP client"]:::star -->|"JSON-RPC on stdio<br/>initialize · tools/list · tools/call"| B["basera mcp<br/>one per session"]:::cp
    B -->|"GET tools"| D["baserad"]:::cp
    B -->|"POST tools/NAME"| D
    D --> S["agent sandbox"]:::dp

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

- **The bridge is thin.** `tools/list` is the agent's own `GET .../tools`, so a runtime that lacks
  a capability never advertises its tool.
- **Failures come back as results.** A failing call returns a tool result with `isError: true`
  and the message, so the model can read it and recover.
- **One agent per project.** Use a separate `--agent` for each project or session. Each one gets
  its own workspace, journal and network policy.

## 3. Templates: AgentClass and Policy

An `AgentClass` is a reusable sandbox definition. A `Policy` named `default` is the tenant layer
that every agent of the tenant is narrowed by.
[`examples/manifests/data-agent.yaml`](../examples/manifests/data-agent.yaml) has all three
working together:

```yaml
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: data}
spec:
  runtimeClass: light
  idleTimeout: 30m
  env: ["PIP_DISABLE_PIP_VERSION_CHECK=1", "PYTHONUNBUFFERED=1"]
  policy:                       # the agent layer for agents that don't set their own
    net:
      - {proto: tcp, port: 443, host: pypi.org}
      - {proto: tcp, port: 443, host: "*.pythonhosted.org"}
```

| Field | Effect |
|---|---|
| `runtimeClass` | Which driver runs the agents (`light` or `gvisor`) |
| `policy.fs` | File rules, `{path, access: [read, write, execute]}`. Unset means "no restriction from this layer". |
| `policy.net` | Egress grants, `{proto: tcp, port, host}` or `{preset: NAME}`: `pypi`, `npm`, `yarn`, `debian`, `ubuntu`, `alpine`, `crates`, `go`, `github`, `internet` (any host on 80 and 443), or one from `[policy.presets]`. `host` may be `*.example.com`, or an IP address or network (`1.1.1.0/24`, `2606:4700::/32`) that covers the addresses in it but answers no names. A `host` without a `port` is every port of that host. No grant anywhere means no egress. |
| `env` | `KEY=VALUE` for every command |
| `idleTimeout` | How long the agent stays running without activity before it freezes (`30s`, `10m`, `1h`, or `off`; default `[agents] idle_timeout`, `1m`). A call in progress, a running background process (`basera start`, `process_start`; not the agent's `command`), an open terminal or a proxied connection keeps it awake; a followed log does not. |
| `suspendAfter` | How long a frozen agent keeps its memory before it is suspended (default `1h`, or `off`). A runtime that can't freeze suspends at `idleTimeout`. |
| `image` | An OCI image as the agents' root filesystem, pulled from a registry |
| `imagePullPolicy` | When a fresh start asks the registry about the image, as for a pod: `Always` (every start; pulls when the tag moved, fails if the registry can't answer; a `@sha256:` reference is never asked), `IfNotPresent` (once per node) or `Never` (the node's cache only). Unset: `Always` for `:latest` or no tag, else `IfNotPresent`. A memory resume keeps its image. |
| `root` | Commands run as root in the sandbox, on a root filesystem of the agent's own that keeps installs (gVisor; see the guide) |
| `restartPolicy` | When a sandbox dies: `OnDemand` (default, on the next call), `Always` (at once, with backoff) or `Never` |
| `wakeOnCall` | In a cluster, whether a call wakes a suspended agent (default `true`) |
| `durability.backupEvery` | AgentClass only, in a cluster: how often a running agent's changed files are backed up without pausing it (`15m`, `off`; default the chunk's `[agents] backup_every`), so it can wake elsewhere from them if its chunk is lost for good ([RFC-0009](rfcs/0009-lost-chunks.md)) |
| `placement.selector` | In a cluster, labels a chunk must carry, e.g. `{accel: gpu}`. Chunks on x86 also label themselves `basera.dev/virtualized: "true"` or `"false"`, so `{basera.dev/virtualized: "false"}` keeps agents on bare metal, where gVisor runs several times faster |
| `egressRoutes` | `[{hosts, via}]` for agents that set none of their own ([guide](GUIDE.md#send-traffic-through-an-upstream-proxy)) |
| `warmPool` | AgentClass only: sandboxes of this class kept booted, on a single daemon or in total across a cluster's chunks (the routers split it, RFC-0018), so creating an agent claims one instead of booting. An agent claims one when what it sets of `policy`, `image`, `root`, `imagePullPolicy` and each `resources` field is its class's own value (a platform can send the full shape and name a class that has it); otherwise, or with `imagePullSecret`, it boots its own. Root classes and disks (`resources.disk`, `rootDisk`) are ready in the slot. A chunk keeps no pool for a class whose `placement` it doesn't match. In a cluster, chunks report their free slots and routers place such agents on a chunk with one first. Slots refill `[agents] warm_concurrency` at a time (0, the default: one per CPU), once claims pause for 250 ms (at most 1 s into a burst), and refilling slots boot at the lowest CPU weight until claimed, so refill boots don't slow the new agents' first commands. Watch `basera_warm_slots` and `basera_warm_claims_total` |
| `warmIdleAfter` | AgentClass only, with `warmPool`: once no slot of the class has been claimed, and no create could have used one and found none, for this long (`30m`, `2h`; a positive duration), the class keeps no slots. In a cluster it is decided across every chunk, from the class's last change (`metadata.updatedAt`) and chunks' reports, so restarts don't bring an idle pool back. The next create that could have used a slot boots its own and makes the pool refill. Updating an agent counts for nothing. Unset: the pool is always kept |
| `resources` | `cpu` (`500m`, `2`) and `memory` (`512Mi`, `2Gi`). These need a delegated cgroup; an agent that asks for limits on a host without one is refused rather than run unlimited. |

An agent's own `spec.policy` replaces the class policy as the agent layer. Neither can widen the
tenant layer, and the tenant layer can't widen the platform layer.

An Agent can also set, for itself:

| Field | Effect |
|---|---|
| `env` | `[{name, value}]` after the class's `env`. Values never reach the journal and are left out of reads by anyone but a platform admin; writing an entry without a value keeps the stored one. A change reaches new commands at once. |
| `imagePullSecret` | A `RegistryCredential` in the tenant to pull `image` with |
| `command` | `[program, args...]` started as a background process on each fresh start, with the agent's env in `/workspace`, and no 24h limit. A resume from memory keeps the one running; it is never restarted when it exits. A change applies at the next fresh start. An empty program is refused. |
| `imagePullPolicy` | Its own pull policy, overriding the class's (see above) |
| `egressRoutes` | `[{hosts, via}]`, replacing the class's: allowed TCP connections to these hosts go through the upstream `[egress.upstreams.<via>]`, which is told the agent's name ([guide](GUIDE.md#send-traffic-through-an-upstream-proxy)) |
| `resources.disk` | The workspace's size (`10Gi`); writes past it fail with "no space left on device". Needs a root daemon that can mount (gVisor hosts, privileged pods); refused elsewhere. Grows in place, never shrinks. |
| `resources.rootDisk` | A root agent's room outside its workspace (`10Gi`), for what it installs; `[agents] root_disk` when unset. Same mounting needs as `disk`. |

`resources` can change on a running agent: CPU applies live, memory live on Light (at the next
start under gVisor), and a read of the agent shows `status.resources.applied` and what's
`pending`.

```yaml
apiVersion: basera.dev/v1alpha1
kind: RegistryCredential
metadata: {name: private}
spec: {registry: registry.example.com, username: ci, password: "<token>"}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: build}
spec:
  class: py
  image: registry.example.com/team/builder:1.4
  imagePullSecret: private
  env: [{name: API_TOKEN, value: "<secret>"}]
  resources: {cpu: "2", memory: 4Gi, disk: 20Gi}
```

## 4. Custom kinds and controllers

This is the main extension point. A `ResourceDefinition` gives your concept everything a built-in
kind has:
- schema validation;
- storage, with optimistic concurrency;
- a journal;
- watch streams;
- a `/status` subresource;
- `basera get`, `apply` and `delete`.

A controller is any program that watches those objects and does the work, usually through agent
tools.

```mermaid
flowchart LR
    U["user<br/>basera apply"]:::cp -->|"PUT notebooks/stats"| API["baserad<br/>validates against your schema"]:::cp
    API --> J[("store + journal")]:::store
    J -->|"watch=true<br/>ADDED · MODIFIED · DELETED"| CTL["your controller<br/>any language"]:::star
    CTL -->|"PUT agents/nb-stats<br/>POST tools/exec"| API
    API --> SB["agent sandbox<br/>does the work"]:::dp
    CTL -->|"PUT notebooks/stats/status"| API

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

The definition, from [`examples/controller/notebook.yaml`](../examples/controller/notebook.yaml):

```yaml
apiVersion: basera.dev/v1alpha1
kind: ResourceDefinition
metadata:
  name: notebooks.example.com       # must be {plural}.{group}
spec:
  group: example.com                # basera.dev is reserved
  kind: Notebook
  plural: notebooks
  scope: Tenant                     # or Platform
  versions:
    - name: v1
      schema:                       # JSON Schema 2020-12 for spec, no remote $ref
        type: object
        required: [packages]
        properties:
          packages: {type: array, items: {type: string}}
          setup: {type: string}
```

After `basera apply -f notebook.yaml`, notebooks are served at `/apis/example.com/v1/notebooks`.
[`notebook_controller.py`](../examples/controller/notebook_controller.py) is a complete
controller in about 60 lines. For each notebook it:
1. creates an agent with PyPI-only egress;
2. installs the packages inside the sandbox;
3. runs the setup code;
4. writes the result to status.

```sh
basera apply -f examples/controller/notebook.yaml
python3 examples/controller/notebook_controller.py &
basera get notebooks stats -o yaml        # status: {phase: Ready, output: "1,234,567"}
```

The rules a controller must follow:

| Rule | Why |
|---|---|
| Treat watch events as hints and reconcile to the object's current spec | You may see one change or several merged into one, and a restart replays every current object as `ADDED` |
| Write results to `/status` with the `resourceVersion` you read | A `409` means the object changed while you worked. Its new version is already on the stream. |
| Write `/status` as a platform admin: the local socket, or an admin token | Tenants get `403`, so they can't forge the results controllers act on |
| Record `observedGeneration` in status | `generation` changes only with the spec, so you can skip work you have already done |
| Name the agents you create after your object, and delete them on `DELETED` | Agents are workspaces. Deleting one scrubs its files. |
| Keep secrets out of `spec` | Specs are journalled verbatim |

The journal is free audit for your kind: `basera events stats --resource notebooks` shows every
change and who made it.

**Compatibility.** A served version can't change its kind or scope. Add a new version to the
`versions` list instead. Deleting a definition is refused while objects of its kind exist.

## 5. Add a tool

Tools are the verbs agents get. Adding one touches four places, and the MCP server, `GET .../tools`
and `basera tool` all pick it up automatically.

```mermaid
flowchart LR
    T1["1 · catalogue<br/>basera-api/src/tools.rs"]:::cp --> T2["2 · dispatch<br/>basera-server/src/agents/tools.rs"]:::cp
    T2 --> T3["3 · driver work<br/>if it runs in the sandbox"]:::dp
    T2 --> T4["4 · tests<br/>agents_tests.rs with the fake runtime"]:::star

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

1. **Catalogue.** Append a `Tool` to `catalog()` with its name, title, description and input
   schema. `needs` says what the runtime must support (`Workspace`, `Exec`, `Processes`,
   `Interpreter` or `Display`). Tools that run in the daemon against the workspace work on every
   runtime. A `Display` tool is listed only for an agent with a display.
2. **Dispatch.** Add an arm to `dispatch()`. Parse input into a struct with
   `#[serde(deny_unknown_fields)]`, so typos are `422` and not silently ignored. Return JSON.
   - **Journal side effects.** Record anything the tool changes with `mgr.journal(...)`.
     `tool_call` and `tool_result` are recorded for you.
   - **Denials.** Report a denial Basera observes as `policy_denied` with the layer, using
     `check_fs` for paths.
3. **Driver work.** If the tool needs something new from the sandbox, add a method to `Isolator`
   with a default that returns `PlatformError::Unsupported`, and a capability flag, so other
   drivers keep compiling and don't advertise the tool.
4. **Tests.** Test the tool end to end through the router with the fake runtime in
   `crates/basera-server/src/agents_tests.rs`. These run on every OS. Add a real-sandbox case to
   `crates/basera-exec/tests/light.rs` if the driver changed.

Keep tool names and fields compatible with the hosted sandbox catalogue where one exists, and
make new fields optional. Clients written against an older daemon must keep working.

## 6. Add a sandbox driver

A driver turns an agent into an isolated place to run programs. The Light runtime
(`crates/basera-linux/src/light`) is the reference implementation.

```rust
#[async_trait]
pub trait Isolator: Send + Sync {
    /// What this driver can do on this host. `unavailable: Some(reason)` disables it with a reason.
    fn capabilities(&self) -> RuntimeCapabilities;
    /// Start a sandbox for `agent` with `workspace` at /workspace, under `spec`'s policy layers and limits.
    async fn create(&self, agent: &AgentRef, workspace: &Path, spec: &SandboxSpec) -> Result<WorkerId, PlatformError>;
    /// Run one program. Stream output to `io.sink` and honour `io.signals`, `limits.timeout` and `limits.max_output`.
    async fn exec(&self, worker: &WorkerId, spec: &ExecSpec, limits: ExecLimits, io: ExecIo) -> Result<ExecOutput, PlatformError>;
    /// Run a Python cell in the persistent context `req` names, streaming what it produces to `sink`.
    async fn interpreter_run(&self, worker: &WorkerId, req: &InterpreterRequest, sink: Option<InterpreterSink>) -> Result<InterpreterOutput, PlatformError>;
    /// Tear the sandbox down. Nothing it started may survive.
    async fn stop(&self, worker: &WorkerId) -> Result<(), PlatformError>;
    async fn stats(&self, worker: &WorkerId) -> Result<SandboxStats, PlatformError>;
}
```

```mermaid
flowchart LR
    RC["RuntimeClass<br/>spec.driver: yours"]:::cp --> BOOT["baserad bootstrap<br/>runtimes map"]:::cp
    BOOT --> MGR["agent manager"]:::cp
    MGR -->|"create · exec · stop"| DRV["your Isolator"]:::star
    DRV --> ISO["your isolation<br/>gVisor · microVM · remote"]:::dp
    DRV -->|"capabilities()"| ST[("RuntimeClass status")]:::store

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

What the manager expects of a driver:

| Contract | Detail |
|---|---|
| Report isolation honestly | `Isolation::AccessControl` (shared kernel, single tenant: the manager serves only `host.owner_tenant`) or `TenantBoundary` |
| Enforce every layer | `spec.layers` holds platform, tenant and agent separately. Enforce their intersection, not just the agent layer. `basera_policy::effective` computes it if your mechanism can't stack. |
| Fail closed | If the host can't provide what `spec` asks (a Landlock ABI, resource limits), return an error from `create`. Don't silently run with less. |
| Tell setup failures from exits | Fill `ExecOutput::setup_failure` when the program never started. Errno 13 or 1 means a denial. |
| Kill whole trees | A timeout or `stop` must not leave descendants running |
| Use the gateway | If `capabilities().egress`, mount `spec.egress_socket` and route proxy traffic to it. Otherwise give the sandbox no network at all. |
| Be restart-safe | After a daemon restart the manager marks running agents suspended and calls `create` again. Don't depend on in-memory state surviving. |

To register it:
1. Implement the trait in a crate of your own, or under `basera-linux`.
   [`examples/custom-runtime`](../examples/custom-runtime) is a skeleton crate to copy, built and
   tested with the workspace.
2. Add it to `bootstrap::runtimes()` in `crates/baserad/src/bootstrap.rs` under a driver name.
   Bootstrap creates its `RuntimeClass` and publishes its capabilities.
3. Point an `AgentClass` at it with `runtimeClass: NAME`.

To test it:
- Run the manager's behaviour against a fake (`agents_tests.rs` shows the shape).
- Add real-sandbox tests that skip with a reason when the host lacks the feature, like
  `crates/basera-exec/tests/light.rs`.
- Run `scripts/e2e.sh` against an `AgentClass` that uses your driver.

**Two drivers to learn from.**
- **Light** (`basera-linux/src/light`): host kernel, descriptor-passing zygote.
- **gVisor** (`basera-linux/src/gvisor`): framed zygote, policy as mounts, and `checkpoint` and
  `restore` for suspends that keep memory.

Optional trait methods default to `Unsupported`, and a capability flag advertises each: `freeze`
and `thaw` (`capabilities().freeze`), `checkpoint` and `restore`
(`capabilities().checkpoint == Checkpoint::Memory`), `pty` for terminals (`pty`), `pipe` for
pipe attach (`pipes`: the program's stdio as byte streams, with backpressure, and killed when
the handle's `signals` sender is dropped), `connect_port` for shared ports and port tunnels
(`ports`), and the interpreter context calls. `resize` applies new limits to a
running sandbox and says which took effect (default: none, until the next start); `exited` and
`exit_reason` (`OOMKilled` or `exited`) let the manager notice a sandbox that died. A runtime whose
checkpoints keep processes reports each exec's id through `ExecIo::started`, lists the commands
a restored sandbox still runs in `surviving`, and follows one again with `reattach`; background
processes then survive a suspend (both default to none). A warm slot is created with
`SandboxSpec.background` and given `foreground` when an agent claims it; a driver that can, runs
it at its lowest CPU priority in between (both default to doing nothing). `files` hands the
daemon a `WorkspaceFiles` that writes, truncates, moves and removes workspace paths from inside a
running sandbox, for a runtime whose kernel wouldn't otherwise notice changes made on the host
(gVisor's file watchers); the default, `None`, has the daemon make them on the host.

`display` serves the display calls and tools (RFC-0010) for a driver whose
`capabilities().display` is true, which then honours `SandboxSpec.display`. It takes one
`basera_api::display::Op` and returns the `Reply` the sandbox wrote. The daemon checks the reply
and re-encodes it, so a driver passes it on as is. A sandbox without a display answers `Status`
with `enabled: false`, and anything else with the error code `not_enabled`. A driver need not
write its own: it can start `basera-display` (`--width`, `--height`, `--x-server`) anywhere it
finds Xtigervnc and a private `/tmp`, and pass each `Op` to it as one JSON line
(`basera_api::display::Request`), reading one `Reply` line back.

`watch` serves `files/watch`. It streams a directory's changes, whether made inside the sandbox
or through `files`. It ends with `Overflow` if changes were lost, `Stopped` if the directory went,
and `Suspended` before a checkpoint. The default is `Unsupported`: the API answers 501 and clients
poll instead.

Named snapshots (ADR-049) use the same methods. A snapshot of a running agent calls `checkpoint`
and then `restore` on the same agent, which must return the same `WorkerId`; the death watcher
ignores the stop in between. A fork calls `restore` with another agent's checkpoint, under the
new agent's uid and workspace, so a checkpoint must not depend on the paths or ids it was taken
with. A driver without `freeze` has its files read while the agent runs.

### Accelerator drivers

Agents ask for devices by class (`resources.accelerators: {"nvidia.com/gpu": 1}`). Everything
above the driver works by class and count: the API, the router's placement, capacity, chunk
labels, metrics and `basera doctor`. A vendor is one implementation of `Accelerator`
(`crates/basera-platform/src/accelerator.rs`), beside the runtimes:

```rust
pub trait Accelerator: Send + Sync + std::fmt::Debug {
    /// The class it serves, as agents ask for it: `nvidia.com/gpu`.
    fn class(&self) -> &str;
    /// The devices the host gave this daemon that it may hand out.
    fn discover(&self) -> Result<Vec<Device>, String>;
    /// The host's driver version, as the compatibility lists name it.
    fn driver_version(&self) -> Result<String, String>;
    /// `Ok` when `runsc` can drive devices under driver `driver`, else why not.
    fn supports(&self, runsc: &Path, driver: &str) -> Result<(), String>;
    /// Adds what `devices` need to a sandbox's OCI spec and to its runsc's global flags.
    fn attach(&self, devices: &[Device], spec: &mut Value, args: &mut Vec<String>) -> Result<(), String>;
    /// What a checkpoint of a sandbox holding `devices` must match to restore.
    fn stamp(&self, devices: &[Device]) -> Stamp;
}
```

| Contract | Detail |
|---|---|
| Find only what you were given | `discover` returns the devices the host, a device plugin or a DRA claim gave this daemon. A `Device` carries an `id`, its `model` and `memory` (for chunk labels) and the CDI edits that attach it; `basera_platform::cdi` reads specs and applies edits |
| Refuse unknown drivers | `supports` checks the driver against the list the gVisor proxy for your devices was built for. A device is offered only under a runsc that passes: the current one, else the previous one (`DriverAging`), else none (`AcceleratorsUnavailable` with your reason) |
| Attach through gVisor's proxy | `attach` adds device nodes, mounts and environment to the spec, and the flag that turns your proxy on. Never a flag that lets an unsupported driver through |
| Whole devices | The `Inventory` reserves specific ids per agent and gives them back when its sandbox is gone: your driver never decides who holds what |

To add a vendor, copy [`examples/custom-accelerator`](../examples/custom-accelerator) (a working
driver for any CDI-described class, built and tested with the workspace), fill in its three
`YOUR VENDOR` places, and add it to `accelerator_drivers()` in `crates/baserad/src/bootstrap.rs`.
Test it as the NVIDIA driver is tested (`crates/basera-linux/src/gvisor/nvidia.rs`): fixture
CDI specs, a fake `runsc` script that prints the supported list, and the manager's behaviour
against a fake driver in `crates/basera-server/src/agents_tests.rs`.

## 7. Add a host probe

Probes make the real call and report what happened. They never infer from version numbers
(ADR-011). Add a function to `crates/basera-linux/src/probe.rs` that returns
`Probe::new(name, ProbeStatus::{Ok, Disabled, Missing, Unknown, Unsupported}, detail)`, and add
it to the report. A probe that can disturb the host (namespaces, mounts) must run in a forked
child, and the detail should tell the operator how to fix a `Disabled` result.

## 8. Cluster plugins and webhooks

In cluster mode the routers call out over HTTP at a few points, so identity, billing and
orchestration stay in your systems. Hooks run on lifecycle changes, never on a tool call
(authentication answers from a cache). Configure them in the router's `--plugins` file (Helm:
`cluster.plugins`); [REFERENCE.md](REFERENCE.md#router-flags) has the router's flags. Plugin
protocols carry `apiVersion: basera.dev/v1`, and every verify and admission webhook must set
`url`, `timeout`, `fail_mode` (`open` or `closed`) and `cache_ttl`; none has a default.

```mermaid
flowchart LR
    C["caller<br/>token or JWT"]:::star --> R["router"]:::cp
    R -->|"TokenReview<br/>cached for cache_ttl"| AU["verify webhook<br/>or OIDC jwks_url"]:::star
    R -->|"AdmissionReview<br/>create · start"| AD["admission webhook"]:::star
    R -->|"place, then forward"| CH["chunk"]:::dp
    R -->|"lifecycle events with each change<br/>audit shipped by chunks"| PG[("Postgres")]:::store
    PG -->|"CloudEvents batches<br/>signed · in order"| EV["event and audit receivers"]:::star
    R -->|"ScaleRequest<br/>from the controller"| SC["scale webhook"]:::star

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

| Point | Request | Answer |
|---|---|---|
| Authenticator: OIDC/JWT (`[[auth.oidc]]`) | Verified locally against `jwks_url`, with `issuer`, `audience` and `tenant_claim` (default `tenant`); `admin_claim`/`admin_value` mark platform admins; `audit_claims` copies claims into audit events | — |
| Authenticator: verify webhook (`[[auth.webhook]]`) | `{kind: "TokenReview", request: {token}}` | `{response: {authenticated, tenant, name, platformAdmin, extra?}}`; `extra` (string to string) reaches audit events |
| Admission (`[[admission.webhook]]`, `actions = ["create", "start"]`; empty judges both) | `{kind: "AdmissionReview", request: {action, tenant, name, class, need, spec}}` | `{response: {allowed, reason}}` |
| Placement (`[placement] strategy`) | — | `spread` (default) or `pack`; agents and classes narrow chunks with `placement.selector` |
| Lifecycle events (`--event-webhook name=url`) | A JSON array of CloudEvents, `type: dev.basera.agent.<kind>`, `data: {id, at, tenant, name, uid, epoch, kind, phase, chunk, pool, reason}`, in order, at least once | Any 2xx. Drop duplicates by `id`. |
| Audit trail (`--event-webhook-audit`; a daemon's `[[audit.sinks]] kind = "webhook"`) | A JSON array of CloudEvents, `id: <uid>:<seq>`, `data: {agent, uid, tenant, seq, principal: {id, kind, extra}, detail}`, in order, at least once | Any 2xx. Drop duplicates by `id`. |
| Pool scaling (`--pool-scale pool=webhook:url,…`) | `{kind: "ScaleRequest", pool, replicas, add, remove}` | Any 2xx; start `add` chunks, delete the ones in `remove` |

Event, audit and scale webhooks are signed when a secret is set, the [Standard
Webhooks](https://www.standardwebhooks.com) way: `webhook-id`, `webhook-timestamp` and
`webhook-signature: v1,<base64 HMAC-SHA256 of "id.timestamp.body">`, the key being the secret
(base64-decoded when written `whsec_<base64>`). Verify it, and refuse old timestamps, before
acting, above all on a `ScaleRequest`, which names chunks to delete. `examples/_shared/webhooks.py`
does both.

Each hook has a runnable example to start from: [auth-webhook](../examples/auth-webhook),
[admission-webhook](../examples/admission-webhook), [event-receiver](../examples/event-receiver),
[audit-receiver](../examples/audit-receiver) and [scale-webhook](../examples/scale-webhook).

## Building and testing

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace                # every OS, using the fake runtime for agent flows
scripts/linux-test.sh                 # Linux container: tests, real sandboxes as root and uid 1000, doctor
scripts/e2e.sh target/debug           # a real daemon and CLI: languages, isolation, egress, MCP, journal
```

| Rule | Why |
|---|---|
| No `unwrap()` outside tests | `thiserror` in libraries, `anyhow` only in binaries |
| `basera-exec` stays synchronous, single-threaded and small | It runs between `fork` and `execve` with privileges in hand |
| The daemon's `pre_exec` may only `dup2` | Anything else between `fork` and `exec` in a multithreaded process can deadlock |
| Tests that need a kernel feature skip with a printed reason | CI and laptops differ. A silent pass hides a missing feature. |
| Record decisions in [DECISIONS.md](DECISIONS.md) | The next contributor needs the why, not just the what |

See [CONTRIBUTING.md](../CONTRIBUTING.md) for commits and pull requests.
