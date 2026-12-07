# RFC-0001: Basera core model

Status: Partially implemented, from 0.1.0; accepted for Phase 1 (2026-11-29). Where the code differs, the ADRs in
[DECISIONS.md](../DECISIONS.md) record what was built. API group `basera.dev/v1alpha1` (domain is a
placeholder, see Q1).

**As built, in short.**
- **Kinds:** Agent, AgentClass, RuntimeClass, Policy, Quota, RegistryCredential (ADR-046) and ResourceDefinition. `Tenant`, `Pool`,
  `Snapshot` and `ToolSet` were not built (pools are a cluster-mode concept, ADR-039).
- **Fields:** AgentClass uses `image` (ADR-034), plus `suspendAfter`, `restartPolicy`, `env`,
  `wakeOnCall` and `placement`.
- **Lifecycle:** the phase table also has `Frozen` (ADR-026).
- **Tools:** served as `POST …/agents/{name}/tools/{tool}` and `GET …/tools`, not separate `/exec`,
  `/fs` or `/processes` routes. The 14-tool catalogue is compiled in.
- **Drivers:** `Isolator` has `interpreter_run`, `freeze`/`thaw` and `checkpoint`/`restore`. There
  are no `Authorizer` or `KeyProvider` traits, and `Authenticator` exists only as a router plugin
  (ADR-041).
- **Journal:** no blob spill or retention; exec output is clipped to 4 KiB in the entry.
- **Snapshots and fork:** named snapshots live under an agent (`POST …/agents/{name}/snapshots`,
  `…/rollback`), and a fork is a create with `spec.from`, not `POST …/fork`; no `atSeq` yet
  (ADR-049, [SNAPSHOTS.md](../SNAPSHOTS.md)).
- **Milestones:** M-numbers below are this RFC's original plan; [PLAN.md](../PLAN.md) has the
  current ones.

## Summary

Basera runs AI agents in isolated, suspendable sandboxes on one machine, and later on many. The core
is deliberately small. It has one resource model: every object has the shape
`{apiVersion, kind, metadata, spec, status}` and is served through one generic API. It has one
append-only journal that is the source of truth for state, audit, watch, replay and fork. It has one
layered, deny-by-default policy model. Everything that touches the operating system sits behind
seven driver traits. Sandbox tiers, networking, storage, identity and keys all live there, and the
core never calls the OS directly.

New behaviour arrives the way it does in Kubernetes: a new kind (`ResourceDefinition`) with a
controller that watches it, or a new driver. Built-in kinds go through the same generic store and
API as extension kinds, so the extension path is exercised by the core itself rather than being
documented and untested.

## Problem

Hosted agent sandboxes typically run on a Kubernetes cluster. That doesn't help an agent on a
developer laptop or a single bare-metal box. Sandbox APIs also tend to serialise work per sandbox,
so `exec` fails or waits while another process runs. We want one runtime that:

- runs locally and in the cloud behind the same MCP tool surface;
- suspends idle agents and resumes them on demand;
- enforces tenant isolation from the start rather than as a label;
- can be open-sourced, so its concepts must stand on their own without any vendor's control plane.

The last point is what this RFC is mostly about. An imperative daemon with a fixed set of endpoints
works for Phase 1. It also turns every later feature (new tier, new tool, new policy source) into a
core change. A resource model with drivers is what let Linux and Kubernetes grow without their cores
growing. We copy the shape and leave out the distribution: no etcd, no cluster, no scheduler in
Phase 1.

## Goals and non-goals

Goals for Phase 1:
- Linux, single node.
- Light tier (Landlock) and Tier 1 (gVisor).
- The core model below, implemented for real, with extension kinds working end to end.
- MCP parity with an existing hosted sandbox tool catalogue (protocol v3).

Non-goals for Phase 1. The seams below are kept, but none of these is built:
- Tier 0 (Wasm/V8) and Tier 2 (microVM).
- macOS and Windows backends.
- Multi-node and teleport.
- A Kubernetes controller.
- GPUs and billing.
- Out-of-process driver plugins and admission webhooks.

## Requirements

### Functional

| ID | Requirement |
|---|---|
| F1 | Every kind supports `get`, `list`, `apply` (create or update), `delete` and `watch` through one generic API at `/apis/{group}/{version}/{plural}[/{name}]`. |
| F2 | An object's tenant is taken from the authenticated principal. A `metadata.tenant` in the body that differs from the principal's tenant is rejected with `403`. |
| F3 | Agents are addressed by `(tenant, name)`. `metadata.uid` (UUIDv7) distinguishes an agent that was deleted and recreated under the same name. |
| F4 | `Agent` exposes these subresources: `exec`, `processes`, `fs`, `events`, `fork` and `snapshots`. Concurrent `exec` and `process` calls on one agent are independent; at least 10 run in parallel. |
| F5 | A request to an agent that is not running restores it onto a free worker first. If no worker is free, the request waits in a bounded per-pool queue with a timeout. Requests to running agents never enter that queue. |
| F6 | Every write to a resource and its journal event commit in one transaction. Every tool call and result, file write, process start and exit, network decision, policy denial, authorization decision and lifecycle change is a journal event. |
| F7 | Effective access = platform ∩ tenant ∩ agent policy, applied in that order, and no layer can widen an earlier one. A test proves the agent layer can't re-grant what the tenant or platform layer removed. |
| F8 | A `ResourceDefinition` registers a new kind with a JSON Schema per version. Its objects are validated, stored, journalled and watchable with no core change. |
| F9 | The MCP server serves a hosted sandbox tool catalogue (protocol v3, 14 tools: `exec`, `fs_*`, `process_*`, `interpreter_run`), with identical names and schemas (as built: compiled in, ADR-003). `tools/list` omits tools the agent's runtime reports as unsupported. |
| F10 | A runtime whose isolation is `access-control` (the Light tier) is refused for any agent whose tenant differs from `host.ownerTenant`, and for any pool shared between tenants. |

### Non-functional

Numbers are labelled **[measured]**, **[target]** (a commitment to verify in the named milestone) or
**[estimate]**.

| ID | Property | Number |
|---|---|---|
| N1 | Light tier cold start, `exec` of `true` on a new agent | p50 < 50 ms [target, measured in M2] |
| N2 | gVisor resume of a suspended agent | p50 < 1 s on a dev box [target from brief, M4] |
| N3 | Routing overhead for a running agent, excluding the tool's own work | p50 < 2 ms [target, M4] |
| N4 | Phase 1 scale ceiling | 1,000 agent records, 100 running, 20 tool calls/s aggregate per node [target]. See the journal arithmetic below. |
| N5 | Daemon footprint at idle | RSS < 50 MB [target, M0] |
| N6 | Authorization | Fail closed: any authenticator or authorizer error denies. No cache in Phase 1 (Q4). |
| N7 | Journal durability | An acknowledged write survives process crash and power loss: SQLite WAL with `synchronous=FULL` [decision]. The cost is measured in M1 (Q5). |
| N8 | Isolation | Two-tenant suite (M5): no file, process, network or snapshot visibility across tenants, including after a worker is scrubbed and reused. |
| N9 | Portability | The workspace compiles for Linux, macOS and Windows. Non-Linux drivers return `Unsupported` with a message. |

## Proposal

### High-level shape

```mermaid
flowchart LR
    C["clients<br/>CLI · SDK · MCP"]:::star
    subgraph D["baserad"]
      A["API server<br/>generic resources + subresources"]:::cp
      I["identity<br/>authn · authz · quotas"]:::cp
      R["router<br/>claim · park · resume"]:::cp
      K["controllers<br/>agent · pool · snapshot · idle"]:::cp
    end
    S[("store<br/>resources + journal<br/>SQLite WAL")]:::store
    subgraph DR["drivers"]
      RT["Isolator + Snapshotter<br/>light · gvisor"]:::dp
      NP["NetPolicy<br/>netns + egress gateway"]:::dp
      FS["FsPolicy<br/>workspace · scrub"]:::dp
    end
    W["sandboxes"]:::dp
    C -->|"PAT"| A
    A --> I
    A --> R
    A -->|"txn: object + event"| S
    S -->|"watch"| K
    K --> RT
    R --> RT
    RT --> W
    NP --> W
    FS --> W

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

Clients write desired state. Controllers watch the journal and drive drivers until observed state
matches. Imperative calls (`exec`, `fs`) are subresources that go through the router to the agent's
sandbox, and they are journalled the same way.

### Resource envelope

```yaml
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata:
  tenant: acme            # set by the server from the principal (F2)
  name: researcher
  uid: 0193a6d2-...       # UUIDv7, server-assigned
  generation: 3           # bumps on spec change
  resourceVersion: "1842" # journal sequence of the last write, used for optimistic concurrency
  labels: {team: search}
  createdAt: ...
  updatedAt: ...
spec: {}                  # desired; written by clients
status: {}                # observed; written only by controllers
```

`apply` with a stale `resourceVersion` returns `409`. Clients never write `status`; the API
ignores it on apply.

### Core kinds

| Kind | Scope | Purpose | Key spec fields |
|---|---|---|---|
| `Tenant` | platform | Hard isolation boundary: quotas, allowlist, policy source | `quotas{agents, running, snapshotBytes}`, `egress.allowHosts[]`, `authz{opaPackage}` |
| `RuntimeClass` | platform | A configured driver | `driver: light\|gvisor`, `minLandlockAbi`, `config{}`. Status carries driver-reported `isolation` and `capabilities` |
| `AgentClass` | tenant | Template for agents | `runtimeClass`, `rootfs` (local OCI layout or directory), `resources{cpu, memory}`, `policy`, `idleTimeout` |
| `Agent` | tenant | The durable agent: identity, workspace, state | `class`, `state: Running\|Suspended`, `policy` (agent layer), `resources` |
| `Pool` | platform or tenant | Warm workers for one runtime class | `runtimeClass`, `size`, `queue{max, timeout}`, `tenant` (dedicated pools only) |
| `Snapshot` | tenant | A checkpoint of an agent at journal position N | `agent`, `agentUid`, `atSeq`. Status: `ref`, `bytes`, `encryption.keyId` |
| `Policy` | platform, tenant or agent | One layer of filesystem and network rules | `fs[]{path, access}`, `net[]{proto, port, host}` |
| `ResourceDefinition` | platform | Registers an extension kind | `group`, `kind`, `plural`, `scope`, `versions[]{name, schema}` |
| `ToolSet` | platform | Maps MCP tool names to handlers | `tools[]{name, inputSchema, outputSchema, handler}` |

`Worker` is not a user-facing kind. It's an internal record in the store, much as a Kubernetes Node
is rarely touched by users.

Two rules carry most of the safety:

- **Isolation is reported by the driver, never configured.** `RuntimeClass.status.isolation` comes
  from the driver's `capabilities()`. A config typo can't turn the Light tier into a tenant
  boundary. F10 checks this field, not the driver's name, so a future tier inherits the rule.
- **`spec.state` and idle suspend are separate.** `Running` means "available": the idle controller
  may park the agent (`status.phase: Suspended`), and the next request resumes it. `Suspended` means
  parked by its owner: requests return `409 agent_suspended` until the owner sets `Running`.

### Agent lifecycle

```mermaid
flowchart LR
    CR["Created"]:::cp --> RU["Running"]:::dp
    RU -->|"idle or spec.state Suspended"| SG["Suspending"]:::cp
    SG --> SU["Suspended"]:::store
    SU -->|"request or spec.state Running"| RE["Resuming"]:::cp
    RE --> RU
    RU -->|"driver error"| FA["Failed"]:::star
    CR -->|"start fails"| FA
    SG --> FA
    RE --> FA
    FA -->|"retry"| RE
    CR --> DE["Deleted"]:::store
    RU --> DE
    SU --> DE
    FA --> DE

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

Every transition outside these edges is rejected, and M1 tests the full table. `Deleted` is
terminal and keeps the uid's journal for audit until retention expires.

### API

| Call | Path |
|---|---|
| Generic CRUD and watch | `GET/PUT/DELETE /apis/{group}/{version}/{plural}[/{name}]`, `GET ...?watch=true&resourceVersion=N` (SSE) |
| Run and wait | `POST /apis/basera.dev/v1alpha1/agents/{name}/exec` |
| Processes | `POST/GET .../agents/{name}/processes[/{id}[/logs]]`, `DELETE .../processes/{id}` (signal) |
| Files | `GET/PUT/DELETE .../agents/{name}/fs/{path}`, `POST .../fs:move` |
| Status (controllers) | `PUT /apis/{group}/{version}/{plural}/{name}/status` |
| Journal | `GET /apis/{group}/{version}/{plural}/{name}/events?since=N[&watch=true][&uid=U]` (every kind; `uid` reads a deleted object) |
| Fork | `POST .../agents/{name}/fork` with `{newName, snapshot?, atSeq?}` |
| MCP | `POST /mcp/agents/{name}` (streamable HTTP) |
| Health | `GET /healthz`, `GET /doctor` |

Paths carry no tenant, because the tenant is always the principal's. Cross-tenant administration is
out of scope for Phase 1. The CLI uses the same API over a Unix socket that only the daemon user can
open. Remote clients use rustls TCP.

### Journal

One SQLite table holds every event. Each event carries a global `seq`, which serves as
`resourceVersion` and watch cursor, and a per-object `object_seq` that is gapless (for agents, the
per-agent sequence the brief asks for). Payloads over
4 KiB (stdout, file contents) go to a content-addressed blob file under
`blobs/<tenant>/<sha256>`, and the event keeps the hash. UPDATE and DELETE on the events table are
rejected by triggers. Retention is a background delete by age, the only path allowed past the
trigger.

Arithmetic at the N4 ceiling: 20 tool calls/s produce about 2 events each, so 40 events/s, which is
3.5 M events/day. At about 500 B per row that's about 1.7 GB/day of rows [estimate], before blobs.
A retention window is therefore a Phase 1 requirement, not an optimisation. The proposed default is
7 days, about 12 GB (Q3).

Measured in M1 (`crates/basera-store/examples/journal_bench.rs`, one event per transaction, WAL,
`synchronous=FULL`):

| Host | Events/s | p50 | p99 |
|---|---|---|---|
| Apple M4 Pro SSD, macOS, `fullfsync=ON` | 253 | 4.0 ms | 6.0 ms |
| Docker Desktop Linux VM (virtio disk; flush semantics unverified) | 6,808 | 0.08 ms | 0.55 ms |

Without `fullfsync`, macOS reported 23,507 events/s, because its `fsync` leaves data in the drive
cache. The store therefore turns `fullfsync` on for macOS. The real-disk worst case is about 6× the
N4 requirement, not the "well over" this RFC first estimated. Group commit is the first lever if a
host falls short. It still needs a measurement on a real Linux host.

The ceiling: one SQLite writer on one node. The first change past it is batching the journal writer
(group commit). After that comes sharding the journal per tenant. Neither changes the API.

### Policy layers

| Tier | How the intersection is enforced |
|---|---|
| Light | The kernel does it. `basera-exec` applies three stacked Landlock rulesets (platform, tenant, agent) before `execve`. Landlock only narrows, so stacking *is* intersection. |
| gVisor | `basera-policy` computes the intersection, which becomes OCI mounts (read-only where needed). Sandboxes have no network (`--network=none`); egress goes through the daemon's gateway. runsc is not separately Landlock-confined: the Sentry is the boundary. |
| Wasm (later) | The computed intersection becomes preopens and a `socket_addr_check` [measured in PoC: all 14 escape attempts denied, per-address allowlist works]. |

The computed intersection is tested with a property test: the effective policy is a subset of each
layer. The platform layer always denies the daemon's state directory, its socket, `/home`, and
cloud metadata (169.254.169.254). Neither tenants nor agents can edit the platform layer.

Network rules have two parts:
- **Port rules** (`proto`, `port`) are enforced by Landlock where the ABI allows and by the netns.
- **Host rules** (`host`) are enforced only by the egress gateway. Landlock and the kernel see IPs,
  not names.

The Wasm PoC showed one trap for port rules: a client `connect` implies an ephemeral bind first, so
every driver must allow ephemeral bind when a connect rule exists.

### Drivers

These are Rust traits in Phase 1. Each has a `capabilities()` method that `basera doctor` prints and
the API uses to gate features: for example, `tools/list` omits `exec` for a runtime that reports
`exec: false`.

| Trait | Methods | Phase 1 implementations |
|---|---|---|
| `Isolator` | `create, start, exec, stop, destroy, stats` | `light`, `gvisor` (Linux). Stubs return `Unsupported`. |
| `Snapshotter` | `checkpoint(agent) -> SnapshotRef, restore(ref, worker)` | `runsc`. Light reports `checkpoint: filesystem-only`. |
| `NetPolicy` | `attach(agent, policy), detach(agent)` | netns + egress gateway |
| `FsPolicy` | `apply(agent, layers), mount_workspace(agent), scrub(worker)` | Landlock + bind mounts |
| `Authenticator` | `authenticate(token) -> Principal` | static tokens, HTTP token introspection (URL from configuration) |
| `Authorizer` | `authorize(input) -> Decision` | OPA HTTP (`POST /v1/data/<package>`) |
| `KeyProvider` | `wrap(dek), unwrap(blob)` | file master key |

Out-of-process drivers (gRPC on a Unix socket, as Kubernetes did with CRI and CSI) are the
intended Phase 2 extension. Phase 1 keeps the trait boundary clean enough to put a gRPC shim behind
it. It does not ship the shim, because nothing in Phase 1 needs a third-party driver.

### Extension

- **New kinds.** A `ResourceDefinition` registers `{group, kind, plural, scope, versions[].schema}`.
  Its objects get validation, storage, journalling, watch and authz checks (on
  `resource_type = plural`) with no core change. An extension controller is any process with a PAT
  that watches the kind and writes `status`. Built-in kinds register through the same table at
  startup, with Rust controllers.
- **New tools.** A `ToolSet` maps MCP tool names to handlers. Phase 1 ships two handler types:
  - `builtin`: the 14 cloud tools, bound to the agent's `Isolator`;
  - `command`: runs a fixed program inside the agent's sandbox with the validated arguments as JSON
    on stdin. It goes through `exec`, so it gets the same policy and journalling.

  A new tool is therefore a `ToolSet` object, not a daemon release.

## Alternatives considered

| Option | Why not |
|---|---|
| Build on Kubernetes (CRDs, kubelet, runsc RuntimeClass) | It needs a cluster on every laptop: k3s alone idles at several hundred MB [estimate], against N5's 50 MB. The single-node, offline use case is the point. The resource shape stays close enough to Kubernetes that a later controller can mirror objects one to one. |
| Imperative RPC API (Docker-style endpoints) | Simpler for M0, but suspend and resume become ad-hoc state on the side, and every extension is a new endpoint in the core. We keep imperative calls only where they are inherently imperative (`exec`, `fs`), as subresources. |
| etcd or an embedded KV store instead of SQLite | etcd is another process to run and secure. A KV store loses SQL for journal queries (per-agent ranges, retention, audit filters). SQLite is one file with WAL and a well-known failure model. |
| Driver plugins as dynamic libraries | Rust has no stable ABI, and a crashing plugin takes the daemon with it. |
| Driver plugins as Wasm components | Sandboxed, but drivers need host privileges (namespaces, cgroups, runsc). |
| Out-of-process gRPC drivers | Proven by CRI, CNI and CSI, and chosen for Phase 2. Deferred because no Phase 1 driver is third-party. |
| Agent as a process (no durable record) | It can't survive suspend, fork or a daemon restart. The brief's actor-as-record model is kept, under the name `Agent`. |
| Hostname policy in Landlock or WASI | Neither sees names [measured in PoC: the WASI socket check receives only IPs]. Hostname rules live in the egress gateway. |

## Compatibility

There are no existing callers. The constraints are about the future:

- **MCP surface.** It must stay identical to the hosted catalogue at protocol v3. As built, the
  14 tools are compiled in (`basera_api::tools::catalog()`) and kept identical by hand; no external
  file is read (ADR-003).
- **API versioning.** `v1alpha1` carries no compatibility promise. Objects are stored with their
  `apiVersion`, so a `v1beta1` can add conversion without rewriting rows.
- **Storage.** Embedded, numbered SQL migrations, forward only, applied at startup inside a
  transaction. A daemon refuses to start against a schema newer than it knows, so a downgrade fails
  loudly rather than corrupting data.
- **Rolling updates.** Phase 1 is a single daemon per host, so there are never two versions writing
  at once.

## Risks and trade-offs

- **The resource model costs more up front than an imperative daemon.** Mitigation: generic CRUD is
  written once, and M1 builds it with the store.
- **Driver-reported isolation trusts the driver.** Drivers are compiled in during Phase 1, so this is
  trusting our own code. Out-of-process drivers in Phase 2 will need signed capability claims or a
  platform allowlist.
- **Journal growth (see the arithmetic above).** Retention is mandatory, and blobs need a
  reference-counted sweep.
- **Tier 1 needs root** (runsc checkpoint and restore, cgroups). The daemon runs as root on Tier 1
  hosts. runsc is not separately Landlock-confined, and the egress gateway runs inside the daemon
  (ADR-006, ADR-023). Light-only hosts run unprivileged.
- **Landlock gaps.** Before ABI 9 (`ResolveUnix`), Landlock can't stop `connect()` to pathname
  Unix sockets. The control-plane
  socket is kept out of reach by the mount namespace (it doesn't exist inside), not by Landlock.

## Open questions

| ID | Question | Proposed default |
|---|---|---|
| Q1 | API group domain. `basera.dev` is a placeholder whose ownership is unchecked. A trademark check on "Basera" is also needed before any public release. | Decide before the first public tag |
| Q2 | Admission webhooks (validate or mutate on apply) for extension policy | Phase 2. Layered `Policy` covers Phase 1. |
| Q3 | Journal retention default | 7 days, configurable per tenant |
| Q4 | Cache authorization decisions? Each OPA call adds latency on every request. | No cache in Phase 1. Measure the OPA round trip in M5. |
| Q5 | `synchronous=FULL` vs `NORMAL` for the journal | FULL. Revisit if M1 shows it misses N4. |
| Q6 | Fine-grained customer grants may come from a relationship-based system rather than OPA | `Authorizer` stays narrow enough for a second implementation. OPA only in Phase 1. |
| Q7 | What does `tools/list` return for a suspended agent: resume first, or list from the runtime class's capabilities? | From the runtime class, without resuming |

## Appendix A: example objects

```yaml
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: python-dev}
spec:
  runtimeClass: gvisor
  rootfs: {ociLayout: /var/lib/basera/images/python-3.13, ref: latest}
  resources: {cpu: "1", memory: 1Gi}
  idleTimeout: 10m
  policy:
    fs:
      - {path: /workspace, access: [read, write]}
      - {path: /usr, access: [read, execute]}
    net:
      - {proto: tcp, port: 443}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: researcher}
spec:
  class: python-dev
  state: Running
  policy:
    net:
      - {proto: tcp, port: 443, host: api.github.com}
---
apiVersion: basera.dev/v1alpha1
kind: ToolSet
metadata: {name: repo-tools}
spec:
  tools:
    - name: run_tests
      inputSchema: {type: object, properties: {path: {type: string}}, required: [path]}
      handler: {command: {program: /usr/local/bin/run-tests}}
```

## Appendix B: store schema

As built in M1 (`crates/basera-store/migrations/0001_init.sql`). `workers` and blob references
arrive with the milestones that use them (M4, M2).

```sql
CREATE TABLE resources (
  tenant TEXT NOT NULL,            -- '' for platform-scoped kinds
  api_group TEXT NOT NULL, kind TEXT NOT NULL, name TEXT NOT NULL,
  uid TEXT NOT NULL UNIQUE, api_version TEXT NOT NULL,
  generation INTEGER NOT NULL, resource_version INTEGER NOT NULL,
  spec TEXT NOT NULL, status TEXT NOT NULL, labels TEXT NOT NULL,
  created_at TEXT NOT NULL, updated_at TEXT NOT NULL,   -- deleted rows are removed; the journal keeps them
  PRIMARY KEY (tenant, api_group, kind, name)
);
CREATE TABLE events (
  seq INTEGER PRIMARY KEY,         -- global, = resourceVersion
  tenant TEXT NOT NULL, api_group TEXT NOT NULL, kind TEXT NOT NULL, name TEXT NOT NULL, uid TEXT NOT NULL,
  object_seq INTEGER NOT NULL,     -- gapless per uid
  type TEXT NOT NULL,              -- lifecycle | tool_call | tool_result | fs_write | process_start |
                                   -- process_exit | net_decision | policy_denied | authz_decision | applied | deleted
  principal TEXT NOT NULL, payload TEXT NOT NULL, at TEXT NOT NULL,
  UNIQUE (uid, object_seq)
);
```
