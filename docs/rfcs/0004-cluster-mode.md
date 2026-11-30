# RFC-0004: Cluster mode

| | |
|---|---|
| Status | Proposed; revised 2026-11-30 (pools and tenancy, no cluster credentials on chunks) |
| Builds on | RFC-0001 (core model), RFC-0003 (gVisor tier), ADR-035 (restarts), ADR-036 (gateway listener) |
| Milestone | M8b |

## Summary

Run Basera across many machines as one system, without a pod or a scheduler decision per agent,
and without adding cost to a tool call.

- **Chunks hold agents.** A chunk is a Basera daemon with a fixed size (for example 4 CPU and
  16 GiB). On Kubernetes it is a pod whose requests equal its limits, so the scheduler and the
  cluster autoscaler see real reservations. Many agents share a chunk, and the chunk admits them
  against its size, as a node does today.
- **A data-plane router wakes, creates and places.** Calls for a running agent go straight to its
  chunk. Calls for a paused, suspended or new agent go to `basera-router`. It places the agent
  on a chunk, restores or starts it, holds the request, and forwards it once the agent is ready.
- **Pools set the tenant boundary.** Chunks belong to a pool. A dedicated pool holds one tenant's
  agents and runs in that tenant's namespace; a shared pool holds several tenants' agents and is
  an explicit operator choice. A tenant's agents are placed, moved and restored only within the
  pools it may use.
- **Chunks hold no cluster credentials.** A chunk holds only its pool's secret. Leases and
  snapshot records go through routers; snapshots move with short-lived presigned URLs. Only
  routers hold the database and object-storage credentials.
- **Postgres holds the cluster's state.** Agents (with their chunk and epoch), chunks (with
  their leases) and an outbox live in Postgres, written only on lifecycle changes. A tool call never reads or writes it.
- **Snapshots make agents movable.** Agents are checkpointed to object storage on suspend and,
  optionally, on a timer. When a chunk is lost, its agents are restored elsewhere from their last
  snapshot, fenced by an epoch so an agent never runs in two places.
- **Every seam is a plug point.** Authentication, routing feeds, admission, placement, storage,
  snapshots, events and capacity each have a trait, built-in implementations, and an
  out-of-process adapter. None of them runs on the tool-call path.

A single machine keeps working exactly as it does today, with SQLite and no other dependency.

## Problem

One Basera daemon holds one machine's agents. Running more means running more daemons, and
today nothing ties them together:

| Need | Today |
|---|---|
| One address for many machines | Clients must know which daemon holds which agent |
| Resources the cluster can see | A daemon's agents are invisible to the Kubernetes scheduler, so other pods can be placed onto capacity Basera has promised |
| Surviving a lost machine | A lost machine takes its agents' workspaces and memory with it |
| Capacity that grows and shrinks | Manual |
| A tenant boundary the platform enforces | One daemon per installation or per team; nothing keeps tenants apart across many daemons |

A pod per agent solves the first three, and gives back everything Basera is fast at. A new pod
takes seconds to schedule and start, while Basera starts an agent in 33–36 ms and resumes one
with its memory in 50–59 ms (measured, PERFORMANCE.md).

## Goals and non-goals

**Goals.** Many machines behind one API. Resources visible to Kubernetes. Agents survive the loss
of a machine, up to their last snapshot. Capacity follows demand. No added work on a tool call.
Every platform-specific decision is pluggable. A tenant's agents never share a daemon with another
tenant's unless the operator puts both on a shared pool. A compromised chunk reaches nothing
beyond its own pool.

**Non-goals (v1).** Live migration of a running agent. Multi-region. Quotas that are exact across
the cluster under a race (they are checked on lifecycle changes, per tenant). Replacing the
single-node mode.

## Requirements

### Functional

| # | Requirement |
|---|---|
| F1 | One endpoint serves the agent API, MCP and the gateway protocol for every agent in the cluster. |
| F2 | A call to a running agent reaches its chunk. |
| F3 | A call to a paused or suspended agent wakes it and is then answered, if its class allows waking. |
| F4 | A call to an agent that does not exist creates it from a template, if its class allows it. Otherwise 404. |
| F5 | Create, pause, resume and delete work through the same endpoint. |
| F6 | An agent is placed on a chunk with room, and never on one without it. |
| F7 | When a chunk is lost, its agents become suspended at their last durable snapshot and wake elsewhere on the next call. A failed agent keeps the reason (`chunk lost, no snapshot`) in its row and list. |
| F8 | An agent never runs on two chunks at once. |
| F9 | Chunks register themselves, so any orchestrator can supply them. |
| F10 | Lifecycle events are delivered to external systems at least once, with an idempotency key. |
| F11 | A tenant's agents are placed, moved and restored only on chunks of a pool the tenant may use: its dedicated pool if it has one, else a shared pool its tier allows, else the create is refused. |
| F12 | A chunk refuses every call for a tenant its pool does not hold, whoever sends it. |
| F13 | A chunk holds no database or object-storage credentials, only its pool's secret. |

### Non-functional

| # | Requirement | Target |
|---|---|---|
| N1 | Added latency on a tool call to a running agent | 0 ms when an edge routes from the route feed; ≤ 1 ms p95 through `basera-router` |
| N2 | Store round trips per tool call | 0 |
| N3 | Create, chunk already warm | ≤ 60 ms p95 (one transaction + the measured 33–36 ms start) |
| N4 | Wake from a local snapshot | ≤ 80 ms p95 (one transaction + the measured 50–59 ms resume) |
| N5 | Lost chunk detected | ≤ 10 s |
| N6 | Store writes per lifecycle operation | 1 transaction |
| N7 | Wake throughput | ≥ 1,000 per second per cluster |
| N8 | Agents per cluster | ≥ 1 million records; running agents bounded by chunk capacity |
| N9 | A failing plugin | never fails or slows a tool call; lifecycle behaviour follows its declared fail mode |
| N10 | What a compromised chunk reaches | its own pool's agents and secret; nothing in Postgres; only the snapshot keys it is handed URLs for, for minutes |
| N11 | First agent of a tenant whose dedicated pool is warm | same as N3 (no pod start) |

## Design

```mermaid
flowchart LR
    C["client<br/>SDK · MCP · gateway"]:::store
    E["edge (optional)<br/>Envoy · Istio · any proxy"]:::dp
    R["basera-router<br/>wake · create · place · lifecycle"]:::cp
    K["chunk<br/>Basera daemon · many agents<br/>local NVMe"]:::dp
    P[("Postgres<br/>agents · chunks · outbox")]:::store
    S[("object storage<br/>snapshots by epoch")]:::star
    CT["controller<br/>one router at a time<br/>leases · lost chunks · headroom"]:::cp
    X["event sinks<br/>billing · audit · anything"]:::store

    C --> E
    E -->|"running agent<br/>via route feed"| K
    E -->|"anything else"| R
    C -->|"no edge"| R
    R -->|"forward"| K
    R -->|"1 txn per lifecycle op"| P
    P -->|"NOTIFY route changes"| R
    P -->|"route feed"| E
    K -->|"lease every 2 s<br/>via the router"| R
    K -->|"presigned upload"| S
    CT --> P
    P -->|"outbox"| X

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

### Components

| Component | Runs as | State | Job |
|---|---|---|---|
| Pool | A set of chunks of one size and one tenancy (`shared`, or `dedicated` to one tenant). On Kubernetes, a Deployment in a namespace: the tenant's for a dedicated pool | Its secret (hashed in Postgres) | The tenant boundary and the unit of capacity |
| Chunk | A Basera daemon. On Kubernetes, a pod in its pool | Its agents' workspaces and local snapshots on local disk; its pool's secret | Runs agents of the tenants its pool holds, admits them against its size, renews its lease through a router, uploads snapshots to presigned URLs |
| `basera-router` | Stateless, any number of replicas, in the control-plane namespace | Caches only; holds the database DSN, object-storage credentials and every pool's secret hash | Authenticates (unless an edge did), places within pools, wakes, creates, forwards, serves lifecycle calls, and serves the chunk-facing API (leases, snapshot records, presigned URLs) |
| Controller | Inside the routers, one leader at a time (Postgres advisory lock) | None | Declares lost chunks, re-places their agents, keeps headroom per pool, drains idle chunks, delivers the outbox |
| Postgres | External, or bundled for quickstarts; reachable only from routers | Pools, chunks (with leases), agents, outbox | The cluster's source of truth |
| Object storage | External (S3-compatible) or a local directory; credentials only in routers | Snapshots under `tenants/<tenant>/<agent>/` | Durable agent state |

### Pools and tenancy

```mermaid
flowchart LR
    C["clients<br/>token → tenant"]:::store
    R["routers<br/>auth · placement by pool<br/>chunk-facing API · presigning"]:::cp
    P[("Postgres<br/>routers only")]:::store
    S[("object storage<br/>tenants/tenant/agent/…")]:::star
    A["pool org-a · dedicated<br/>namespace org-a<br/>chunks hold secret A"]:::dp
    B["pool org-b · dedicated<br/>namespace org-b<br/>chunks hold secret B"]:::dp
    SH["pool shared-free · shared<br/>namespace basera-shared<br/>chunks hold secret S"]:::dp

    C --> R
    R -->|"org-a only<br/>signed with A"| A
    R -->|"org-b only<br/>signed with B"| B
    R -->|"shared-tier tenants<br/>signed with S"| SH
    R --> P
    R -->|"presigns one key"| S
    A -->|"upload with URL"| S

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

**Placement by pool.**

| Tenant has | Its agents go to | No room |
|---|---|---|
| A dedicated pool | Only that pool's chunks | 507 for that tenant; never another pool |
| No dedicated pool, and a tier that allows sharing | A shared pool's chunks | 507 |
| Neither | Nowhere | 403 `no_capacity_assigned` |

Moves (wake, resume elsewhere, a lost chunk) stay inside the pool the agent was placed in.

**Credentials and what each part can reach.**

| Part | Holds | Reaches |
|---|---|---|
| Router | Database DSN, object-storage credentials, every pool's secret hash | Everything; runs no tenant code |
| Chunk | Its pool's secret | The agents its pool holds; the router's chunk-facing API as its pool; one snapshot key per presigned URL, for minutes |
| Agent sandbox | Nothing of the cluster's | Its own workspace and the network its policy allows |

**What a compromised chunk can do**, against what a shared design would allow:

| | One secret, credentials on chunks | Pools, credentials only in routers |
|---|---|---|
| Other tenants' agents | Every agent on that chunk | Dedicated pool: none. Shared pool: that pool's agents |
| Impersonating a router | To every chunk | To its own pool's chunks |
| Postgres | Read and write everything | Nothing |
| Object storage | The whole bucket | The keys it is handed URLs for |

A chunk is still the most exposed part: it runs untrusted code as a neighbour. Dedicated pools
make that exposure one tenant's; credentials off chunks keep it from becoming the cluster's.

### Who owns what

| State | Owner | Written |
|---|---|---|
| Machine resources | Kubernetes (chunk requests) or the operator | When chunks scale |
| Pools, their tenancy and size | The operator or platform (Helm, or a `ChunkPool`) | When a tenant is onboarded or resized |
| A tenant's hard limit | The tenant namespace's ResourceQuota on its dedicated pool's pods; a quota object for shared pools | On change |
| A chunk's size | The chunk, from the downward API or config | At chunk start |
| Room inside a chunk | The chunk's admission (local, atomic), mirrored to `chunks.allocated` | On agent start and stop |
| Agent spec, phase, chunk, epoch | Postgres | Lifecycle changes only |
| Agent → chunk for routing | Caches in routers and edges | Pushed by NOTIFY, repaired on a miss |
| Chunk liveness | `chunks.lease_until` | Every 2 s |
| Durable agent state | Object storage, `tenants/<tenant>/<agent>/<epoch>-<seq>.tar`, written through a presigned URL | Suspend, and every `checkpointEvery` if set |

### Data model (sketch)

```sql
pools       (id, tenancy 'shared'|'dedicated', tenant null, secret_sha256, chunk_size jsonb,
             min_chunks, max_chunks, headroom, tiers text[])          -- tiers allowed on a shared pool
agents      (tenant, name, uid, pool_id, spec jsonb, phase, chunk_id null, epoch bigint,
             snapshot_ref null, snapshot_epoch, snapshot_seq, failure_reason null,
             version bigint, primary key (tenant, name))
chunks      (id, pool_id, labels jsonb, endpoint, capacity jsonb, allocated jsonb,
             state, lease_until timestamptz)
outbox      (id bigserial, tenant, agent, kind, epoch, payload jsonb, created_at)
```

An assignment is `agents.chunk_id` plus `epoch`; there is no separate join table in v1.

### Flows

**Tool call to a running agent.** The edge or router finds the chunk in memory and forwards. If
the chunk answers `421 agent_not_here` (the cache was stale), the router drops the entry, reads
the agent's row once, and retries. No store access otherwise.

**Create.** The router resolves the tenant's pool (placement by pool, above) and picks a chunk of
that pool from its in-memory capacity view. It then runs one
statement that inserts the agent, reserves the chunk's room only if it still fits, and writes an
outbox row. The chunk starts the agent. If the chunk refuses (507), the router releases the
reservation in the same retry transaction and tries the next candidate.

```sql
with c as (update chunks set allocated = allocated + $need
           where id = $chunk and state = 'active' and lease_until > now()
             and fits(allocated + $need, capacity) returning id)
insert into agents (...) select ... from c;      -- plus the outbox row in the same transaction
```

**Wake.** One router wins the transition with a compare-and-set on the agent row
(`phase = 'Suspended' and version = $v` becomes `Starting`, `epoch = epoch + 1`, `chunk = $chunk`,
the chunk chosen within the agent's pool). Other routers that receive calls for the same agent
wait for it instead of waking it again. The chunk restores from its local snapshot when it has
one (no download), else from a presigned GET the router issues for the exact snapshot key the
row records, so a chunk never chooses which snapshot it reads. Requests are held, single-flight,
and forwarded once the agent runs. A failed wake puts the agent back to Suspended with no chunk,
keeping its snapshot, so the next call wakes it again.

**Suspend.** The chunk checkpoints to local disk, frees memory and room, and answers. One
transaction marks the agent suspended; until the new upload is recorded the agent has no
movable snapshot, so a move waits rather than restoring an older one. In the background the
chunk packs the snapshot without following any symlink (the workspace is tenant-controlled) and
asks a router, as its pool, for an upload URL. The router checks that the chunk's pool holds the
agent at this uid and epoch and presigns a PUT for exactly
`tenants/<tenant>/<agent>/<epoch>-<seq>.tar`. The chunk uploads and reports; the router records
the reference only if uid, epoch and a newer-or-equal sequence still match. A synchronous mode
waits for the upload, per class.

**Chunk lost.** The controller finds a lease older than 10 s and marks the chunk lost. In one
transaction per batch, every agent on it gets `epoch + 1` and `phase = Suspended` at its last
durable snapshot. Agents without one become `Failed` with a reason. They wake elsewhere on the
next call.

**Fencing.** A chunk stops serving an agent when its own lease has lapsed. It also writes
snapshots under the epoch it was given, and the router records a snapshot only for the agent's
current uid and epoch. A partitioned chunk therefore cannot overwrite the state of an agent that
has moved, and cannot serve it once its lease is gone. A chunk renews its lease through a router
(as its pool); the renewal answers with the agents the cluster assigns to it, and the chunk drops
any other copy.

**Capacity.** Chunks join their pool by registering a lease with its secret, so any orchestrator
can add them. On Kubernetes, a `ChunkPool` (one per pool, in the pool's namespace) owns a
Deployment and has a scale subresource. Either an HPA or KEDA
scales it on `basera_cluster_free_*`, or the controller keeps `headroom` empty chunks per pool
itself. Creates are then served by warm chunks and never wait for a pod to be scheduled. The
controller drains idle chunks by suspending their agents before scaling down.

## Extension points

Every seam has a Rust trait, built-in implementations, and, where it makes sense, an
out-of-process adapter (gRPC over a Unix socket or HTTP), so no adopter needs to fork Basera or
write Rust.

| # | Seam | Interface | Built in | Out of process | Runs on |
|---|---|---|---|---|---|
| 1 | Authenticator | `Authenticator` | Basera tokens; trusted gateway header; OIDC/JWT | HTTP verify webhook, cached by token hash | Every call, from cache |
| 2 | Route feed | `GET /routes?watch` (versioned stream of agent → endpoint) | Consumed by `basera-router` | Any edge: an Envoy `ext_authz` or `ext_proc` service, a custom proxy | Background |
| 3 | Admission | `Admission` | Per-tenant quotas | HTTP webhook with timeout, fail mode and cache TTL | Lifecycle only |
| 4 | Wake and create policy | AgentClass fields `wakeOnCall`, `createOnCall`, `checkpointEvery`, `suspendDurability` | Wake on; create off; no timer; async | Configuration | Lifecycle only |
| 5 | Placement | `Placer`: filter, then score | Pool filter (always first, not pluggable away); power of two choices; spread; pack; label selectors; snapshot locality | gRPC scorer, opt-in | Lifecycle only |
| 6 | Cluster store | `ClusterStore` | SQLite (one node); Postgres (cluster) | None: it is the consistency core | Lifecycle only |
| 7 | Snapshot store | `SnapshotStore`: presign put and get, delete, by tenant, agent, epoch and sequence; runs in routers | Local directory (shared volume); S3-compatible | gRPC plugin over a Unix socket | Background and wake |
| 8 | Event sinks | `EventSink`, at least once, idempotency key `agent/epoch/kind` | Journal and watch stream; HTTP webhook | Any webhook or watcher | Background |
| 9 | Capacity and tenancy | Pools; chunk self-registration with the pool secret; `ChunkPool` | Kubernetes `ChunkPool` (shared or dedicated, in a namespace) with scale subresource; headroom per pool | Any orchestrator that starts a daemon with its pool's secret | Background |
| 10 | Isolator | `Isolator` (exists) | Light, gVisor | In repository | — |
| 11 | Tools | Tool registry (exists) | 14 tools | MCP and API | — |
| 12 | Custom kinds | `ResourceDefinition` and controllers (exists) | Watch streams | Any language | — |

Rules for every seam:
- **Nothing pluggable runs per tool call** except the authenticator, and it answers from a
  cache.
- **Every hook declares its timeout, fail mode (open or closed) and cache TTL.**
- **Every protocol is versioned,** and Basera refuses a version it does not know.
- **Built-ins are compiled in with static dispatch;** a plugin costs a call only where it is
  configured.

## Keeping execution fast

The hot path is a tool call to a running agent. Lifecycle operations are rarer, and background
work is off every request path.

| Path | Steps | Store calls | Plugin calls |
|---|---|---|---|
| Tool call, running agent | auth (cache) → route (memory) → chunk | 0 | 0 |
| Create | auth → admission (cache) → place (memory) → 1 txn → chunk start | 1 | 0 when cached |
| Wake, local snapshot | auth → admission (cache) → 1 CAS txn → local restore | 1 | 0 when cached |
| Suspend | chunk checkpoint → 1 txn; upload in background | 1 | 0 |

How each overhead is removed:

| Overhead | Removed by |
|---|---|
| A router hop per call | Edges route running agents straight to the chunk from the route feed. Without an edge, one hop over pooled HTTP/2 connections, streaming in both directions with no buffering |
| A store lookup per call | Routes live in memory, pushed by `LISTEN/NOTIFY`. A stale entry is caught by the chunk (421) and repaired once |
| Remote authentication per call | Tokens verify locally. External authenticators are cached by token hash with a TTL |
| Locks during placement | Placement reads an in-memory capacity view. The store confirms with a conditional `UPDATE`, and the chunk's admission is the final guard |
| Several writes per lifecycle change | One transaction: agent row, chunk room and outbox row together, as prepared statements on pooled connections |
| Waiting for events, audit and billing | The outbox row commits with the change and is delivered in the background |
| Waiting for uploads | Suspend answers after the local checkpoint. Wake restores locally when the snapshot is still on that chunk. The presign round trip to a router happens in the background |
| Waiting for a pod | Warm headroom chunks. Image layers and per-template base snapshots are cached on the chunk |
| Duplicate wakes | A compare-and-set on the agent row elects one waker. The rest wait for NOTIFY |
| Journal fsyncs inside a chunk | `journal_sync = "interval"` or `"off"` per installation (ADR-036). The cluster store already records lifecycle changes |
| Heartbeat load | One request to a router and one `UPDATE` per chunk every 2 s: 1,000 chunks is 500 small writes per second (calculated) |

### Budget (estimates until measured; the starts and resumes are measured)

| Operation | Estimate | Basis |
|---|---|---|
| Tool call through `basera-router` | + 0.3–1 ms | One in-cluster hop on a pooled connection (estimate) |
| Tool call through an edge using the route feed | + 0 ms over the edge's own cost | No extra hop |
| Create on a warm chunk | 35–40 ms | 1–2 ms transaction on local NVMe (estimate) + 33–36 ms start (measured) |
| Wake from a local snapshot | 52–62 ms | 1–2 ms transaction + 50–59 ms resume (measured) |
| Wake from object storage | + download time | About 1 s per 100 MB at 1 Gb/s (calculated) |
| Lost chunk to agents placeable | ≤ 10 s | Lease TTL |

## Alternatives considered

| Alternative | Why not |
|---|---|
| A pod per agent | Seconds per create and resume, against 33–59 ms today. Resource accounting is simple, but every other goal is lost |
| Resizing one pod per node in place as agents come and go | Every start waits for a kubelet resize, which can be refused |
| A virtual node (virtual-kubelet) | Agents look like pods, but the real machines' capacity is still shared invisibly, and it is far more machinery |
| Agents as Kubernetes CRDs | etcd is not built for millions of objects or frequent writes, and it ties Basera to Kubernetes |
| Redis as the store | It holds routes and capacity well, but loses acknowledged writes on failover, so placement and fencing need a durable store anyway |
| No central store: chunks report, routers merge | Placement races, and suspended agents need durable manifests elsewhere: an object-store write on every create |
| Embedded Raft in the routers | No external database, but Basera would own a consensus system. It can come later behind `ClusterStore` if adopters ask |
| A router in the control plane on every call | An extra hop and a store lookup per call. Calls already belong in the data plane |
| Shared chunks for every tenant (this RFC's first version) | Best density, but tenants share a daemon that handles their files as root: one daemon bug crosses tenants, and per-tenant quotas, NetworkPolicy and metering must be rebuilt inside Basera. Kept as an explicit `shared` pool, not the default |
| One elastic Basera pod per tenant, resized in place | Tenant-isolated and dense while it works, but every growth waits on a kubelet resize that can be refused, and scale-to-zero brings back pod starts. Pools with headroom give the same isolation with predictable latency |
| Cluster credentials on chunks (database DSN, object-storage keys, one cluster secret) | Simpler wiring, but a compromised chunk could read every agent row, every snapshot, and impersonate a router to every chunk |

Agent Substrate makes similar choices (worker pods sized from the downward API, Postgres for
actors and workers, power-of-two-choices placement, snapshots in object storage). This design
adds lease-based loss detection, timed checkpoints for running agents, epoch fencing, and a route
feed so an edge can skip the router.

## Compatibility and migration

- **Single node is unchanged.** Without `[cluster]`, Basera runs as today on SQLite.
- **The API is unchanged.** Clients send the same requests to the router that they send to a
  daemon. Token management through the router uses the cluster store.
- **The gateway protocol is unchanged.** The router serves it, and so do edges using the route
  feed.
- **Moving a single node into a cluster.** `basera cluster import` registers the node's agents in
  the store and its daemon as a chunk. Agents stay where they are.
- **Rolling upgrades.** Routers and chunks state the protocol version they speak. A chunk refuses
  work from a router newer than it understands, and the router places elsewhere. The store schema
  migrates forward only, and each release reads the previous release's rows.
- **Helm.** `mode: single` renders as today. `mode: cluster` installs the control plane (routers,
  Postgres or an external DSN). A pool is installed separately, into its namespace, with its
  tenancy; a quickstart installs one shared pool next to the control plane.
- **Chunks built before pools.** The first implementation registered chunks with a database DSN
  and a cluster-wide secret, with no pools. Its chunks become members of a `default` shared pool,
  and one release accepts both: a chunk with `store_dsn_file` keeps working, logs a deprecation
  warning, and the next release removes it in favour of the router's chunk-facing API.

## Risks and open questions

1. **Postgres write volume at the top end.** Leases (500/s per 1,000 chunks) plus lifecycle
   writes (N7: 1,000 wakes/s) is about 1,500 small transactions per second (calculated): within
   one Postgres on NVMe, to be measured before v1.
2. **Timed checkpoints cost I/O.** A 1 GiB agent checkpointed every 5 minutes writes about
   3.4 MB/s (calculated). The default stays off. Classes opt in.
3. **Idle cost of dedicated pools.** A pool keeps at least `min_chunks` warm. With 1,000 tenants
   and a 2 GiB minimum chunk that is 2 TB reserved before any work (calculated), against roughly
   what is running for shared pools. Platforms put small or free tenants on a shared tier, and
   `min_chunks: 0` (scale to zero) trades a pod start on the next call for no idle cost, per pool.
4. **Routers hold every credential.** Routers run no tenant code and are the only holders of the
   database and object-storage credentials, so they must be deployed apart from chunks
   (separate namespace and nodes, NetworkPolicy). Pool secrets rotate by adding the new hash
   before restarting the pool's chunks.
5. **Fairness inside a shared pool.** cgroups bound each agent; tenants in a shared pool share a
   daemon by the operator's choice.
6. **Wake when the snapshot's runtime version is gone.** Placement must prefer chunks that can
   restore it. Otherwise the agent cold-starts on its files and the event says so.
7. **Route feed scale.** One stream per edge replica, carrying only changes. A full resync after
   reconnect is about 100 bytes per running agent (estimate).

## Appendix A: plugin contracts (sketch)

```rust
#[async_trait]
pub trait Admission: Send + Sync {
    /// Lifecycle only. `Ok(Decision::Deny { reason })` is a normal answer, not an error.
    async fn admit(&self, req: &AdmissionRequest) -> Result<Decision, PluginError>;
}

pub trait Placer: Send + Sync {
    /// Candidate chunks that can host the agent, best first. In memory, no I/O.
    fn place(&self, agent: &PlacementRequest, chunks: &[ChunkView]) -> Vec<ChunkId>;
}

#[async_trait]
pub trait SnapshotStore: Send + Sync {
    async fn put(&self, key: &SnapshotKey, from: &Path) -> Result<SnapshotRef, PluginError>;
    async fn get(&self, r: &SnapshotRef, into: &Path) -> Result<(), PluginError>;
    async fn delete(&self, r: &SnapshotRef) -> Result<(), PluginError>;
}

#[async_trait]
pub trait EventSink: Send + Sync {
    /// At least once; `event.key` (agent/epoch/kind) is the idempotency key.
    async fn deliver(&self, event: &LifecycleEvent) -> Result<(), PluginError>;
}
```

HTTP and gRPC adapters wrap each trait with `timeout`, `failMode` and `cacheTTL` from
configuration:

```toml
[[cluster.admission]]
url = "https://billing.example.internal/admit"
timeout = "200ms"
fail_mode = "closed"
cache_ttl = "30s"
actions = ["create", "wake"]
```
