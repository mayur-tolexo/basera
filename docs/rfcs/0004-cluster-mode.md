# RFC-0004: Cluster mode

| | |
|---|---|
| Status | Proposed |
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

A pod per agent solves the first three, and gives back everything Basera is fast at. A new pod
takes seconds to schedule and start, while Basera starts an agent in 33–36 ms and resumes one
with its memory in 50–59 ms (measured, PERFORMANCE.md).

## Goals and non-goals

**Goals.** Many machines behind one API. Resources visible to Kubernetes. Agents survive the loss
of a machine, up to their last snapshot. Capacity follows demand. No added work on a tool call.
Every platform-specific decision is pluggable.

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
| F7 | When a chunk is lost, its agents become suspended at their last durable snapshot and wake elsewhere on the next call. |
| F8 | An agent never runs on two chunks at once. |
| F9 | Chunks register themselves, so any orchestrator can supply them. |
| F10 | Lifecycle events are delivered to external systems at least once, with an idempotency key. |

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

## Design

```mermaid
flowchart LR
    C["client<br/>SDK · MCP · gateway"]:::store
    E["edge (optional)<br/>Envoy · Istio · any proxy"]:::dp
    R["basera-router<br/>wake · create · place · lifecycle"]:::cp
    K["chunk<br/>Basera daemon · many agents<br/>local NVMe"]:::dp
    P[("Postgres<br/>agents · chunks · outbox")]:::store
    S[("object storage<br/>snapshots by epoch")]:::star
    CT["basera-controller<br/>leases · re-place · headroom"]:::cp
    X["event sinks<br/>billing · audit · anything"]:::store

    C --> E
    E -->|"running agent<br/>via route feed"| K
    E -->|"anything else"| R
    C -->|"no edge"| R
    R -->|"forward"| K
    R -->|"1 txn per lifecycle op"| P
    P -->|"NOTIFY route changes"| R
    P -->|"route feed"| E
    K -->|"lease every 2 s"| P
    K -->|"checkpoint"| S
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
| Chunk | A Basera daemon. On Kubernetes, a pod in a `ChunkPool` | Its agents' workspaces and local snapshots on local disk | Runs agents, admits them against its size, renews its lease, uploads snapshots |
| `basera-router` | Stateless, any number of replicas | Caches only | Authenticates (unless an edge did), wakes, creates, places, forwards, serves lifecycle calls |
| `basera-controller` | One leader (Postgres advisory lock), standbys | None | Expires leases, re-places a lost chunk's agents, keeps headroom, drains idle chunks, delivers the outbox |
| Postgres | External, or bundled for quickstarts | Agents, chunks (with leases), outbox | The cluster's source of truth |
| Object storage | External (S3-compatible) or a local directory | Snapshots | Durable agent state |

### Who owns what

| State | Owner | Written |
|---|---|---|
| Machine resources | Kubernetes (chunk requests) or the operator | When chunks scale |
| A chunk's size | The chunk, from the downward API or config | At chunk start |
| Room inside a chunk | The chunk's admission (local, atomic), mirrored to `chunks.allocated` | On agent start and stop |
| Agent spec, phase, chunk, epoch | Postgres | Lifecycle changes only |
| Agent → chunk for routing | Caches in routers and edges | Pushed by NOTIFY, repaired on a miss |
| Chunk liveness | `chunks.lease_until` | Every 2 s |
| Durable agent state | Object storage, keyed by agent and epoch | Suspend, and every `checkpointEvery` if set |

### Data model (sketch)

```sql
agents      (tenant, name, uid, spec jsonb, phase, chunk_id null, epoch bigint,
             snapshot_ref null, snapshot_node null, version bigint, primary key (tenant, name))
chunks      (id, pool, labels jsonb, endpoint, capacity jsonb, allocated jsonb,
             state, lease_until timestamptz)
outbox      (id bigserial, tenant, agent, kind, epoch, payload jsonb, created_at)
```

An assignment is `agents.chunk_id` plus `epoch`; there is no separate join table in v1.

### Flows

**Tool call to a running agent.** The edge or router finds the chunk in memory and forwards. If
the chunk answers `421 agent_not_here` (the cache was stale), the router drops the entry, reads
the agent's row once, and retries. No store access otherwise.

**Create.** The router picks a chunk from its in-memory capacity view. It then runs one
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
(`phase = 'Suspended' and version = $v` becomes `Resuming`, `epoch = epoch + 1`, `chunk = $chunk`).
Other routers that receive calls for the same agent wait for its NOTIFY instead of waking it
again. The chunk restores from its local snapshot when it has one (no download), else from
object storage. Requests are held, single-flight, and forwarded once the agent runs.

**Suspend.** The chunk checkpoints to local disk, frees memory and room, and answers. One
transaction marks the agent suspended and records the local snapshot. The upload runs in the
background and sets `snapshot_ref` when it is durable. A synchronous mode waits for the upload,
per class.

**Chunk lost.** The controller finds a lease older than 10 s and marks the chunk lost. In one
transaction per batch, every agent on it gets `epoch + 1` and `phase = Suspended` at its last
durable snapshot. Agents without one become `Failed` with a reason. They wake elsewhere on the
next call.

**Fencing.** A chunk stops serving an agent when its own lease has lapsed. It also writes
snapshots under the epoch it was given, and the store accepts a snapshot reference only for the
current epoch. A partitioned chunk therefore cannot overwrite the state of an agent that has
moved, and cannot serve it once its lease is gone.

**Capacity.** Chunks join by registering a lease, so any orchestrator can add them. On
Kubernetes, a `ChunkPool` owns a Deployment and has a scale subresource. Either an HPA or KEDA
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
| 5 | Placement | `Placer`: filter, then score | Power of two choices; spread; pack; label selectors; snapshot locality | gRPC scorer, opt-in | Lifecycle only |
| 6 | Cluster store | `ClusterStore` | SQLite (one node); Postgres (cluster) | None: it is the consistency core | Lifecycle only |
| 7 | Snapshot store | `SnapshotStore`: put, get, delete, by agent and epoch | Local directory; S3-compatible | gRPC plugin over a Unix socket | Background and wake |
| 8 | Event sinks | `EventSink`, at least once, idempotency key `agent/epoch/kind` | Journal and watch stream; HTTP webhook | Any webhook or watcher | Background |
| 9 | Capacity | Chunk self-registration, `ChunkPool` | Kubernetes `ChunkPool` with scale subresource; headroom controller | Any orchestrator that starts a daemon with a lease | Background |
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
| Waiting for uploads | Suspend answers after the local checkpoint. Wake restores locally when the snapshot is still on that chunk |
| Waiting for a pod | Warm headroom chunks. Image layers and per-template base snapshots are cached on the chunk |
| Duplicate wakes | A compare-and-set on the agent row elects one waker. The rest wait for NOTIFY |
| Journal fsyncs inside a chunk | `journal_sync = "interval"` or `"off"` per installation (ADR-036). The cluster store already records lifecycle changes |
| Heartbeat load | One `UPDATE` per chunk every 2 s: 1,000 chunks is 500 small writes per second (calculated) |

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
- **Helm.** `mode: single` renders as today. `mode: cluster` adds a `ChunkPool`, the router, the
  controller, and either `postgres.external.dsn` or `postgres.bundled: true` for quickstarts.

## Risks and open questions

1. **Postgres write volume at the top end.** Leases (500/s per 1,000 chunks) plus lifecycle
   writes (N7: 1,000 wakes/s) is about 1,500 small transactions per second (calculated): within
   one Postgres on NVMe, to be measured before v1.
2. **Timed checkpoints cost I/O.** A 1 GiB agent checkpointed every 5 minutes writes about
   3.4 MB/s (calculated). The default stays off. Classes opt in.
3. **Fairness between tenants on a shared chunk.** cgroups bound each agent. Whether to also give
   tenants chunk affinity (or dedicated pools via labels) is left to placement policy.
4. **Wake when the snapshot's runtime version is gone.** Placement must prefer chunks that can
   restore it. Otherwise the agent cold-starts on its files and the event says so.
5. **Route feed scale.** One stream per edge replica, carrying only changes. A full resync after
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
