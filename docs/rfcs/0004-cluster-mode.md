# RFC-0004: Cluster mode

| | |
|---|---|
| Status | Implemented in 0.1.0 and 0.2.0 (ADR-037 to ADR-043). Since then: chunks also hold the snapshot encryption key (RFC-0008), and named snapshots, rollback and fork use the same one-snapshot presigned URLs (ADR-049). Not built yet: timed checkpoints, `createOnCall`, `basera cluster import`, router/chunk protocol versions, pool-secret rotation, gRPC adapters |
| Builds on | RFC-0001 (core model), RFC-0003 (gVisor tier), ADR-035 (restarts), ADR-036 (gateway listener) |
| Milestone | M8b |

## Summary

Run Basera across many machines as one system, without a pod or a scheduler decision per agent,
and without adding cost to a tool call.

- **Chunks hold agents.** A chunk is a Basera daemon with a fixed size (for example 4 CPU and
  16 GiB). On Kubernetes it is a pod whose requests equal its limits, so the scheduler and the
  cluster autoscaler see real reservations. Many agents share a chunk, and the chunk admits them
  against its size, as a node does today.
- **A router in the call path wakes, creates and places.** Calls for a running agent go straight to its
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
- **Snapshots make agents movable.** Agents are checkpointed to object storage on suspend
  (timed checkpoints are planned). When a chunk is lost, its agents are restored elsewhere from their last
  snapshot, fenced by an epoch so an agent never runs in two places.
- **Every seam is a plug point.** Authentication, routing feeds, admission, placement, storage,
  snapshots, events and capacity each have built-in implementations and, where it makes sense,
  an HTTP webhook. None of them runs on the tool-call path except a cached authenticator.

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
| F4 | A call to an agent that does not exist creates it from a template, if its class allows it (planned: `createOnCall`). Today it returns 404. |
| F5 | Create, pause, resume and delete work through the same endpoint. |
| F6 | An agent is placed on a chunk with room, and never on one without it. |
| F7 | When a chunk is lost, its agents become suspended at their last durable snapshot and wake elsewhere on the next call. A failed agent keeps the reason (`chunk lost, no snapshot`) in its row and list. |
| F8 | An agent never runs on two chunks at once. |
| F9 | Chunks register themselves, so any orchestrator can supply them. |
| F10 | Lifecycle events are delivered to external systems at least once, in order, with the event id as the idempotency key. |
| F11 | A tenant's agents are placed, moved and restored only on chunks of a pool the tenant may use: its dedicated pool if it has one, else a shared pool its tier allows, else the create is refused. |
| F12 | A dedicated pool's chunk refuses every call for another tenant, whoever sends it (403 `tenant_not_in_pool`). A shared pool's chunk serves the tenant the router names. |
| F13 | A chunk holds no database or object-storage credentials, only its pool's secret. |

### Non-functional

| # | Requirement | Target |
|---|---|---|
| N1 | Added latency on a tool call to a running agent | 0 ms when an edge routes from the route feed; ≤ 1 ms p95 through `basera-router` |
| N2 | Store round trips per tool call | 0 |
| N3 | Create, chunk already warm | ≤ 60 ms p95 (one transaction + the measured 33–36 ms start) |
| N4 | Wake from a snapshot | ≤ 80 ms p95 plus the download (one transaction + the measured 50–59 ms resume) |
| N5 | Lost chunk detected | ≈ 22 s: lease TTL (10 s) + `--lost-after` (10 s) + controller tick (2 s) |
| N6 | Store writes per lifecycle operation | 1–2 transactions (create: place, then Running) |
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
    P -->|"NOTIFY evicts cached routes"| R
    R -->|"route feed<br/>/cluster/v1/routes"| E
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
| Pool | A set of chunks of one size and one tenancy (`shared`, or `dedicated` to one tenant). On Kubernetes, a Deployment in a namespace: the tenant's for a dedicated pool | A row in Postgres; its secret is derived from the router key, never stored | The tenant boundary and the unit of capacity |
| Chunk | A Basera daemon. On Kubernetes, a pod in its pool | Its agents' workspaces and local snapshots on local disk; its pool's secret | Runs agents of the tenants its pool holds, admits them against its size, renews its lease through a router, uploads snapshots to presigned URLs |
| `basera-router` | Stateless, any number of replicas, in the control-plane namespace | Caches only; holds the database DSN, object-storage credentials and the router key every pool's secret derives from | Authenticates (unless an edge did), places within pools, wakes, creates, forwards, serves lifecycle calls, and serves the chunk-facing API (leases, snapshot records, presigned URLs) |
| Controller | Inside the routers, one leader at a time (Postgres advisory lock) | None | Declares lost chunks and suspends or fails their agents, settles agents stuck starting, keeps headroom per pool by removing empty chunks or releasing sleeping ones, delivers and prunes the outbox |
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
    R -->|"org-a only<br/>presents secret A"| A
    R -->|"org-b only<br/>presents secret B"| B
    R -->|"shared-tier tenants<br/>presents secret S"| SH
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
| No dedicated pool | A shared pool that lists its tier, or lists no tiers | 507 |
| No pool admits it | Nowhere | 403 `no_capacity_assigned` |

Moves (wake, resume elsewhere, a lost chunk) stay inside the pool the agent was placed in.

**Credentials and what each part can reach.**

| Part | Holds | Reaches |
|---|---|---|
| Router | Database DSN, object-storage credentials, the router key (every pool's secret is an HMAC of it) | Everything; runs no tenant code |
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
| Pools, their tenancy and size | The operator or platform (Helm, `--pool`, or `/cluster/v1/pools`) | When a tenant is onboarded or resized |
| A tenant's hard limit | The tenant namespace's ResourceQuota on its dedicated pool's pods; a quota object for shared pools | On change |
| A chunk's size | The chunk, from the downward API or config | At chunk start |
| Room inside a chunk | Reserved in `chunks.res_*` by placement, recomputed from the agent rows on each lease renewal; the chunk's own admission is the final guard | On placement and every lease |
| Agent spec, phase, chunk, epoch | Postgres | Lifecycle changes only |
| Agent → chunk for routing | Caches in routers; edges follow the route feed | NOTIFY evicts a router's entry and the next call re-reads the row; repaired on a 421 |
| Chunk liveness | `chunks.lease_until` | Every 2 s |
| Durable agent state | Object storage, `tenants/<tenant>/<agent>/<epoch>-<seq>.tar`, written through a presigned URL | Suspend (timed checkpoints are planned) |

### Data model

The schema as built (`crates/basera-cluster/src/schema.rs`), abridged:

```sql
pools        (id, tenancy 'shared'|'dedicated', tenant null, tiers text[], created_at)
pool_scaling (pool_id, min_chunks, max_chunks, headroom, scaler jsonb, source 'flag'|'api')
tenants      (id, tier)
chunks       (id, pool, endpoint, labels jsonb, cap_cpu_millis, cap_memory_bytes, cpu_overcommit,
              res_cpu_millis, res_memory_bytes, state, lease_until, lost_at, draining_since)
agents       (tenant, name, uid, pool_id, spec jsonb, phase, phase_since, chunk_id null, epoch,
              cpu_millis, memory_bytes, snapshot_ref, snapshot_epoch, snapshot_seq,
              snapshot_wanted, snapshot_pending, failure_reason, version,
              primary key (tenant, name))
outbox       (id bigserial, at, tenant, name, uid, epoch, kind, phase, chunk_id, pool_id, reason)
sink_cursors (sink, last_id)
tokens, shared_objects                         -- API tokens; classes, policies and quotas
```

A trigger on `agents` writes the outbox row in the same transaction as the change, and another
sends `NOTIFY basera_agents`. An assignment is `agents.chunk_id` plus `epoch`; there is no
separate join table.

### Flows

**Tool call to a running agent.** The edge or router finds the chunk in memory and forwards. If
the chunk answers `421 agent_not_here` (the cache was stale), the router drops the entry, reads
the agent's row once, and retries. No store access otherwise.

**Create.** The router resolves the tenant's pool (placement by pool, above) and picks a chunk of
that pool from its capacity view. One transaction inserts the agent and reserves the chunk's room
with a conditional `UPDATE` that succeeds only if it still fits; the outbox row comes from the
trigger. The transaction commits, then the router asks the chunk to start the agent and records
`Running` in a second transaction. If the chunk refuses (507) or cannot be reached, the router
deletes the row and tries the next candidate.

**Wake.** One router wins the transition with a compare-and-set on the agent row
(`phase = 'Suspended' and version = $v` becomes `Starting`, `epoch = epoch + 1`, `chunk = $chunk`,
the chunk chosen within the agent's pool). Other routers that receive calls for the same agent
poll its row (every 50 ms, up to 30 s, then 504 `wake_timeout`) instead of waking it again. The
chunk restores from a presigned GET the router issues for the exact snapshot the row records, so
a chunk never chooses which snapshot it reads. Requests are held, single-flight,
and forwarded once the agent runs. A failed wake puts the agent back to Suspended with no chunk,
keeping its snapshot, so the next call wakes it again.

**Suspend.** The chunk checkpoints to local disk, frees memory and room, and answers. One
transaction marks the agent suspended; until the new upload is recorded the agent has no
movable snapshot, so a move waits rather than restoring an older one. In the background the
chunk packs the snapshot without following any symlink (the workspace is tenant-controlled) and
asks a router, as its pool, for an upload URL. The router checks that the chunk's pool holds the
agent at this uid and epoch and presigns a PUT for exactly
`tenants/<tenant>/<agent>/<epoch>-<seq>.tar`. The chunk uploads and reports; the router records
the reference only if uid, epoch and a newer-or-equal sequence still match. A move that finds an
upload still pending waits up to 10 s, then answers 503 `snapshot_pending`.

**Chunk lost.** Chunks renew every 2 s with a 10 s lease. The controller, every 2 s, marks a
chunk lost once its lease ended more than `--lost-after` (default 10 s) ago, about 22 s after
the last renewal. In one
transaction per batch, every agent on it gets `epoch + 1` and `phase = Suspended` at its last
durable snapshot. Agents without one become `Failed` with a reason. They wake elsewhere on the
next call.

**Fencing.** A chunk stops serving its agents 6 s after its last successful renewal (the TTL
less two intervals), well before it can be declared lost. It also writes
snapshots under the epoch it was given, and the router records a snapshot only for the agent's
current uid and epoch. A partitioned chunk therefore cannot overwrite the state of an agent that
has moved, and cannot serve it once its lease is gone. A chunk renews its lease through a router
(as its pool); the renewal answers with the agents the cluster assigns to it, and the chunk drops
any other copy.

**Capacity.** Chunks join their pool by registering a lease with its secret, so any orchestrator
can add them. With pool scaling on (`--pool-scale`, Helm `scaling`, or
`PUT /cluster/v1/pools/{id}/scaling`), the controller keeps `headroom` empty chunks per pool
between `min_chunks` and `max_chunks`. On Kubernetes it changes the chunk Deployment's `/scale`
by a delta from the live count; elsewhere it POSTs a signed `ScaleRequest` webhook. It removes
chunks with no agents first, then (with a snapshot store) chunks whose agents all sleep with a
current snapshot, which it releases to wake on any chunk (ADR-043). It drains each under a row
lock, marks their pods `pod-deletion-cost: -1000`, and undrains any that are still there after
300 s. Scaled pools pack by default so chunks empty out. Routers also export
`basera_cluster_free_cpu_millis` and `basera_cluster_free_memory_bytes` per pool for KEDA or an
HPA. Creates are served by warm chunks; one that finds no room while its pool is growing waits up
to `--capacity-wait` for the next chunk instead of failing at once.

## Extension points

Every seam has built-in implementations and, where it makes sense, an HTTP webhook, so no adopter
needs to fork Basera or write Rust. gRPC adapters are not built.

| # | Seam | Interface | Built in | Out of process | Runs on |
|---|---|---|---|---|---|
| 1 | Authenticator | `Authenticator` | Basera tokens; trusted gateway header; OIDC/JWT | HTTP verify webhook (`TokenReview`), cached by token hash | Every call, from cache |
| 2 | Route feed | `GET /cluster/v1/routes[?since=N]`, admin only: NDJSON `sync`, `upsert`, `delete`, `keepalive` | — | Any edge: an Envoy `ext_authz` or `ext_proc` service, a custom proxy | Background |
| 3 | Admission | `Admission` (`create`, `start`) | Cluster `Quota` (`maxAgents`, `maxRunning`) | HTTP webhook (`AdmissionReview`) with timeout, fail mode and cache TTL | Lifecycle only |
| 4 | Wake and create policy | AgentClass `wakeOnCall` (built); `createOnCall`, `checkpointEvery`, `suspendDurability` (planned) | Wake on | Configuration | Lifecycle only |
| 5 | Placement | `place::place(strategy, …)` after the pool filter | Pool filter (always first); `spread` (power of two choices); `pack` (the default for scaled pools); `placement.selector` on the agent or its class | — | Lifecycle only |
| 6 | Cluster store | `ClusterStore` | Postgres; a single node keeps its SQLite store | None: it is the consistency core | Lifecycle only |
| 7 | Snapshot store | `SnapshotStore`: put, get, delete, presign put and get; runs in routers | Local directory (shared volume); S3-compatible | — | Background and wake |
| 8 | Event sinks | `EventSink` (`name`, `deliver(&[Event])`), at least once, in order, idempotency key = event id | `GET /cluster/v1/events` NDJSON stream; HTTP webhook | Any webhook or watcher | Background |
| 9 | Capacity and tenancy | Pools; chunk self-registration with the pool secret; pool scaling | Kubernetes Deployment `/scale`; headroom per pool | Signed `ScaleRequest` webhook; any orchestrator that starts a daemon with its pool's secret | Background |
| 10 | Isolator | `Isolator` | Light, gVisor | In repository | — |
| 11 | Tools | Tool registry | 14 tools | MCP and API | — |
| 12 | Custom kinds | `ResourceDefinition` and controllers | Watch streams | Any language | — |

Rules for every seam:
- **Nothing pluggable runs per tool call** except the authenticator, and it answers from a
  cache.
- **Every authenticator and admission hook declares its timeout, fail mode (open or closed)
  and cache TTL.** Event and scale webhooks retry with backoff instead.
- **Plugin protocols are versioned** (`apiVersion: basera.dev/v1`). Event webhook bodies carry
  no version yet.
- **Built-ins are compiled in with static dispatch;** a plugin costs a call only where it is
  configured.

## Keeping execution fast

The hot path is a tool call to a running agent. Lifecycle operations are rarer, and background
work is off every request path.

| Path | Steps | Store calls | Plugin calls |
|---|---|---|---|
| Tool call, running agent | auth (cache) → route (memory) → chunk | 0 | 0 |
| Create | auth → admission → place (memory) → 1 txn → chunk start → 1 txn | 2, plus quota reads | 0 when cached |
| Wake | auth → admission → 1 CAS txn → presigned restore | 1, plus quota reads | 0 when cached |
| Suspend | chunk checkpoint → 1 txn; upload in background | 1 | 0 |

How each overhead is removed:

| Overhead | Removed by |
|---|---|
| A router hop per call | Edges route running agents straight to the chunk from the route feed. Without an edge, one hop over pooled HTTP/1.1 connections; bodies up to 1 MiB are buffered so a 421 can be retried, larger ones stream |
| A store lookup per call | Routes live in memory. `LISTEN/NOTIFY` evicts a changed entry; a stale one is caught by the chunk (421) and repaired once |
| Remote authentication per call | Tokens verify locally. External authenticators are cached by token hash with a TTL |
| Locks during placement | Placement reads an in-memory capacity view. The store confirms with a conditional `UPDATE`, and the chunk's admission is the final guard |
| Several writes per lifecycle change | One transaction per step: agent row and chunk room together, the outbox row from a trigger, on pooled connections |
| Waiting for events, audit and billing | The outbox row commits with the change and is delivered in the background |
| Waiting for uploads | Suspend answers after the local checkpoint. The upload and its presign round trip happen in the background |
| Waiting for a pod | Warm headroom chunks. Image layers and per-template base snapshots are cached on the chunk |
| Duplicate wakes | A compare-and-set on the agent row elects one waker. The rest poll the row until it runs |
| Journal fsyncs inside a chunk | `journal_sync = "interval"` or `"off"` per installation (ADR-036). The cluster store already records lifecycle changes |
| Heartbeat load | One request to a router and one `UPDATE` per chunk every 2 s: 1,000 chunks is 500 small writes per second (calculated) |

### Budget (estimates until measured; the starts and resumes are measured)

| Operation | Estimate | Basis |
|---|---|---|
| Tool call through `basera-router` | + 0.3–1 ms | One in-cluster hop on a pooled connection (estimate) |
| Tool call through an edge using the route feed | + 0 ms over the edge's own cost | No extra hop |
| Create on a warm chunk | 35–40 ms | 1–2 ms transaction on local NVMe (estimate) + 33–36 ms start (measured) |
| Wake from a snapshot | 52–62 ms + download | 1–2 ms transaction + 50–59 ms resume (measured) |
| Wake from object storage | + download time | About 1 s per 100 MB at 1 Gb/s (calculated) |
| Lost chunk to agents placeable | ≈ 22 s | Lease TTL + `--lost-after` + controller tick |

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
| A management service consulted on every call | An extra hop and a store lookup per call. Calls should go straight to the agent |
| Shared chunks for every tenant (this RFC's first version) | Best density, but tenants share a daemon that handles their files as root: one daemon bug crosses tenants, and per-tenant quotas, NetworkPolicy and metering must be rebuilt inside Basera. Kept as an explicit `shared` pool, not the default |
| One elastic Basera pod per tenant, resized in place | Tenant-isolated and dense while it works, but every growth waits on a kubelet resize that can be refused, and scale-to-zero brings back pod starts. Pools with headroom give the same isolation with predictable latency |
| Cluster credentials on chunks (database DSN, object-storage keys, one cluster secret) | Simpler wiring, but a compromised chunk could read every agent row, every snapshot, and impersonate a router to every chunk |

Agent Substrate makes similar choices (worker pods sized from the downward API, Postgres for
actors and workers, power-of-two-choices placement, snapshots in object storage). This design
adds lease-based loss detection, epoch fencing, and a route feed so an edge can skip the router.

## Compatibility and migration

- **Single node is unchanged.** Without `[cluster]`, Basera runs as today on SQLite.
- **The API is unchanged.** Clients send the same requests to the router that they send to a
  daemon. Token management through the router uses the cluster store.
- **The gateway protocol is unchanged.** The router serves it, and so do edges using the route
  feed.
- **Moving a single node into a cluster** (planned). `basera cluster import` would register the
  node's agents in the store and its daemon as a chunk.
- **Rolling upgrades.** The store schema migrates forward only, and each release reads the
  previous release's rows. Router and chunk protocol versions are planned; today both sides must
  run compatible releases.
- **Helm.** `mode: single` renders as today. `mode: cluster` installs the routers and their store (routers,
  Postgres or an external DSN). A pool is installed separately, into its namespace, with its
  tenancy; a quickstart installs one shared pool next to the routers.
- **Chunks built before pools.** The first implementation registered chunks with a database DSN
  and a cluster-wide secret. Cluster mode had not been released, so chunks move to the router's
  chunk-facing API in one step, with no compatibility path.

## Risks and open questions

1. **Postgres write volume at the top end.** Leases (500/s per 1,000 chunks) plus lifecycle
   writes (N7: 1,000 wakes/s) is about 1,500 small transactions per second (calculated): within
   one Postgres on NVMe, to be measured before v1.
2. **Timed checkpoints, when built, cost I/O.** A 1 GiB agent checkpointed every 5 minutes writes about
   3.4 MB/s (calculated). The default stays off. Classes opt in.
3. **Idle cost of dedicated pools.** A pool keeps at least `min_chunks` warm. With 1,000 tenants
   and a 2 GiB minimum chunk that is 2 TB reserved before any work (calculated), against roughly
   what is running for shared pools. Platforms put small or free tenants on a shared tier, and
   `min_chunks: 0` (scale to zero) trades a pod start on the next call for no idle cost, per pool.
4. **Routers hold every credential.** Routers run no tenant code and are the only holders of the
   database and object-storage credentials, so they must be deployed apart from chunks
   (separate namespace and nodes, NetworkPolicy). A chunk accepts exactly one pool secret, so
   rotating one means restarting the pool's chunks with the new secret; overlapping secrets
   are planned.
5. **Fairness inside a shared pool.** cgroups bound each agent; tenants in a shared pool share a
   daemon by the operator's choice.
6. **Wake when the snapshot's runtime version is gone.** Placement must prefer chunks that can
   restore it. Otherwise the agent cold-starts on its files and the event says so.
7. **Route feed scale.** One stream per edge replica, carrying only changes. A full resync after
   reconnect is about 100 bytes per running agent (estimate).

## Appendix A: plugin contracts

The traits as built:

```rust
#[async_trait]
pub trait Authenticator: Send + Sync {
    /// `Ok(None)`: not a token this authenticator handles; the next one is asked.
    async fn authenticate(&self, token: &str) -> Result<Option<Authenticated>, AuthFailure>;
}

#[async_trait]
pub trait Admission: Send + Sync {
    /// The actions it judges (`Create`, `Start`); others pass without a call.
    fn actions(&self) -> &[Action];
    async fn admit(&self, req: &AdmissionRequest) -> Result<Decision, PluginError>;
}

#[async_trait]
pub trait SnapshotStore: Send + Sync {
    async fn put(&self, key: &SnapshotKey, file: &Path) -> Result<SnapshotRef, SnapshotError>;
    async fn get(&self, r: &SnapshotRef, into: &Path) -> Result<(), SnapshotError>;
    async fn delete(&self, r: &SnapshotRef) -> Result<(), SnapshotError>;
    fn presign_put(&self, key: &SnapshotKey, ttl: Duration) -> Result<String, SnapshotError>;
    fn presign_get(&self, r: &SnapshotRef, ttl: Duration) -> Result<String, SnapshotError>;
}

#[async_trait]
pub trait EventSink: Send + Sync {
    /// Names its delivery cursor; stable across restarts.
    fn name(&self) -> &str;
    /// In order, at least once; receivers drop duplicates by event id.
    async fn deliver(&self, events: &[Event]) -> Result<(), String>;
}
```

Webhooks are configured in the router's `--plugins` file. Each hook must set `url`, `timeout`,
`fail_mode` and `cache_ttl`:

```toml
[placement]
strategy = "pack"                      # or "spread"; unset: pack where pools scale

[[auth.oidc]]
issuer = "https://idp.example.com"
audience = "basera"
jwks_url = "https://idp.example.com/.well-known/jwks.json"

[[admission.webhook]]
url = "https://billing.example.com/admit"
timeout = "200ms"
fail_mode = "closed"
cache_ttl = "30s"
actions = ["create", "start"]
```
