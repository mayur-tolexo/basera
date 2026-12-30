# RFC-0018: Pool-wide warm pools

| | |
|---|---|
| Status | Built for 0.11.0 (ADR-089) |
| Builds on | RFC-0004 (cluster mode), RFC-0005 (warm pool) |

## Summary

In a cluster, `warmPool` becomes the number of warm sandboxes a class keeps across its pool,
like a Deployment's `replicas`, not on every chunk. Routers split it among chunks in the lease
reply they already send, and stop it when nobody has used the class for `warmIdleAfter`. No new
loop, table or call: one column on chunks, and a timestamp on classes.

## Problem

| | Today |
|---|---|
| Cost | `warmPool` × chunks per class: 2 on 12 chunks is 24 booted sandboxes |
| Growth | A pool that adds chunks for agents also adds warm sandboxes nobody asked for |
| Unused classes | Kept on every chunk forever |
| Benefit | Placement already sends a create to a chunk with a free slot, so a slot on every chunk adds nothing |

## Goals

| # | Goal |
|---|---|
| G1 | A class's warm sandboxes in a cluster total `warmPool`, whatever the number of chunks |
| G2 | `warmIdleAfter`: with no claim or miss anywhere for that long, the class keeps none; the next miss brings them back |
| G3 | Every router computes the same split from what chunks and classes already store |
| G4 | Restarts of chunks or routers don't bring idle pools back |
| G5 | A single daemon, and a mixed-version cluster, keep working |

Non-goals: sizing pools by demand, warm slots outside a class's pools.

## Design

```mermaid
flowchart LR
    C["chunk"] -->|"renew: capacity, free warm slots,<br/>warmWanted per class"| R["router"]
    R -->|"reply: assignments,<br/>warmShares per class"| C
    R --- S[("store:<br/>classes, chunks")]
```

### The split

For each class with `warmPool` N, during a chunk's renewal the router takes the class's
eligible chunks: live, not stopping, in a pool the class's tenant may use, matching the class's
placement selector. It ranks them by a rendezvous hash of (`tenant/class`, chunk id), highest
first.

| Case | Shares |
|---|---|
| N ≤ k eligible chunks | The top N get 1, the rest 0 |
| N > k | Each gets ⌊N/k⌋, the top N mod k get one more |
| Idle (below) | 0 everywhere |

- Same inputs give the same answer on every router.
- Classes land on different chunks, so slots spread.
- A chunk joining or leaving moves only its own slots.

The reply carries `warmShares: {"<tenant>/<class>": n}` for every class with a share on that
chunk. The chunk fills each class to its share, under the room checks it has today. With no
`warmShares` (an older router, a single daemon) it fills to `warmPool`, as before.

### Idle

Each renewal carries `warmWanted: {"<tenant>/<class>": ms}`, the chunk's last claim or miss of
that class in wall-clock milliseconds. The router stores it with the chunk's row (`warm_wanted`), so every router reads every chunk's. A miss is a create that could have taken a slot and
found none. A chunk reports only what it has seen since it started.

The router takes `wanted` = the latest of the chunks' reports and the class's `metadata.updatedAt`,
which a router sets when it stores a class whose spec changed.
When `now - wanted > warmIdleAfter`, every share of the class is 0. A claim or miss on any chunk
moves `wanted`, and shares return on the next renewals.

- A new or edited class gets a full window from its `updatedAt`.
- A restarted chunk reports nothing for a class until a real claim or miss, so restarts don't
  bring an idle class back.
- Windows are minutes to hours, so clock skew between machines of seconds doesn't matter.

### Compatibility

| Mix | Behaviour |
|---|---|
| New router, old chunk | The chunk ignores `warmShares`: `warmPool` per chunk, as before |
| Old router, new chunk | No `warmShares`: the chunk fills to `warmPool`, as before |
| Single daemon | Unchanged; `warmIdleAfter` idles the local pool from its own claims and misses |

The meaning of `warmPool` in a cluster changes from per chunk to per pool. A cluster that sized
it per chunk keeps fewer warm sandboxes after the upgrade until it raises the number. The API
is `v1alpha1`; ADR-089 records the change.

## Alternatives

| Option | Why not |
|---|---|
| Keep per chunk, idle per chunk | Cost still grows with chunks; a miss re-arms only the chunk it landed on |
| A controller that stores per-chunk targets | A new loop and table for what the lease already carries |
| A separate `warmPoolScope` field | One more knob; `replicas` semantics are what users expect |

## Tests

| Level | Cases |
|---|---|
| Unit (router) | Split for N below and above k; selector and stopping chunks excluded; rendezvous stability when a chunk joins or leaves; idle threshold with `updatedAt`; a report after idle restores shares |
| Unit (chunk) | Fills to its share; no share falls back to `warmPool`; claim and miss times reported |
| Cluster (in-process) | 3 chunks, `warmPool: 2`, hold 2 slots in total; idle drops them to 0; one create brings them back; a lost chunk's share moves to another |
