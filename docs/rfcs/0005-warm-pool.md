# RFC-0005: Warm pools

| | |
|---|---|
| Status | Implemented: per-daemon pools in 0.3.3, router placement on free slots in 0.3.4, pools for root classes and disks and agents that repeat their class's values in 0.4.1; slots boot at the lowest CPU priority until claimed. Not yet: slots for an agent of another tenant than its class's |
| Builds on | RFC-0003 (gVisor tier), RFC-0004 (cluster mode) |

## Summary

A chunk keeps a few gVisor sandboxes of an AgentClass booted ahead of time. Creating an agent of
that class claims one: the sandbox, already running the class's image, becomes the agent's. The
boot moves out of the request, so time to the first command no longer grows with how many agents
start at once.

## Problem

An agent's sandbox boots when the agent starts (on its first call, or at create with
`state: Running`). On gVisor that is a `runsc create` and start, the root filesystem and the
sandbox's own init, about 100 to 150 ms on one idle chunk. Under a burst the boots queue for the
chunk's CPUs. Measured on four chunks of 4 CPUs, create plus `node -v`:

| Agents created at once | Median to first output | p95 |
|---|---|---|
| 1 | 160 ms | |
| 10 | 192 ms | 227 ms |
| 30 | 249 ms | 513 ms |
| 100 | 853 to 1,510 ms | about 2 s |

The create itself (placement in the router) took 132 to 141 ms of that at 100; the rest was boots
waiting for CPU. Light starts in 7.5 ms and needs no pool.

## Goals and non-goals

Goals:

1. **F1.** An AgentClass can ask each chunk to keep `warmPool` sandboxes booted. (RFC-0018 made
   it a total across a cluster's chunks.)
2. **F2.** Creating an agent of that class, when a slot is free, gives it a booted sandbox: its
   first command runs without a boot.
3. **F3.** The claimed sandbox is indistinguishable from one booted for the agent: its
   workspace, egress policy, ports, resources, journal and recovery all belong to the agent.
4. **F4.** A used slot is refilled in the background.
5. **NF1.** At a burst of 100 creates, median create to first output stays within 2x of a
   single create (about 300 ms on the chunks above).
6. **NF2.** No cost when `warmPool` is unset or 0.

Non-goals: pools for Light; warm sandboxes with memory already used by the agent's code (that is
fork, RFC-0003's snapshots); sharing one sandbox between agents.

## Design

### Which agents can claim

A slot is booted from the class alone. An agent may claim one only if nothing it sets changes
what the boot did:

| Agent setting | Boot-time? | Claim allowed |
|---|---|---|
| Class image, runtime class | yes | must equal the slot's |
| `root` | yes (root filesystem layout) | only if the class sets it the same way |
| `policy` (egress, layers) | egress is per agent, rebound on claim; seccomp/Landlock layers are boot-time | if the agent adds no layer beyond the class's |
| `resources` (CPU, memory) | boot-time memory on gVisor | if each field set is the class's |
| `env` | per call | yes |
| `disk`, `rootDisk` (quota) | boot-time on gVisor | if the class sets the same size |

Anything else falls back to a normal start. The fallback is today's path, so a claim that cannot
happen costs nothing extra.

### Slots on a chunk

A slot is a sandbox started with paths the pool owns:

- workspace `state/warm/<class>/<slot>/workspace`, on the same filesystem as `state/workspaces/`;
- an egress gateway socket and a ports socket under `run/warm/<slot>/`;
- the runtime's own directory, named by the slot.

The chunk keeps `warmPool` slots per class it serves, counted against its capacity like agents
(class resources), so admission stays honest. Slots are booted one or two at a time in the
background, never competing with an agent's start for the start gate.

### Claim

As built, a slot is booted under a uid chosen for it, and a new eligible agent is created with that uid, so every path keyed by the uid is already the agent's: no rename is needed. The slot's sandbox hostname is its placeholder name.


When a create for an eligible agent reaches a chunk with a free slot of its class, under the
agent's start gate:

1. Rename the slot's workspace to `state/workspaces/<tenant>/<uid>`. A rename keeps the
   directory, so the running sandbox's mount keeps serving it.
2. Rebind the slot's egress gateway to the agent: its policy and the journal it reports to. The
   gateway's policy becomes swappable; today it is fixed at start.
3. Map the agent's uid to the slot's worker id in the live table, and record the slot id in the
   agent's local state so recovery finds the runtime directory.
4. Apply the agent's resources by live resize if they differ from the class's.
5. Journal the start as usual (`started`, with `warm: true`).

The claim takes a few milliseconds, all on the chunk; the agent's phase goes to `Running` as
with a boot.

### Cluster placement

Chunks report free slots per class in their lease renewals. The router prefers a chunk with a
free slot of the agent's class among those that fit, then applies the strategy (`spread` or
`pack`) as today. Counts are a hint: a chunk that has run out since its last renewal starts the
agent normally.

### Recovery and cleanup

On restart a chunk destroys unclaimed slots and boots new ones. Claimed slots are agents and
recover as agents, through the slot id in their state. Deleting the class, or setting `warmPool`
to 0, drains its slots.

## Alternatives

| Option | Burst-100 effect | Why not alone |
|---|---|---|
| Start at create (done) | Boot overlaps the client's next round trip | Boots still queue under a burst |
| Restore from a snapshot of a booted sandbox | Restore measured 70 to 120 ms, still per agent and CPU-bound | Same queueing; adds snapshot storage |
| Bigger chunks | More CPUs share the queue | Helps linearly, costs capacity at rest |
| Pool of empty sandboxes, image mounted on claim | Works for any image | gVisor can't change its root filesystem after start |

## Risks and open questions

- **Idle cost.** Each slot holds memory (about 30 to 60 MiB for a small image, to be measured)
  and its class's reservation. Pools are opt-in per class for that reason.
- **Rebinding the egress gateway** must not let a slot's earlier connections carry the new
  agent's identity. A slot has run no user code, so it has none; the claim checks that.
- **Policy layers.** If most agents add a layer to their class, few can claim. Measure which
  settings real clients use before widening eligibility.
- **Open:** should a class's `warmPool` scale with recent create rate instead of a fixed size?

## Measurements to accept

Repeat the burst table above with `warmPool` set to 25 per chunk: median and p95 at 1, 10, 30
and 100, plus memory per idle slot.
