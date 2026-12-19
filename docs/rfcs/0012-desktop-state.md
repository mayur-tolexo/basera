# RFC-0012: Undo, branch and start warm from a saved state

| | |
|---|---|
| Status | Built for 0.7.0 (ADR-074, ADR-075) |
| Builds on | RFC-0005 (warm pools), RFC-0010 (displays), ADR-049 (named snapshots), ADR-056 |

## Summary

A memory snapshot keeps everything an agent is: its files, its processes and, with a display, its
open windows and logged-in sessions. Basera can already save one, roll back to it and fork from
it. This RFC makes three uses of that easy:

- **Undo.** An agent driven by a model can save a snapshot before a risky step and roll back
  after a wrong one, through its own tools.
- **Branch.** One call forks a live agent into several copies, for trying plans side by side.
- **Start warm.** A class can keep warm slots already restored from a snapshot, such as a desktop
  logged in to a site, so a new agent starts from that state at warm-slot speed.

## Problem

| Today | Effect |
|---|---|
| Snapshot and rollback are API calls, not tools | A model driving an agent through MCP can't undo its own mistake |
| One fork per call; forks of a running agent each take their own snapshot | Concurrent forks fail with `409 snapshot_in_progress`, and each pauses the source again |
| Each fork downloads the snapshot; nothing holds it | N forks cost N downloads, and a snapshot deleted mid-fork fails some of them |
| Warm slots always boot fresh | A task that needs a logged-in desktop pays for a restore, and a login, every time |

## Goals

| # | Goal |
|---|---|
| G1 | Tools `snapshot_save {name}`, `snapshot_rollback {name}` and `snapshot_list`, listed where a snapshot store is configured. They act through the same paths as the API (the router's in a cluster), never wake a suspended agent to do it, and journal the snapshot's name |
| G2 | `POST .../agents/{name}/forks {count, snapshot?, prefix?}` creates `count` (1–32) agents named `<prefix>-1..N` from one snapshot. Without `snapshot`, it takes one memory snapshot of the source and forks all copies from it. The answer lists the copies, and `basera fork SRC NEW --count N` calls it |
| G3 | Copies are forked from one snapshot. One the call takes is new, so nothing else knows to delete or evict it before the copies have it; the call then deletes it |
| G4 | AgentClass `warmFrom: {agent, snapshot}` makes its warm slots restored from that snapshot of an agent in the same tenant. An agent of the class created with the same `from` takes such a slot |
| G5 | A slot remembers which snapshot it came from: a slot from a snapshot since deleted or saved again is discarded, never handed out. A source that can't be had is logged and counted (`basera_warm_source_errors_total`), and no slots are restored until it can |

Non-goals: per-copy changes to what a fork holds (copies of a logged-in session share its cookies
and tokens, see Security), snapshot storage quotas, and forks across tenants.

## Design

### Undo tools

The tools are thin: each maps onto the existing snapshot or rollback call, and skips the step
that would start a suspended agent first. In a cluster the router answers `tools/snapshot_*`
itself, as it answers the snapshot routes, since chunks hold no store credentials.

A rollback stops the agent's sandbox, so calls in flight on it end; the reply says the agent was
rolled back. A rollback called from inside the agent (its own program calling the API) ends that
call too: such callers save and roll back, a supervisor decides when.

### Branching

`forks` checks that every copy's name is free, saves `forks-<time>` with memory when no `snapshot`
is given, and creates the copies in parallel, each by the path one fork takes, so quotas, ports
and sealing apply to each as to any fork. In a cluster the router places each copy, and each
chunk downloads its copy. Sharing one download between copies on a host is left for later.

### Warm slots from a snapshot

A slot of a class with `warmFrom` is made by the restore path a fork takes: fetch the snapshot
(bound to the source agent, so sealed snapshots open), install it under the slot's uid, restore
it, and keep the slot paused at the background CPU weight. It is claimed like any slot, after
checking that its source is still the class's and still the same snapshot. An agent that asks for
the class's state when no slot is free is forked from the same snapshot where it lands. In a
cluster, a chunk asks its router for the presigned download (only for a tenant its pool runs),
and the router places such forks as warm creates of the class.

ADR-056 rejected restoring on claim, which queues every create behind a restore. Here the
restore happens ahead of time, while nobody waits.

## Security

| Concern | Handling |
|---|---|
| A class taking another tenant's snapshot as its warm source | `warmFrom` names an agent in the class's tenant; sealed snapshots are bound to their source and open nowhere else |
| Copies of a logged-in session | Every copy carries the same cookies and tokens; sites may see one session from several places, and a rotated token fails in the other copies. Documented, not prevented |
| Who can start from a saved session | Whoever can create agents of the class in its tenant; deleting the snapshot stops new slots and discards waiting ones |
| A model rolling back other work | A rollback ends calls in flight on that agent only |

## Compatibility

Additive: three tools (the catalog grows from 16 to 19), one route, one AgentClass field and one
status field. Slots of classes without `warmFrom` are made and claimed as before.
