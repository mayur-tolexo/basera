# RFC-0009: Agents survive a lost chunk

| | |
|---|---|
| Status | Built for 0.5.0 (ADR-065) |
| Builds on | RFC-0004 (cluster mode), ADR-038 (lost chunks), ADR-043 (`snapshot_current`), ADR-049 (named snapshots) |

## Summary

A chunk that missed its lease for `--lost-after` lost its agents: running ones became `Failed`
and any with a snapshot moved to it, however old. A returning chunk then deleted its copies.
A network blip or a slow restart destroyed work that still existed. Now an agent waits for its
chunk unless its snapshot is current, moves to its last durable copy only after `--move-after`,
and a chunk deletes a copy only once nothing newer is lost by it.

## Problem

Measured on a two-chunk cluster, one chunk cut off from the routers for 180 s (`--lost-after`
120 s):

| Agent | Before | Effect |
|---|---|---|
| Running, no snapshot | `Failed` at 140 s, still `Failed` after the chunk returned | The returning chunk deleted its files, the only copy |
| Running, snapshot from an earlier suspend | Moved, restored from that snapshot | Work since then gone; the returning chunk deleted the newer copy |
| Suspended, current snapshot | Moved | Correct |

Fencing worked: the cut-off chunk refused routed calls.

## Goals

| # | Goal |
|---|---|
| G1 | An agent whose newest state is only on a lost chunk is `Lost`: it keeps its chunk and epoch, calls get `503 agent_lost` with the time it was lost, and it continues where it was, processes included, if the chunk renews |
| G2 | After `--move-after` (15 min) it is unlinked to wake elsewhere from its durable copy, journalled `restored_from_backup` with the copy's age; with none it is `Failed`, still on the chunk. If the chunk returns holding its copy before anyone woke it, it is the chunk's again |
| G3 | A chunk deletes a copy only if the agent was deleted, or moved on at a newer epoch, and only while the copy is still that one. A copy newer than what the agent woke from is first uploaded as a named snapshot `rescued-<time>` (kept `--rescue-retention`, 7 days) |
| G4 | Running agents can keep a durable copy of their files: `durability.backupEvery`, files only, never paused, skipped when nothing changed |
| G5 | Two copies never run at once: a chunk cut off nearly `lease + lostAfter + moveAfter` suspends every agent that might wake elsewhere, and starts them again when it is back |

Non-goals: replicating memory (a checkpoint stops a sandbox), synchronous file replication, and
a returning chunk whose disk was replaced under the same id (as before, its agents answer
`404` until deleted).

## Design

```mermaid
stateDiagram-v2
    Running --> Lost: lease missed for lostAfter
    Suspended --> Lost: lease missed, snapshot not current
    Suspended --> Unlinked: lease missed, snapshot current
    Lost --> Running: chunk renews (earlier phase back)
    Lost --> Unlinked: moveAfter, durable copy exists
    Lost --> Failed: moveAfter, no copy
    Failed --> Running: chunk renews
    Unlinked --> Adopted: its chunk reports its copy, if unlinked at moveAfter and not woken
    Unlinked --> Woken: next call, on a chunk with room
```

`Unlinked` is `Suspended` with no chunk, at epoch + 1, as before.

### Store

| Change | Detail |
|---|---|
| Phase `Lost` | Set by `mark_chunk_lost` on every agent of the chunk except those `Suspended` with a current snapshot (the scale-down's `RELEASABLE` test). Chunk and epoch stay, so no other chunk can take it. Lost agents count toward a tenant's running quota |
| `agents.lost_from` | The phase before `Lost`, kept until the agent next wakes. `renew_chunk` puts it back on the chunk's Lost and Failed agents before it recomputes the chunk's reservation |
| `agents.moved_from` | The chunk an agent was unlinked from at `--move-after`. While set, no wake places the agent there, the chunk counts as holding an agent (never drained) and is never forgotten. Cleared only when the chunk's copy is adopted or rescued, when the chunk's complete list of copies lacks it, or after `--rescue-retention` |
| `adopt_copy`, `finish_adopt` | Give an unlinked agent nobody woke back to the chunk reporting its copy: compare-and-set to that chunk at epoch + 1 (epochs only grow), room reserved if its spec runs it, then its phase once the chunk took the current spec |
| `agents.ran_epoch` | Set by trigger when an agent runs. A stale start that ran at its epoch stays Suspended on its chunk, which holds its newest state; one that didn't is unlinked at epoch + 1 to wake from its snapshot |
| `record_snapshot(…, current)` | A backup is recorded with `snapshot_current = false`, and refused while the agent isn't Starting, Running or Paused or its snapshot is current: a backup never replaces what a suspend kept |
| `named_snapshots.rescue` | Marks rescued copies: they expire, and never count toward `spec.snapshots.keep` |

Migration 15 adds the columns and updates the trigger; `Lost` is a new value of the existing
text column.

### Router

| Piece | Behaviour |
|---|---|
| Controller | Each pass: mark lapsed chunks lost, move agents Lost for longer than `--move-after`, forget rescues that won't come, expire rescued snapshots |
| Calls and updates | `Lost`: `503 agent_lost`, `Retry-After: 30`, details `{chunk, lost_since}`. `Failed`: `409 agent_failed`, saying it comes back if its chunk does |
| Lease answer | `giveUpAfterSeconds`: `ttl + lostAfter + moveAfter`; each assignment says whether the agent has a durable copy |
| Wake after a move | Passes `?backup_taken_ms=` on the restore, so the chunk journals `restored_from_backup` with the age; older chunks ignore the query |
| `POST /cluster/v1/placements` | The chunk's complete list of copies it holds but isn't assigned. Each gets `keep`, `drop` (deleted, or moved on) or `rescue` (woken elsewhere since it was unlinked from this chunk). One whose agent was unlinked and never woke is adopted in the background (the agent is claimed at a new epoch, the chunk is sent its current spec with that placement, nothing is restored) and the chunk hears `keep`. Agents waiting for this chunk's copy that the list lacks stop waiting |
| `POST /cluster/v1/snapshots/rescue`, `…/rescued` | Claim `rescued-<time>` at the agent's current epoch and presign its upload; record it and clear `moved_from` |
| `POST /cluster/v1/backups/upload`, `…/record` | Presign a backup without claiming it (no move or drain waits for a backup), and record it as not current. New paths, so an older router refuses them |
| Metric | `basera_cluster_agents_lost{pool}` |

### Chunk

| Piece | Behaviour |
|---|---|
| Fenced | Refuses routed calls, keeps its sandboxes running, resumes serving on renewal. Without a renewal for `giveUpAfterSeconds` less two renewals and 30 s for checkpoints, it suspends every agent that might wake elsewhere, so two copies don't both run. Only an agent its last renewal marked `durable: false`, and that recorded no snapshot or backup since, keeps running: it fails in place, never moves. An agent placed on the chunk after that renewal, or one whose copy was recorded through a router the chunk still reaches, is suspended. A suspend keeps files, and memory where the runtime checkpoints it: an agent with devices suspends files-only (RFC-0007), so its processes are lost and its jobs start over from its files. Once that suspend is done, the first renewal starts again those still assigned to it. `[cluster] suspend_when_cut_off` (Helm `cluster.recovery.suspendWhenCutOff`, default on) turns this off: a chunk can't tell a partition from all routers being down, so a control-plane outage of about `moveAfter` suspends agents fleet-wide until the routers return |
| Unassigned copies | The full list of copies the assignments leave out (older than 10 s) goes to `/placements` when one is new, a rescue is due again, or a minute has passed, an empty list included. A chunk that can't list its copies reports nothing. An error, such as an older router's 404, keeps everything |
| Drop | Deletes the copy only if its uid and epoch labels still match, checked and deleted in one store transaction; drops run before any rescue |
| Rescue | Suspends the copy if it still runs, uploads it with the named-snapshot capture, records it, then drops it |
| Backups | Every 10 s, each running agent whose `backupEvery` (plus up to a tenth, per agent) has passed is scanned: path, size, mode, inode, mtime and ctime of the workspace and a root agent's upper layer, opened without following symlinks. Unchanged: nothing written. Changed: uploaded one at a time on permits of their own, so they never delay a suspend's upload |

A backup is a fuzzy copy: files are read one after another while the agent runs, not at one
point in time, so a database's file and its log, or a repository's objects and refs, can
disagree in it. A file that shrinks while it is read fails the backup, and the next round
tries again. Suspend an agent for a consistent copy.

| Setting | Default | Meaning |
|---|---|---|
| `--move-after` (Helm `cluster.router.moveAfter`) | `900` s | How long a Lost agent waits for its chunk |
| `--rescue-retention` (`cluster.router.rescueRetention`) | `604800` s | How long rescued snapshots are kept; a copy of an agent nobody woke is rescued, not dropped, after it |
| `[cluster] suspend_when_cut_off` (`cluster.recovery.suspendWhenCutOff`) | `true` | Suspend agents of a chunk cut off nearly as long as the cluster waits, and resume them after |
| `[agents] backup_every` (`agents.backupEvery`) | `off`; the chart sets `15m` on chunks | Backup interval when the class doesn't say |
| AgentClass `durability.backupEvery` | unset | Per class; `off` turns backups off; anything but `off`, `never` or a duration is refused |

Backups upload the whole tar when anything changed. Content-addressed uploads would need a new
snapshot format; that is a follow-up.

| Metric | Labels | Meaning |
|---|---|---|
| `basera_backups_total` | `result`: `uploaded`, `unchanged`, `skipped`, `failed` | Backup rounds |
| `basera_backup_age_seconds` | | Oldest durable copy among running agents taking backups |

## Requirements

| # | Requirement | Met by |
|---|---|---|
| N1 | No copy deleted while it may be the newest | G3's verdicts, checked against the copy at delete time; any doubt keeps |
| N2 | A chunk back within `moveAfter` serves again within seconds | Phases restored in the renewal's transaction |
| N3 | A backup of an unchanged agent writes nothing | The scan |
| N4 | Every case visible | `Lost` with a status reason, `lost` events, `agent_lost`, the metrics above |

## Alternatives

| Option | Verdict |
|---|---|
| Lower `lostAfter` | Moves sooner, loses more |
| Network storage for workspaces | Every write crosses the network; a platform may still mount one |
| Periodic memory checkpoints | Each pauses the agent |
| Verdicts in the lease response | Puts a store read per copy on every 2 s renewal; a separate call runs only when copies exist |

## Compatibility

| Mix | Behaviour |
|---|---|
| Old router, migrated store | Can't parse `Lost`: while a chunk is lost, a call to one of its agents, or a listing that includes one, answers 500 there. The chart replaces routers one at a time, so finish the router rollout before touching chunks, and avoid it while a chunk is down |
| Old router as controller | Old behaviour (Failed, moved to any snapshot) |
| New chunk, old router | `/placements` and the backup paths are 404: the chunk keeps every copy, takes no backups, and never suspends its agents when cut off |
| Old chunk, new router | Lost and Failed agents stay assigned, so it keeps them; it drops moved copies without a rescue |
| Old chunk, class with `durability` | Refused (unknown field): set it after chunks are upgraded; the chart's `agents.backupEvery` is safe |

Upgrade routers first, then chunks.
