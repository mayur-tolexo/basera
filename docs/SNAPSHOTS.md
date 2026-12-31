# Snapshots, rollback and fork

A **snapshot** saves an agent as it is right now under a name you choose. You can later **roll
back** the agent to that snapshot (put it back exactly as it was), or **fork** it: start a new,
separate agent from the snapshot. Use them before a risky step, to undo a bad run, or to try
several ideas side by side from the same starting point.

- [Before you start](#before-you-start)
- [Save a snapshot](#save-a-snapshot)
- [Roll back](#roll-back)
- [Fork an agent](#fork-an-agent)
- [A worked example](#a-worked-example)
- [What a snapshot holds](#what-a-snapshot-holds)
- [Suspend, checkpoint and restore](#suspend-checkpoint-and-restore)
- [Storage and retention](#storage-and-retention)
- [In a cluster](#in-a-cluster)
- [Errors and limits](#errors-and-limits)
- [API reference](#api-reference)

## Before you start

Snapshots live in a **snapshot store**: a directory or an S3-compatible bucket. Without one,
every snapshot call answers `501 snapshots_unavailable`.

On a single daemon, configure `[snapshots]` in `/etc/basera/basera.toml`:

```toml
[snapshots]
kind = "local"
dir = "/mnt/backup/basera"     # ideally another disk
```

or, for S3 (AWS, MinIO, Ceph, R2, ...):

```toml
[snapshots]
kind = "s3"
s3_endpoint = "https://s3.us-east-1.amazonaws.com"
s3_bucket = "my-basera-snapshots"
s3_credentials_file = "/etc/basera/s3"   # access_key = ... and secret_key = ... lines
```

With `basera up`, set the same through the environment:

```sh
BASERA_SNAPSHOTS__KIND=local BASERA_SNAPSHOTS__DIR=$HOME/basera-snapshots basera up
```

In cluster mode the routers hold the store (`cluster.snapshots` in the Helm chart, see
[INSTALL.md](INSTALL.md#kubernetes)); chunks need nothing.

**Large snapshots.** Anything over 1 GiB goes up to S3 in parts, so there is no 5 GiB limit.
Give the bucket a lifecycle rule that aborts incomplete multipart uploads after a day: an upload
cut off by a killed node leaves parts that nothing else deletes.

The curl examples below talk to the local socket:

```sh
S=~/.basera/run/basera.sock
A=http://basera/apis/basera.dev/v1alpha1/agents
```

For a remote daemon or a router, use `curl -H "Authorization: Bearer $BASERA_TOKEN"
$BASERA_URL/apis/basera.dev/v1alpha1/agents/...` instead.

## Save a snapshot

```sh
basera snapshot demo before-upgrade
# agent/demo snapshot before-upgrade saved: files, 12.0 KiB in 9 ms
```

```sh
curl -s --unix-socket $S -X POST $A/demo/snapshots -d '{"name":"before-upgrade"}'
# {"snapshot":"before-upgrade","size":12288,"memory":false,"created_at":"2026-12-01T10:00:00Z"}
```

Names are 1 to 63 lowercase letters, digits and `-`, and unique per agent. The agent keeps
running: a Light agent is frozen for the few milliseconds its files take to copy, and a gVisor
agent pauses while its memory is saved (see [What a snapshot holds](#what-a-snapshot-holds)).

List and delete:

```sh
basera snapshots ls demo
# NAME                             SIZE         KEPT           AGE
# before-upgrade                   12.0 KiB     files          2m
basera snapshots rm demo before-upgrade
```

```sh
curl -s --unix-socket $S $A/demo/snapshots
curl -s --unix-socket $S -X DELETE $A/demo/snapshots/before-upgrade
```

## Roll back

Rolling back puts the agent back to a snapshot in place: it keeps its name, its uid and its
journal, and its files (and, on gVisor, its memory and processes) become the snapshot's. Files
written since are gone. A running agent is stopped and started again from the snapshot; a
stopped one stays stopped and comes back from the snapshot on its next call.

```sh
basera rollback demo before-upgrade
# agent/demo rolled back to before-upgrade (files) in 31 ms, now Running
```

```sh
curl -s --unix-socket $S -X POST $A/demo/rollback -d '{"snapshot":"before-upgrade"}'
# {"rolledBack":"before-upgrade","memory":false,"phase":"Running"}
```

The journal records it as `rolled_back` (`basera events demo`). A snapshot that can't be
unpacked (`422 bad_snapshot`) leaves the agent's files as they were; a running agent has already
been stopped by then, so it is left `Suspended` and starts over those files on its next call.

```mermaid
flowchart LR
    API["API or CLI"]:::cp -- "POST .../snapshots" --> SRC["agent demo"]:::dp
    SRC -- "files, and memory on gVisor" --> N[("named/tenant/uid/<br/>before-upgrade.tar")]:::store
    API -- "POST .../rollback" --> RB["demo stopped,<br/>files and checkpoint replaced,<br/>started again"]:::dp
    N --> RB
    API -- "PUT with spec.from" --> FK["new agent demo-try<br/>own uid and journal,<br/>starts at once"]:::star
    N --> FK
    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

## Fork an agent

A fork is a new agent, with its own uid and journal, that starts from another agent's snapshot.
Nothing it does reaches the agent it came from.

```sh
basera fork demo demo-try --snapshot before-upgrade
# agent/demo-try forked from demo/before-upgrade in 14 ms
basera fork demo demo-now              # from demo as it is now, running or not
```

Forking a running agent needs no snapshot of your own. On gVisor the fork gets its memory and
running processes too (a Python variable, a dev server); the source pauses only for the
checkpoint and runs on. On Light the source is frozen while its files are copied.

`basera fork` copies the source's spec (class, policy, resources, image, ports) and adds `from`.
Slugs are unique, so the fork's ports get their own instead of the source's. Through the API,
create the agent with `spec.from`; a slug another agent holds is refused (409), as on any create:

```sh
curl -s --unix-socket $S -X PUT $A/demo-try -d '{
  "apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "demo-try"},
  "spec": {"class": "default", "from": {"agent": "demo", "snapshot": "before-upgrade"}}}'
```

Without `snapshot`, Basera saves the source as it is now into a snapshot named
`fork-<new agent>`, uses it, and deletes it once the fork has its copy, even if you hang up
before the fork is created. It never counts toward `spec.snapshots.keep`. A new fork begins
`Suspended` with the snapshot in place and then starts from it at once, as an agent its owner
resumes does: on gVisor from the saved memory, which takes about as long as waking a suspended
agent plus the download. A fork created with `state: Suspended` stays asleep until you set it
`Running`, and then starts at once too. `from` is read only when the agent is created; changing
it later does nothing.

### Many copies at once

To try several plans from one point, fork the agent into copies in one call:

```sh
basera fork demo try --count 4      # agents try-1 to try-4
```

`POST .../forks` with `{"count": 4}` saves the agent once, memory included, forks every copy from
that snapshot and deletes it once they have it. Name a `snapshot` to fork from one of yours (it
is kept), a `prefix` for the copies' names (the agent's own by default), and `"running": false`
to start each copy on its first call instead. Every copy is checked for a free name before any
is made: an existing one is `409 already_exists`, and nothing changes. The answer gives each
copy's name, and an `error` for any that failed; the others are made anyway.

Copies of a logged-in session share its cookies and tokens. A site may see one session from
several places, and a token one copy rotates stops working in the others.

### Undo from inside the agent

Where a snapshot store is set up, an agent has three tools of its own, so a model driving it
can save before a risky step and undo a wrong one:

| Tool | Input | Does |
|---|---|---|
| `snapshot_save` | `name`, `memory?` | Saves the agent as a snapshot, as `POST snapshots` does; it keeps running |
| `snapshot_rollback` | `name` | Rolls the agent back, as `POST rollback` does |
| `snapshot_list` | | Its snapshots, oldest first |

They never start a suspended agent to do it. A rollback ends the calls running on the agent,
including one its own program made, so a program inside the agent should save, and leave
rolling back to whoever drives it. In a cluster the router answers them, as it answers the
snapshot routes.

## A worked example

Save the agent before a risky step, roll back if the step fails, then fork three copies to try
three options in parallel from the same point:

```sh
basera exec proj -- sh -c 'echo "def f(): return 1" > app.py'
basera snapshot proj before-upgrade

if ! basera exec proj -- sh -c 'pip install --upgrade somelib && python -m pytest'; then
  basera rollback proj before-upgrade      # back to the working state
fi

for opt in a b c; do
  basera fork proj "proj-$opt" --snapshot before-upgrade
done
basera exec proj-a -- python3 -c 'print("option a")' &
basera exec proj-b -- python3 -c 'print("option b")' &
basera exec proj-c -- python3 -c 'print("option c")' &
wait

basera snapshot proj-b winner              # keep the one that worked
basera rm proj-a proj-c
```

`scripts/e2e.sh` runs the same steps (save, change files, roll back, fork, check the fork's files)
on every CI run, and on gVisor checks that a fork keeps the source's Python variables.

## What a snapshot holds

| | Light | gVisor |
|---|---|---|
| Files under `/workspace` | yes | yes |
| Memory, running processes, interpreter state (`basera python` variables) | no | yes |
| What a `root: true` agent installed (its overlay root) | n/a | yes |
| The agent's spec, class and tenant policy (for the record) | yes | yes |
| Pause while saving a running agent | the time to copy its files (frozen) | checkpoint, copy, restore |

A snapshot is one tar, encrypted when a key is configured, with these top-level parts:

| Part | Holds |
|---|---|
| `basera/manifest.json` | The record: the agent, its class and the tenant's `default` Policy, env values left out (or sealed, see [Storage and retention](#storage-and-retention)) |
| `workspace/` | The agent's files |
| `checkpoint/` | gVisor only: the memory image and the files beside it (see [Suspend, checkpoint and restore](#suspend-checkpoint-and-restore)) |
| `upper/` | A root agent's overlay layer, deletions stored as OCI whiteouts |

On gVisor, runsc can't save memory without stopping the sandbox, so Basera saves it, copies the
files and memory together while it is stopped (so they match), and restores it in place. runsc's
checkpoint and restore measured 33 ms and 38 ms on the bench host (ADR-027); copying adds the time
to write the memory image. A suspended
agent is saved as it lies: with its memory when it was suspended with one.

The `memory` field (`KEPT` in `basera snapshots ls`) says which you got.

## Suspend, checkpoint and restore

Named snapshots sit beside the copy Basera keeps of every suspended agent, which is what lets an
agent wake on another node or after its disk is lost. You don't call anything for it.

```mermaid
flowchart LR
    S["Suspend<br/>idle, owner or scale-down"]:::cp --> C["gVisor: runsc checkpoint<br/>Light: sandbox stops"]:::dp
    C --> D[("checkpoint dir<br/>memory image, procs.json,<br/>parked.json, runtime.json,<br/>basera-exec")]:::store
    D --> P["pack in the background<br/>record, workspace,<br/>checkpoint, upper"]:::cp
    P --> ST[("snapshot store<br/>tenants/tenant/uid/")]:::store
    R["Next call, or<br/>state Running"]:::cp --> W{"files on<br/>this node?"}:::cp
    W -- no --> F["fetch and unpack"]:::star
    ST --> F
    F --> X{"checkpoint, on a<br/>runtime that restores?"}:::cp
    W -- yes --> X
    X -- yes --> RS["runsc restore<br/>processes followed again"]:::dp
    RS -- "fails or times out" --> FR["fresh sandbox over its files<br/>journal restore_failed"]:::star
    X -- no --> FS["fresh sandbox over its files"]:::dp
    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

- **Suspend.** On gVisor the sandbox is checkpointed into the agent's checkpoint directory; if
  the checkpoint fails it is stopped instead, keeping only files. On Light it is stopped, and
  background processes end (`killed`). The journal's `lifecycle` event says what was `kept`
  (`memory` or `files`).
- **Beside the memory image.** `procs.json` lists the background processes (`process_start`)
  running at the checkpoint, with the end of their logs, so after a restore `process_get`,
  `process_logs` and `process_kill` reach the same processes under the same ids. `parked.json`
  holds the interpreter contexts and the ids of commands still running inside, so a daemon that
  restarted can reattach them. `runtime.json` stamps the runsc version and OCI spec the
  checkpoint was written under, and `basera-exec` is the sandbox's pid 1 binary, whose release
  and SHA-256 the stamp records: gVisor reads a restored process's code from its file again, so
  the checkpoint restores with the pid 1 it started with, not a later release's. The stamp also
  records what the sandbox ran programs from (the image's pin, or its digest). One whose binary
  doesn't match its stamp, older than `[gvisor] min_exec_version`, or whose files changed comes
  back from its files. The SHA-256 catches a corrupt or mismatched copy, not tampering: against
  that, encrypt snapshots (`[snapshots] secret_key_file` with `require_encryption`).
- **Store.** With a snapshot store, the suspended agent is packed and uploaded in the background
  (`snapshot_saved`, or `snapshot_failed` after retries). A newer suspend supersedes it, and an
  agent that started again while it was packed is not uploaded (the copy could be torn).
- **Restore.** A suspended agent whose files are gone from the node is fetched from the store
  first (`snapshot_restored`); with none in the store it starts fresh (`snapshot_missing`), and
  a store it can't read fails the call with `503 snapshot_unavailable` rather than start it
  empty. A checkpoint is restored only by the runsc that wrote it (the current one, or one kept
  in `runsc_previous` after an upgrade), and moves between nodes only when they share a CPU
  feature baseline ([INSTALL.md](INSTALL.md#upgrade-and-uninstall)). A restore that fails or
  times out starts a fresh sandbox over the same files: memory and processes are lost, the
  journal records `restore_failed` with `kept: files`, and `basera_restore_fallbacks_total`
  counts it.

## Storage and retention

- Snapshots are stored under `named/<tenant>/<agent uid>/<snapshot>.tar` in the snapshot store.
  Suspend copies live apart, under `tenants/<tenant>/<agent>/` (the agent's uid on a single
  daemon, its name in a cluster), so a suspend never replaces a snapshot. A new agent with the
  same name as a deleted one never sees the old one's snapshots.
- They are kept until you delete them. To cap them, set `spec.snapshots.keep` on the agent: each
  new snapshot then deletes the oldest beyond that many. The snapshot a fork takes for itself
  doesn't count and never deletes one of yours.

  ```yaml
  spec:
    class: default
    snapshots: {keep: 5}
  ```

- With `[snapshots] secret_key_file` (on a chunk, Helm `cluster.snapshots.keySecretName`) named
  snapshots and suspend copies are encrypted on the node before they reach the store: AES-256-GCM
  under a fresh data key per snapshot, bound to the agent (`<tenant>/<uid>`, in a cluster its
  cluster uid), so one can't be restored as another agent. A fork opens its source's snapshot as
  the source. `previous_key_files` keeps old keys for reading after a rotation. Without a key they
  are stored in the clear, and a chunk warns at start ([GUIDE.md](GUIDE.md#encrypted-snapshots),
  [RFC-0008](rfcs/0008-encrypted-snapshots.md)).
- Deleting an agent removes its snapshots from `basera snapshots ls` at once. On a single daemon
  their files are removed by the janitor when `[janitor] prune_snapshots = true`; in a cluster
  they are deleted with the agent.
- In a cluster, an agent suspended for a day is released from its chunk, which frees its copy
  there. It wakes from the store on any chunk, memory included. Setting:
  `--release-suspended-after` (Helm `cluster.router.releaseSuspendedAfter`).
- In a cluster, an hourly sweep deletes suspend copies and backups that nothing refers to and
  that are over a day old, such as a backup still uploading when its agent was deleted. Named
  snapshots are never swept. Settings: `--snapshot-gc-every`, `--snapshot-gc-grace` (Helm
  `cluster.router.snapshotGcEvery`, `snapshotGcGrace`).

## In a cluster

Routers keep track of snapshots in Postgres and give the chunk holding the agent a URL that can
upload (or download) exactly one snapshot, so chunks never hold store credentials.

- Saving: the router reserves the name, the chunk saves the agent and uploads it, and the router
  records it only if the agent is still the same one at the same placement. An agent the cluster
  put to sleep is woken first; one its owner suspended and that has no chunk is refused with
  `409 agent_suspended` (resume it first).
- Rolling back: the chunk downloads the snapshot and rolls the agent back.
- Forking: the fork is placed like any new agent, on any chunk of the tenant's pool with room,
  given the snapshot, and then set to the state you asked for, so it starts at once. Like any new
  agent, it has no copy of its own until its first backup or suspend. If its chunk is lost before
  then, it waits for that chunk (`Lost`) instead of waking elsewhere.
- Backups: chunks back up running agents' changed files every 15 minutes in the chart
  (`agents.backupEvery`). If a chunk is lost, its agents wake on another chunk after `moveAfter`
  (15 min), from their newest backup or suspend copy. If the chunk comes back with newer copies,
  it uploads them as named snapshots `rescued-<time>`, kept 7 days (`--rescue-retention`). See
  [RFC-0009](rfcs/0009-lost-chunks.md).

## Errors and limits

| Status | Code | When |
|---|---|---|
| 404 | `not_found` | No such agent, or the fork's `from.agent` doesn't exist |
| 404 | `snapshot_not_found` | The agent has no snapshot by that name |
| 409 | `snapshot_in_progress` | Another snapshot or rollback of the same agent is running; retry |
| 409 | `snapshot_exists` | The agent already has a snapshot by that name |
| 409 | `fenced` | (Cluster) the agent moved or was replaced while it was being saved; retry |
| 409 | `agent_suspended` | (Cluster) the agent is suspended by its owner and has no chunk |
| 409 | `agent_running` | The fork was started before its snapshot was in place; nothing is left behind, retry |
| 422 | `invalid_name` | The snapshot name isn't 1 to 63 lowercase letters, digits and `-` |
| 422 | `bad_snapshot` | The stored snapshot can't be unpacked, or is encrypted with a key this daemon lacks, for another agent, or damaged; the agent's files are unchanged |
| 500 | `snapshot_failed` | The checkpoint of a running gVisor agent failed; nothing was saved |
| 501 | `snapshots_unavailable` | No snapshot store is configured |
| 507 | `insufficient_storage` | The disk or the store is out of room |
| 502 | `snapshot_store_unavailable` | The store failed or refused |

Limits: one snapshot or rollback per agent at a time; a whole snapshot is copied each time (no
deduplication yet); snapshots don't count against tenant quotas; forking at a point in an agent's
journal (rather than at a snapshot) is not available yet. After `basera snapshots restore` rebuilds
a lost database, named snapshots stay in the store but are not listed again.

## API reference

All paths are under `/apis/basera.dev/v1alpha1/agents/{name}`, with the caller's tenant.

**`POST .../snapshots`**: save a snapshot.

```json
{"name": "before-upgrade"}
```

| Field | Type | Meaning |
|---|---|---|
| `name` | string | The name: lowercase letters, digits and `-` |
| `memory` | boolean | `false` keeps files only. Default `true`: memory too, where the runtime checkpoints |

A files-only snapshot never checkpoints the agent, and leaves out a suspended agent's checkpoint.
A rollback to it starts the agent fresh with its files: no process from before survives. In a
cluster, a chunk older than 0.5.4 refuses `memory: false` (`422`) rather than keep memory.

`201 Created`:

```json
{"snapshot": "before-upgrade", "size": 12288, "memory": false, "created_at": "2026-12-01T10:00:00Z"}
```

| Field | Type | Meaning |
|---|---|---|
| `snapshot` | string | The name |
| `size` | integer | Bytes stored |
| `memory` | boolean | Whether it holds memory and processes (gVisor), not only files |
| `created_at` | RFC 3339 time | When it was saved |

**`GET .../snapshots`**: `200` with `{"items": [<snapshot>, ...]}`, oldest first.

**`DELETE .../snapshots/{snapshot}`**: `200` with `{"deleted": "<snapshot>"}`.

**`POST .../rollback`**: roll back.

```json
{"snapshot": "before-upgrade"}
```

`200`: `{"rolledBack": "<snapshot>", "memory": <boolean>, "phase": "Running" | "Suspended"}`.

**Agent spec fields**

| Field | Type | Meaning |
|---|---|---|
| `spec.from.agent` | string | Fork from this agent (same tenant). Read only at creation. |
| `spec.from.snapshot` | string, optional | Its snapshot to start from; unset forks the agent as it is now |
| `spec.snapshots.keep` | integer, optional | Keep at most this many snapshots, deleting the oldest |

Errors use the usual `{code, message, details}` shape with the codes in
[Errors and limits](#errors-and-limits). The CLI commands are in
[REFERENCE.md](REFERENCE.md#command-line), and the design is ADR-049 in
[DECISIONS.md](DECISIONS.md).
