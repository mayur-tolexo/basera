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

The journal records it as `rolled_back` (`basera events demo`).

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
before the fork is created. It never counts toward `spec.snapshots.keep`. A new fork is `Suspended`
with the snapshot in place, so its first call resumes it: on gVisor, from the saved memory, which
takes about as long as waking a suspended agent plus the download. `from` is read only when the
agent is created; changing it later does nothing.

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
| The agent's spec, class and tenant policy (for the record) | yes | yes |
| Pause while saving a running agent | the time to copy its files (frozen) | checkpoint, copy, restore |

On gVisor, runsc can't save memory without stopping the sandbox, so Basera saves it, copies the
files and memory together while it is stopped (so they match), and restores it in place. runsc's
checkpoint and restore measured 33 ms and 38 ms on the bench host (ADR-027); copying adds the time
to write the memory image. A suspended
agent is saved as it lies: with its memory when it was suspended with one.

The `memory` field (`KEPT` in `basera snapshots ls`) says which you got.

## Storage and retention

- Snapshots are stored under `named/<tenant>/<agent uid>/<snapshot>.tar` in the snapshot store,
  apart from the copies Basera keeps of suspended agents, so a suspend never replaces one. A new
  agent with the same name as a deleted one never sees the old one's snapshots.
- They are kept until you delete them. To cap them, set `spec.snapshots.keep` on the agent: each
  new snapshot then deletes the oldest beyond that many. The snapshot a fork takes for itself
  doesn't count and never deletes one of yours.

  ```yaml
  spec:
    class: default
    snapshots: {keep: 5}
  ```

- With `[snapshots] secret_key_file` (on a chunk, Helm `cluster.snapshots.keySecretName`) they are
  encrypted, and a fork opens its source's snapshot as the source
  ([GUIDE.md](GUIDE.md#encrypted-snapshots)).
- Deleting an agent removes its snapshots from `basera snapshots ls` at once. On a single daemon
  their files are removed by the janitor when `[janitor] prune_snapshots = true`; in a cluster
  they are deleted with the agent.

## In a cluster

Routers keep track of snapshots in Postgres and give the chunk holding the agent a URL that can
upload (or download) exactly one snapshot, so chunks never hold store credentials.

- Saving: the router reserves the name, the chunk saves the agent and uploads it, and the router
  records it only if the agent is still the same one at the same placement. An agent the cluster
  put to sleep is woken first; one its owner suspended and that has no chunk is refused with
  `409 agent_suspended` (resume it first).
- Rolling back: the chunk downloads the snapshot and rolls the agent back.
- Forking: the fork is placed like any new agent, on any chunk of the tenant's pool with room,
  then given the snapshot. Like any new agent, it has no saved copy of its own until it first
  suspends, so if its chunk is lost before then it becomes `Failed`; fork it again.

## Errors and limits

| Status | Code | When |
|---|---|---|
| 404 | `not_found` | No such agent, or the fork's `from.agent` doesn't exist |
| 404 | `snapshot_not_found` | The agent has no snapshot by that name |
| 409 | `snapshot_in_progress` | Another snapshot or rollback of the same agent is running; retry |
| 409 | `snapshot_exists` | The agent already has a snapshot by that name |
| 409 | `fenced` | (Cluster) the agent moved or was replaced while it was being saved; retry |
| 409 | `agent_suspended` | (Cluster) the agent is suspended by its owner and has no chunk |
| 422 | `invalid_name` | The snapshot name isn't 1 to 63 lowercase letters, digits and `-` |
| 422 | `bad_snapshot` | The stored snapshot can't be unpacked, or is encrypted with a key this daemon lacks, for another agent, or damaged; nothing was changed |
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
