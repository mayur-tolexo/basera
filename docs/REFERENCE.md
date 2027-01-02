# Reference

The command line and the daemon's configuration. The [README](../README.md) shows them in use.

## Command line

`basera --help` lists the commands by group, and `basera <command> --help` shows each one's
options with examples. `--socket`, `--url`, `--token` and `--ca` (the Connection options) work
with every command; `basera --url URL --token T ...` runs any command against a remote daemon or
router.

**Getting started**

| Command | Does |
|---|---|
| `basera up [--tenant T] [--allow-without-cgroup]` | Start a per-user daemon in the foreground (state in ~/.basera); `--allow-without-cgroup` runs Light agents without limits where no cgroup is delegated |
| `basera doctor [--json]` | Report kernel, Landlock, seccomp, cgroups, namespaces, runsc and KVM support |
| `basera doctor --accelerators [--runsc PATH] [--driver VERSION] [--config FILE] [--json]` | Each accelerator class on this host: its devices, the driver, and whether each runsc drives them; `--runsc` and `--driver` check a target before an upgrade. Exits 1 when devices would be left with no runsc to drive them |

**Run code in an agent** (the agent is created from the `default` class on first use)

| Command | Does |
|---|---|
| `basera exec AGENT [-e K=V] [-w DIR] [--timeout S] -- CMD...` | Run any command, stream its output, exit with its code |
| `basera exec -it AGENT [-e K=V] [-w DIR] -- CMD...` | Run CMD in a terminal with your keyboard, as `basera shell` does; `-t` alone sends no input |
| `basera exec -i AGENT [-e K=V] [-w DIR] -- CMD...` | Run CMD with your stdin, stdout and stderr as its own, byte for byte, no terminal; exits with its code (128 + the signal if killed) |
| `basera port-forward AGENT [LOCAL:]REMOTE` | Listen on 127.0.0.1:LOCAL and tunnel each connection to port REMOTE on the agent's loopback; LOCAL 0 picks one. The port needn't be exposed |
| `basera run AGENT FILE [--with PROG] [-e K=V] [--timeout S] [-- ARGS...]` | Copy a local script into /workspace and run it, choosing the interpreter by extension (`.py` `.js` `.ts` `.sh` `.pl` `.rb` `.php` `.go` `.lua` `.c` `.cpp`) |
| `basera python AGENT [-c CODE \| FILE] [--context NAME]` | Run Python in the agent's persistent interpreter: variables and imports survive between calls |
| `basera shell AGENT [-w DIR] [-- CMD...]` | An interactive terminal: a shell, or CMD; ^C reaches the remote program and the size follows your window |
| `basera start AGENT -- CMD...` | Start a background process; prints its id |
| `basera ps AGENT`, `logs AGENT PROCESS [-f]`, `kill AGENT PROCESS [-s N]` | List, follow and signal background processes |
| `basera cp SRC DST` | Copy files in or out: `app.py demo:app.py` or `demo:out.csv .`. What a copy in creates is 0644 (directories 0755) and the agent's; on a running gVisor agent it is written inside the sandbox, so its file watchers see it |
| `basera display AGENT [screenshot -o FILE [--format jpeg] [--quality N] \| act JSON\|--file F [-o FILE] \| control [shared\|agent\|human] [--message M] [--timeout 10m]]` | An agent's display (`spec.display`): its status, a screenshot, mouse and keyboard actions run in order, or who may give it input |
| `basera recording AGENT [--uid UID] [ls [--limit N] \| export -o FILE]` | An agent's display recording (`spec.recording`): its steps, or all of it as a tar |
| `basera tool AGENT TOOL [JSON]` | Call any of the agent's tools directly: 14, plus 3 snapshot tools with a snapshot store and 3 display tools for an agent with a display |

`exec`, `shell`, `port-forward` and `logs -f` stream: output arrives as it is written (see
[Working with a running agent](GUIDE.md#working-with-a-running-agent)). Ctrl-C ends the remote
program of `exec` and `shell`; for `logs -f` it only stops following.

`basera exec -i` and `basera port-forward` use two WebSockets any client can open
([protocol](GUIDE.md#protocol-reference)):

| | Client → server | Server → client |
|---|---|---|
| Pipe attach, `GET attach?pty=false&command=P` | binary: stdin; `{"type": "eof"}`: end of input; `{"type": "signal", "name": "INT"}` and the like | binary whose first byte is 1 (stdout) or 2 (stderr); last `{"type": "exit", "code": N}` or `{"type": "exit", "signal": "KILL"}`, then close |
| Port tunnel, `GET ports/PORT/connect` | binary: bytes; `{"type": "eof"}`: no more bytes, the connection's write half is shut | binary: bytes; `{"type": "eof"}`: the agent's side read end of file; close 1000 once both sides sent `eof`, 1011 if the connection broke or the client's bytes didn't all reach the agent's side |

Binary frames are data only, and any message is up to 64 KiB. A close from either side ends both directions; a suspend, delete or
snapshot closes with 1001 and the reason. Before the upgrade: `404` (no such agent or program),
`502 port_closed`, `429 too_many_streams`, `503 agent_lost` (cluster).

The official image has `python3`, `node` 20, `bash`, `perl` and `gcc`/`g++`; other languages need an
image or host that has them (`spec.image`), or `basera run --with PROGRAM`.

**Manage agents**

| Command | Does |
|---|---|
| `basera new AGENT [--class C]` | Create an agent |
| `basera ls [-o json\|yaml]` (also `agents`) | List agents: name, phase, desired state, class, age |
| `basera status AGENT [-o json\|yaml]` | One agent: phase, class, resources, timers, chunk, latest journal entries |
| `basera suspend AGENT [--no-wait]` | Stop its processes, keep its files (and memory on gVisor); calls are refused until resumed |
| `basera freeze AGENT [--suspend-after D]` | Pause it in place with its memory kept; calls are refused until resumed, and it is suspended after `D` (its `suspendAfter`) or when its node needs the room |
| `basera resume AGENT` | Set it running and wait until it answers; prints how long that took |
| `basera rm AGENT...` | Delete agents and their workspaces |
| `basera events NAME [--resource KIND] [--since N] [--uid UID] [-f]` | An object's journal: every tool call, file write, process and denial; `--uid` reads a deleted object's |
| `basera ports AGENT [ls \| expose PORT [--slug S] [--public] \| rm PORT]` | Share a server the agent runs: list, add or remove entries of `spec.ports`; `expose` prints `https://<slug>.<preview domain>` ([guide](GUIDE.md#share-a-port-from-an-agent)) |
| `basera snapshot AGENT NAME` | Save the agent as a named snapshot: its files, and its memory on gVisor ([guide](SNAPSHOTS.md)). A snapshot with memory checkpoints the agent, which ends its open `files/watch` streams with `suspended` though it keeps running: clients open them again |
| `basera snapshots ls AGENT [-o json\|yaml]`, `snapshots rm AGENT NAME...` | List (name, size, what it keeps, age) or delete an agent's named snapshots |
| `basera rollback AGENT SNAPSHOT` | Put the agent back to a snapshot in place: same name and uid, files (and memory on gVisor) from the snapshot |
| `basera fork AGENT NEW [--snapshot S] [--count N]` | Create NEW with AGENT's spec, starting from snapshot S (from AGENT as it is now when omitted). With `--count`, N copies NEW-1 to NEW-N from one snapshot, started at once |
| `basera snapshots restore [--all \| AGENT...] [--dry-run]` | Recreate agents from `[snapshots]` after losing `basera.db`, as Suspended; never overwrites (admins). Env values come back only with the same `secret_key_file`; otherwise each such agent gets a `warning` line saying to re-apply them |

**Any resource**

| Command | Does |
|---|---|
| `basera apply -f FILE` | Create or update objects from YAML (`-` for stdin) |
| `basera get KIND [NAME] [-o yaml\|json]` | List or show objects of any kind, including your own |
| `basera delete KIND NAME` | Delete one object |
| `basera api-resources` | The kinds the daemon serves |

**Integrations, operating, cluster mode**

| Command | Does |
|---|---|
| `basera mcp [--agent NAME]` | Serve an agent's tools over MCP on stdio (agent `agent` when omitted) |
| `basera token create NAME --tenant T [--admin] [--ttl 30d] [--label K=V]...` | Issue an API token (`list`, `revoke ID`); labels go into its callers' audit events |
| `basera metrics [FILTER]` | The daemon's Prometheus metrics |
| `basera bench [--runtime light\|gvisor] [--samples N] [--density N] [--concurrency N] [--seconds S] [--json]` | Measure this host: cold start, calls, resume, snapshots, rollback, fork, throughput and density |
| `basera router --store-dsn-file F --cluster-secret-file F [--pool ...] [--capacity-wait S] [--preview-domain D]` | Run a cluster router (see [INSTALL.md](INSTALL.md#kubernetes)); every flag is under [Router flags](#router-flags) |
| `basera pool-secret POOL --cluster-secret-file F` | Print a pool's secret for its chunks |

### Router flags

`basera router` takes flags, each also an environment variable (`BASERA_ROUTER_<FLAG>`, except
where noted); the Helm chart's `mode=cluster` sets them from `cluster.*` values.

| Flag | Default | Does |
|---|---|---|
| `--store-dsn-file F` | required | The cluster store's Postgres DSN |
| `--cluster-secret-file F` | required | The router key; every pool's secret is derived from it |
| `--listen ADDR` | `0.0.0.0:7878` | The Basera API |
| `--pool SPEC` | | A pool created at start: `shared:<id>[:<tier>,...]` or `dedicated:<id>:<tenant>`; repeatable (`BASERA_ROUTER_POOLS`, space-separated) |
| `--pool-scale SPEC` | | `<pool>=kubernetes:<ns>/<deployment>,min=N,max=N,headroom=N` or `<pool>=webhook:<url>,...`; repeatable (`BASERA_ROUTER_POOL_SCALES`) |
| `--scale-webhook-secret-file F` | | Signs scale requests |
| `--capacity-wait S` | `20` | How long a placement with no room waits for a scaled pool below its max; `0` answers 507 at once |
| `--lost-after S` | `10` | Seconds after a chunk's lease ends before it is declared lost (no variable) |
| `--move-after S` | `900` | Seconds a Lost agent waits for its chunk before it wakes elsewhere from its last backup or snapshot, or, with none, fails (no variable) |
| `--rescue-retention S` | `604800` | Seconds the `rescued-*` named snapshots that returning chunks upload are kept (no variable) |
| `--release-suspended-after S` | `86400` | Seconds an agent stays suspended on its chunk before it is released to the snapshot store; it then wakes from the store on any chunk. `0` keeps every copy (no variable) |
| `--snapshot-gc-every S` | `3600` | Seconds between sweeps that delete agent snapshots no agent or named snapshot refers to; `0` turns them off (no variable) |
| `--snapshot-gc-grace S` | `86400` | Seconds an unreferenced snapshot must be old before a sweep deletes it (no variable) |
| `--snapshots-kind KIND` | | `local` (with `--snapshots-dir`) or `s3` (with `--s3-endpoint`, `--s3-bucket`, `--s3-region` `us-east-1`, `--s3-prefix`, `--s3-credentials-file`, `--s3-path-style`) |
| `--event-webhook NAME=URL` | | Lifecycle events; the name keeps the delivery cursor; repeatable (`BASERA_ROUTER_EVENT_WEBHOOKS`) |
| `--event-webhook-secret-file F` | | Signs event and audit deliveries |
| `--audit` | off | Keep every agent's audit trail in Postgres, at `/cluster/v1/audit` |
| `--event-webhook-audit` | off | Also send the audit trail to the event webhooks; turns on `--audit` |
| `--cluster-name NAME` | `basera` | Names the cluster in events' `source` |
| `--plugins F` | | The plugins file: `[placement]`, `[[auth.oidc]]`, `[[auth.webhook]]`, `[[admission.webhook]]` ([EXTENDING](EXTENDING.md#8-cluster-plugins-and-webhooks)) |
| `--metrics-listen ADDR` | | Per-pool capacity metrics ([OBSERVABILITY](OBSERVABILITY.md#cluster-routers)) |
| `--gateway-listen ADDR`, `--gateway-tenant T`, `--gateway-agent-header H` | off, `gateway`, `x-sandbox-id` | The gateway tool protocol, as a daemon's `[gateway]` |
| `--preview-domain D` | | Shared ports at `<slug>.D` (`BASERA_PREVIEW_DOMAIN`) |
| `--admin-token-file F`, `--admin-tenant T` | none, `admin` | A token registered as a platform admin at start (no variable for the tenant) |
| `--default-cpu`, `--default-memory` | `250m`, `256Mi` | What an agent without resources is placed as (no variables) |
| `--refresh S` | `2` | Seconds between reads of the chunk list (no variable) |
| `--drain-delay S` | `5` | On SIGTERM, seconds the router keeps serving after `/readyz` starts failing; its answers carry `Connection: close` meanwhile |
| `--drain-timeout S` | `35` | Then, seconds calls in flight get to finish; streams and WebSockets still open are closed. Keep it above `--chunk-retry`, so a call waiting out a chunk restart isn't cut |
| `--chunk-retry S` | `30` | Seconds a call is tried again while its chunk refuses connections, or answers a 503 marked `x-basera-fenced` (back from a restart, not yet renewed), and the chunk's lease holds; only calls nothing of which was sent or read, and never a call to an agent's port once connected. `0` fails them at once |

**Health.** A router answers `GET /healthz` with `ok` while the process serves (liveness) and
`GET /readyz` with `ok` until it is stopping, then `503 stopping` (readiness). Neither needs a
token.

**An agent whose chunk doesn't answer.** `GET .../agents/AGENT`, and the list, answer from
Postgres instead of `503 chunk_unavailable`, with the phase the cluster last recorded and a
condition saying since when the chunk has been out of reach (it refused connections, answered
that it isn't serving yet, or its lease ended). Live fields the chunk adds (`resources`, `image`,
labels) are absent, and `metadata.resourceVersion` is `"0"`: writing the agent back as read is
refused with `409 chunk_unreachable` rather than dropping them, so read it again once the chunk
answers. A `Failed` agent, or one asleep in a class that doesn't wake on calls, also reads as its
record (no condition) instead of `409`. Other calls to the agent still answer
`503 chunk_unavailable` once `--chunk-retry` is spent.

```json
"status": {
  "phase": "Running", "chunk": "basera-chunk-node-2", "reason": null,
  "conditions": [{"type": "ChunkReachable", "status": "False", "reason": "ChunkUnavailable",
                  "message": "chunk basera-chunk-node-2 is not answering; this status is the cluster's last record",
                  "lastTransitionTime": "2026-12-13T08:23:45Z"}]
}
```

### When a chunk is lost

[RFC-0009](rfcs/0009-lost-chunks.md). What an agent on a chunk declared lost becomes, and what
calls to it answer:

| Agent | Phase | Calls answer | Then |
|---|---|---|---|
| Suspended, snapshot current | `Suspended`, no chunk | wake it elsewhere | |
| Any other | `Lost`, reason `chunk <id> lost since <time>` | `503 agent_lost`, `Retry-After: 30`, details `{chunk, lost_since}` | Its earlier phase back if the chunk renews |
| Lost for `--move-after`, with a backup or snapshot | `Suspended`, no chunk, reason `restored_from_backup: …` | wake it elsewhere; its journal says `restored_from_backup` with the copy's age | |
| Lost for `--move-after`, no copy | `Failed`, still on the chunk | `409 agent_failed` | Its earlier phase back if the chunk renews |

A chunk back with the copy of an agent moved at `--move-after` that nobody woke gets the agent
back. A returning chunk deletes a copy only when the agent was deleted or moved on; a copy newer than the backup an
agent woke from becomes its named snapshot `rescued-<time>` first, flagged so it expires after
`--rescue-retention` and doesn't count toward `snapshots.keep`. A chunk cut off for nearly
`--lost-after` plus `--move-after` suspends every agent that might wake elsewhere, and starts
them again when it is back
(`[cluster] suspend_when_cut_off`, on by default).
A lost chunk is kept at least `--rescue-retention`. Lifecycle events add the kind `lost`.

## Configuration

`basera up` needs none. A system daemon (`baserad`) reads `/etc/basera/basera.toml` (or
`--config`), and `BASERA_<SECTION>__<KEY>` variables override it:

```toml
[daemon]
state_dir = "/var/lib/basera"
socket = "/run/basera/basera.sock"
log_level = "info"            # RUST_LOG overrides per module
log_format = "text"           # or json

[host]
# owner_tenant = "me"         # the only tenant allowed on the Light tier; unset refuses Light (basera up sets your user name)

[light]
cgroups = true                # use a delegated cgroup v2 subtree for per-agent limits
allow_without_cgroup = false  # run agents without limits when no cgroup is delegated
# exec_path = "/usr/libexec/basera-exec"   # defaults to the one next to baserad
allow_root = false            # let a root daemon run Light agents (as the host's root)
trace = false                 # journal each command pid 1 starts and its exit (trace_exec/exit)
max_watches = 64              # files/watch streams open at once across all Light agents, each an inotify instance of the daemon's user; more answer 429

[api]
# listen = "0.0.0.0:7878"     # network API, bearer tokens required
# tls_cert = "/etc/basera/tls.crt"
# tls_key = "/etc/basera/tls.key"
# allow_plaintext = false     # plaintext on a non-loopback address (behind a mesh that encrypts)
# admin_token_file = "/etc/basera/admin-token"   # register this token as an admin at start

[metrics]
# listen = "0.0.0.0:9464"     # also serve /metrics over TCP for Prometheus
agent_series = true           # basera_agent_* series labelled tenant and agent
agent_series_max = 1000       # agents that get series; the rest still answer /stats
sample_interval = "10s"       # how often running agents' usage is read; at most 15s
active_cpu = "50m"            # CPU an agent must average between samples for that to count as activity; above zero

[tracing]
# otlp_endpoint = "http://otel-collector:4318"   # OpenTelemetry traces over OTLP/HTTP

[agents]
idle_timeout = "1m"           # freeze agents (processes and memory kept) after this long idle
suspend_after = "1h"          # then release their memory after this long frozen
journal_sync = "always"       # "interval": calls don't wait for the disk (see below); "off": tool calls aren't journalled
journal_interval = "5ms"      # with interval: how much journal a crash can lose
warm_concurrency = 0          # warm sandboxes booted at once refilling warm pools; 0: one per CPU
root_image = "ghcr.io/mayur-tolexo/basera:<release>"   # root agents without an image; "" refuses them
root_disk = "10Gi"            # what a root agent may write outside its workspace; spec.resources.rootDisk overrides; "0": no limit
backup_every = "off"          # cluster chunks: back up running agents' changed files this often; a class's durability.backupEvery overrides
max_watches = 32              # files/watch streams one agent may have open; more answer 429
watch_timeout = "1h"          # the longest a watch stays open, and how long one without timeout_ms does
max_streams = 64              # pipe attaches and port tunnels one agent may have open at once; more answer 429 too_many_streams
display_views = 2             # live views of its display one agent may have open; more answer 429 too_many_views
display_view_idle = "30m"     # a live view without input closes after this (close code 4000)
devtools_port = 9222          # where agents' browsers serve Chrome DevTools, at agents/{name}/devtools/; never public
display_ocr_cpu = "15s"       # CPU one agent's display may spend on OCR in any minute; more answer 429 ocr_budget_exceeded
watch_max_depth = 256         # how deep a recursive watch follows directories; deeper ends it with overflow

[policy.presets]              # your own policy.net presets, beside the built-in ones
# artifacts = ["artifactory.example.com:443", "*.jfrog.io:443"]   # host:port; "*:443" is any host; host may be an IP network ("1.1.1.0/24:443")

[gvisor]
runsc = "runsc"               # looked up on PATH
cgroups = false               # true: each sandbox gets its own cgroup, so resources are enforced
# platform = "kvm"            # runsc --platform; systrap when unset
# ignore_cgroups = true       # only where runsc can't manage cgroups at all
# runsc_previous = ["/opt/runsc-20261109.0/runsc"]   # older runsc that restore what they wrote;
#                             # unset: each /usr/local/lib/basera/runsc/<release>/runsc (the image's)
# cpu_features = "fpu,sse4_2,avx2"   # x86_64: features sandboxes may use, the same on every node,
#                             # so checkpoints restore on any of them; unset: the host's own
# min_exec_version = "0.4.8"  # the oldest release whose pid 1 a checkpoint restores with; older
#                             # ones, and those that don't say, come back from their files
display = "/usr/share/basera/display"   # the display bundles (RFC-0010), `current` naming the one
#                             # new agents get; without one there, no agent can have a display

[audit]                       # the audit trail; the journal always keeps it, GET /audit reads it
# name = "node-1"             # source: basera://<name>/<tenant>/<agent>; the host name when unset
batch = 500                   # events per delivery (a chunk ships at most 1000 to its router)
# [[audit.sinks]]             # zero or more; each delivers at least once, in order
# kind = "webhook"            # or "file" (path = "...") or "stdout"
# url = "https://audit.example.com/basera"
# secret_file = "/etc/basera/audit.secret"   # Standard Webhooks signature
# name = "siem"               # keeps its place across restarts; defaults to the kind

[images]                      # spec.image (gVisor tier)
registries = ["docker.io", "ghcr.io", "quay.io", "registry.k8s.io", "public.ecr.aws", "mcr.microsoft.com", "gcr.io"]
# credentials_file = "/etc/basera/registries/config.json"   # Docker config.json: the platform's own registry credentials
# prefetch = ["docker.io/library/python:3.12"]   # pulled in the background at start

[gateway]                     # a trusted gateway's tool protocol (ADR-036); off unless listen is set
# listen = "0.0.0.0:44772"
tenant = "gateway"            # the tenant gateway agents live in
agent_header = "x-sandbox-id" # the header naming the agent

[preview]                     # shared ports by host name (ADR-048)
# domain = "preview.example.com"   # <slug>.<domain> reaches that shared port; point *.<domain> here

[cluster]                     # makes this daemon a chunk of a cluster (RFC-0004)
# router = "http://basera-router:7878"
# chunk_id = "chunk-1"        # defaults to the host name
pool = "default"
# endpoint = "10.0.0.5:7878"  # where routers reach this chunk
# labels = { accel = "gpu" }  # for placement selectors
                              # chunks add basera.dev/virtualized = "true"/"false" on x86 (yours win)
# tenant = "org-a"            # a dedicated pool's tenant; others are refused
# secret_file = "/etc/basera/pool-secret"   # from basera pool-secret
# suspend_when_cut_off = true  # if the lease can't be renewed, suspend agents before they could be moved
# capacity_dir = "/etc/basera/capacity"     # downward API: cpu_millicores, memory_bytes
# cpu = "4"                   # what agents may hold; unset admits every agent
# memory = "16Gi"
cpu_overcommit = "1"          # CPU may exceed cpu by this factor; memory never does
default_cpu = "250m"          # what an agent without resources counts as
default_memory = "256Mi"
reserved_memory = "512Mi"     # kept back from capacity_dir's memory for the daemon and the kernel

[snapshots]                   # a single daemon's durable and named snapshots (ADR-044, ADR-049); a chunk uses its router's
kind = ""                     # "" (none), "local" or "s3"
# dir = "/mnt/backup/basera"  # for local: ideally another disk or a shared filesystem
# s3_endpoint = "https://s3.us-east-1.amazonaws.com"
s3_region = "us-east-1"
# s3_bucket = "my-basera-snapshots"
s3_prefix = ""                # prepended to every key, like "basera/"
s3_path_style = false         # true for MinIO and most self-hosted stores
# s3_credentials_file = "/etc/basera/s3"   # access_key = ... and secret_key = ... lines
# secret_key_file = "/etc/basera/snapshot-key"   # 32 bytes, raw or base64: encrypts snapshots and the env values in their records (ADR-055); without it env values aren't stored. A chunk sets it too
previous_key_files = []       # keys that only decrypt, after secret_key_file is rotated
require_encryption = false    # refuse to restore a snapshot that isn't encrypted

[accelerators]                # devices agents ask for by class (RFC-0007), gVisor tier; experimental
enabled = false               # find devices at start and hand them out
cdi_dirs = ["/etc/cdi", "/var/run/cdi"]   # CDI specs; a later directory overrides an earlier one
nvidia.devices = "all"        # GPUs this daemon may hand out: "all", "none", or CDI names, indexes or
                              # UUIDs (a list, or comma-separated). "all": those NVIDIA_VISIBLE_DEVICES
                              # (or a device plugin's volume-mounts list) names, else every one whose
                              # node is here only when the daemon owns the host
nvidia.whole_host = false     # the daemon owns the host's GPUs; assumed outside a container and cluster
nvidia.driver_version_file = "/sys/module/nvidia/version"   # the driver runsc's list must hold

[janitor]                     # reclaims disk in the background (ADR-044)
interval = "10m"              # "off" disables it
image_cache_max = "10Gi"      # images beyond this go, least recently used first; never one an agent names or prefetch lists
grace = "10m"                 # images used, and checkpoints written, more recently are left alone
prune_snapshots = false       # also delete store snapshots (suspend and named) whose agent is gone
dry_run = false               # log what would go, remove nothing
```

**Journal durability.** With `always`, a tool call answers once its journal entries are on disk.
Each call waits for two fsyncs, about 10 ms on a drive without power-loss protection. With
`interval`, the journal is written in the background every `journal_interval`. Calls don't wait,
and a crash loses at most that window. A clean stop flushes everything.

**Accelerators.** `spec.resources.accelerators` maps a class to a count of whole devices,
`{"nvidia.com/gpu": 1}`; a class's map applies to its agents unless the agent sets its own. Each
class is `<domain>/<name>` and a count is at least 1 (`422 invalid` otherwise). A running agent's
`status.accelerators` lists the device ids it holds by class, and `status.resources.pending`
names `accelerators` when the spec changed them. An agent no node can give its devices to now
gets `409 accelerators_unavailable` with the reason, on create and on start. `GET /capacity`
lists each class (`devices`, `free`, `used`, `unavailable`, `model`, `memory`, the `runsc` it
runs on when not the current one, and a `condition`: `DriverAging` or `AcceleratorsUnavailable`
with its `reason`); the `gvisor` RuntimeClass's status carries the same list. Chunks report the
devices they offer in their lease and label themselves `basera.dev/accelerator.<class>.model` and
`.memory`. Agents with devices take no warm slot and suspend with their files only.
`Quota.spec.maxAccelerators: {"<class>": N}` caps the devices a tenant's agents hold at once
(`429 quota_exceeded` from a daemon, `403 admission_denied` from routers).

**Usage and activity.** `GET .../agents/AGENT/stats` (and a gateway's `GET /v1/stats`) answers
`{last_activity, cpu_seconds, memory_bytes, net_rx, net_tx, sampled_at, running}`, `404` for an
unknown agent; it never starts one. The metrics are in [OBSERVABILITY.md](OBSERVABILITY.md).

## Audit trail

Every journal entry, read or delivered as a CloudEvent 1.0 in structured JSON mode.

| Field | Value |
|---|---|
| `specversion` | `"1.0"` |
| `id` | `<uid>:<seq>`, the same on every delivery |
| `source` | `basera://<name>/<tenant>/<agent>`: `[audit] name` on a daemon, `--cluster-name` on routers |
| `type` | `dev.basera.agent.<kind>`; a status change is `phase_changed` |
| `subject` | The agent's name |
| `time` | When the entry was written (RFC 3339, microseconds, UTC) |
| `datacontenttype` | `"application/json"` |
| `cursor` | Its place in the journal it was read from: pass it as `after` |
| `data.agent`, `data.tenant` | The agent |
| `data.uid`, `data.seq` | The agent's uid where the entry was written, and the entry's gapless number for that uid |
| `data.cluster_uid` | In a cluster, the agent's uid across moves |
| `data.principal` | `{id, kind, extra}`: who acted. `kind` is `token`, `oidc`, `hook`, `local`, `system`, or what a trusted caller named |
| `data.detail` | The entry's own fields |

`principal.extra` holds at most 16 entries, keys up to 64 characters and values up to 256.

Lifecycle events on routers' webhooks use the same envelope: `id` is the event id, `type` is
`dev.basera.agent.<created|starting|running|paused|suspended|failed|moved|deleted|ports>`, and
`data` is `{id, at, tenant, name, uid, epoch, kind, phase, chunk, pool, reason}`.

| Endpoint | Answers |
|---|---|
| `GET /audit?after=N[&tenant=T][&limit=L]` (daemon) | `{"events": [...], "cursor": N}`, up to 1000 |
| `GET /audit?after=N&watch=true` | NDJSON, one event per line, `{"type": "keepalive", "cursor": N}` every 15 s |
| `GET /cluster/v1/audit?after=N[&watch=true][&tenant=T]` (routers, with `--audit`) | The same; `404 audit_off` without `--audit`, `410 resync` past retention |
| `403 forbidden` | A tenant naming another tenant |

**Webhook deliveries.** `POST` with `content-type: application/cloudevents-batch+json`, a JSON
array of events. Any 2xx is delivered; anything else is retried with backoff. Headers, per
[Standard Webhooks](https://www.standardwebhooks.com): `webhook-id` (the batch's id),
`webhook-timestamp` (Unix seconds), and with a secret `webhook-signature: v1,<base64 HMAC-SHA256
of "id.timestamp.body">`. The key is the secret file's content, base64-decoded when written
`whsec_<base64>`. Scale requests are signed the same way.

**`X-Basera-Principal`.** A name (`user:alice`, 1 to 256 printable characters) or JSON
`{"id", "kind"?, "extra"?}` within the limits above. Accepted from platform admins and gateway
callers; anyone else gets `403 principal_not_allowed`, a header past the limits `400`.
