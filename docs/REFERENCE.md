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
| `basera up [--tenant T]` | Start a per-user daemon in the foreground (state in ~/.basera) |
| `basera doctor [--json]` | Report kernel, Landlock, seccomp, cgroups, namespaces, runsc and KVM support |

**Run code in an agent** (the agent is created from the `default` class on first use)

| Command | Does |
|---|---|
| `basera exec AGENT [-e K=V] [-w DIR] [--timeout S] -- CMD...` | Run any command, stream its output, exit with its code |
| `basera run AGENT FILE [--with PROG] [-e K=V] [-- ARGS...]` | Copy a local script into /workspace and run it, choosing the interpreter by extension (`.py` `.js` `.ts` `.sh` `.pl` `.rb` `.php` `.go` `.lua` `.c` `.cpp`) |
| `basera python AGENT [-c CODE \| FILE] [--context NAME]` | Run Python in the agent's persistent interpreter: variables and imports survive between calls |
| `basera shell AGENT [-w DIR] [-- CMD...]` | An interactive terminal: a shell, or CMD; ^C reaches the remote program and the size follows your window |
| `basera start AGENT -- CMD...` | Start a background process; prints its id |
| `basera ps AGENT`, `logs AGENT PROCESS [-f]`, `kill AGENT PROCESS [-s N]` | List, follow and signal background processes |
| `basera cp SRC DST` | Copy files in or out: `app.py demo:app.py` or `demo:out.csv .` |
| `basera tool AGENT TOOL [JSON]` | Call any of the 14 tools directly |

`exec`, `shell` and `logs -f` stream: output arrives as it is written (see
[Working with a running agent](GUIDE.md#working-with-a-running-agent)). Ctrl-C ends the remote
program of `exec` and `shell`; for `logs -f` it only stops following.

The official image has `python3`, `node` 20, `bash`, `perl` and `gcc`/`g++`; other languages need an
image or host that has them (`spec.image`), or `basera run --with PROGRAM`.

**Manage agents**

| Command | Does |
|---|---|
| `basera new AGENT [--class C]` | Create an agent |
| `basera ls [-o json\|yaml]` (also `agents`) | List agents: name, phase, desired state, class, age |
| `basera status AGENT [-o json\|yaml]` | One agent: phase, class, resources, timers, chunk, latest journal entries |
| `basera suspend AGENT [--no-wait]` | Stop its processes, keep its files (and memory on gVisor); calls are refused until resumed |
| `basera resume AGENT` | Set it running and wait until it answers; prints how long that took |
| `basera rm AGENT...` | Delete agents and their workspaces |
| `basera events NAME [--resource KIND] [--since N] [-f]` | An object's journal: every tool call, file write, process and denial |
| `basera ports AGENT [ls \| expose PORT [--slug S] [--public] \| rm PORT]` | Share a server the agent runs: list, add or remove entries of `spec.ports`; `expose` prints `https://<slug>.<preview domain>` ([guide](GUIDE.md#share-a-port-from-an-agent)) |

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
| `basera mcp [--agent NAME]` | Serve an agent's tools over MCP on stdio |
| `basera token create NAME --tenant T [--admin] [--ttl 30d]` | Issue an API token (`list`, `revoke ID`) |
| `basera snapshots restore [--all \| AGENT...] [--dry-run]` | Recreate agents from `[snapshots]` after losing `basera.db`, as Suspended; never overwrites (admins) |
| `basera metrics [FILTER]` | The daemon's Prometheus metrics |
| `basera bench [--runtime light\|gvisor] [--density N] [--json]` | Measure this host: cold start, calls, resume, throughput and density |
| `basera router --store-dsn-file F --cluster-secret-file F [--pool ...] [--capacity-wait S] [--preview-domain D]` | Run a cluster router (see [INSTALL.md](INSTALL.md#kubernetes)); `--capacity-wait` (20 s, 0 off) is how long a placement with no room waits for a growing pool; `--preview-domain` serves shared ports at `<slug>.D` |
| `basera pool-secret POOL --cluster-secret-file F` | Print a pool's secret for its chunks |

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

[api]
# listen = "0.0.0.0:7878"     # network API, bearer tokens required
# tls_cert = "/etc/basera/tls.crt"
# tls_key = "/etc/basera/tls.key"
# allow_plaintext = false     # plaintext on a non-loopback address (behind a mesh that encrypts)
# admin_token_file = "/etc/basera/admin-token"   # register this token as an admin at start

[metrics]
# listen = "0.0.0.0:9464"     # also serve /metrics over TCP for Prometheus

[tracing]
# otlp_endpoint = "http://otel-collector:4318"   # OpenTelemetry traces over OTLP/HTTP

[agents]
idle_timeout = "1m"           # freeze agents (processes and memory kept) after this long idle
suspend_after = "1h"          # then release their memory after this long frozen
journal_sync = "always"       # or "interval": calls don't wait for the disk (see below)
journal_interval = "5ms"      # with interval: how much journal a crash can lose

[gvisor]
runsc = "runsc"               # looked up on PATH
cgroups = false               # true: each sandbox gets its own cgroup, so resources are enforced
# platform = "kvm"            # runsc --platform; systrap when unset
# ignore_cgroups = true       # only where runsc can't manage cgroups at all

[images]                      # spec.image (gVisor tier)
registries = ["docker.io", "ghcr.io", "quay.io", "registry.k8s.io", "public.ecr.aws", "mcr.microsoft.com", "gcr.io"]
# credentials_file = "/etc/basera/registries/config.json"   # Docker config.json: the platform's own registry credentials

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
# tenant = "org-a"            # a dedicated pool's tenant; others are refused
# secret_file = "/etc/basera/pool-secret"   # from basera pool-secret
# capacity_dir = "/etc/basera/capacity"     # downward API: cpu_millicores, memory_bytes
# cpu = "4"                   # what agents may hold; unset admits every agent
# memory = "16Gi"
cpu_overcommit = "1"          # CPU may exceed cpu by this factor; memory never does
default_cpu = "250m"          # what an agent without resources counts as
default_memory = "256Mi"

[snapshots]                   # a single daemon's durable snapshots (ADR-044); a chunk uses its router's
kind = ""                     # "" (none), "local" or "s3"
# dir = "/mnt/backup/basera"  # for local: ideally another disk or a shared filesystem
# s3_endpoint = "https://s3.us-east-1.amazonaws.com"
s3_region = "us-east-1"
# s3_bucket = "my-basera-snapshots"
s3_prefix = ""                # prepended to every key, like "basera/"
s3_path_style = false         # true for MinIO and most self-hosted stores
# s3_credentials_file = "/etc/basera/s3"   # access_key = ... and secret_key = ... lines

[janitor]                     # reclaims disk in the background (ADR-044)
interval = "10m"              # "off" disables it
image_cache_max = "10Gi"      # images beyond this go, least recently used first; never one an agent names
grace = "10m"                 # images used, and checkpoints written, more recently are left alone
prune_snapshots = false       # also delete store snapshots whose agent is gone
dry_run = false               # log what would go, remove nothing
```

**Journal durability.** With `always`, a tool call answers once its journal entries are on disk.
Each call waits for two fsyncs, about 10 ms on a drive without power-loss protection. With
`interval`, the journal is written in the background every `journal_interval`. Calls don't wait,
and a crash loses at most that window. A clean stop flushes everything.
