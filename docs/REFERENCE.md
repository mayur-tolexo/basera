# Reference

The command line and the daemon's configuration. The [README](../README.md) shows them in use.

## Command line

| Command | Does |
|---|---|
| `basera up` | Start a per-user daemon in the foreground |
| `basera doctor [--json]` | Report kernel, Landlock, seccomp, cgroups, namespaces, runsc and KVM support |
| `basera exec AGENT [-e K=V] [-w DIR] [--timeout S] -- CMD...` | Run a command, stream its output, exit with its code. Creates the agent on first use. |
| `basera python AGENT [-c CODE \| FILE] [--context NAME]` | Run Python in the agent's persistent interpreter |
| `basera cp SRC DST` | Copy files in or out: `app.py demo:app.py` or `demo:out.csv .` |
| `basera start AGENT -- CMD...`, `ps`, `logs [-f]`, `kill [-s N]` | Background processes |
| `basera tool AGENT TOOL [JSON]` | Call any tool directly |
| `basera mcp [--agent NAME]` | Serve the tools over MCP on stdio |
| `basera new AGENT [--class C]` | Create an agent |
| `basera apply -f FILE`, `get KIND [NAME] [-o yaml\|json]`, `delete KIND NAME` | Manage any resource, including your own kinds |
| `basera events NAME [--resource KIND] [-f]` | An object's journal |
| `basera metrics [FILTER]` | The daemon's Prometheus metrics |
| `basera token create NAME --tenant T` | Issue an API token (`list`, `revoke`) |
| `basera --url URL --token T ...` | Any command against a remote daemon |
| `basera api-resources` | The kinds the daemon serves |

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
owner_tenant = "me"           # the only tenant allowed on the Light tier

[light]
cgroups = true                # use a delegated cgroup v2 subtree for per-agent limits
allow_without_cgroup = false  # run agents without limits when no cgroup is delegated
# exec_path = "/usr/libexec/basera-exec"   # defaults to the one next to baserad

[api]
# listen = "0.0.0.0:7878"     # network API, bearer tokens required
# tls_cert = "/etc/basera/tls.crt"
# tls_key = "/etc/basera/tls.key"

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
runsc = "/usr/local/bin/runsc"
cgroups = false               # true: each sandbox gets its own cgroup, so resources are enforced
# ignore_cgroups = true       # only where runsc can't manage cgroups at all

[images]                      # spec.image (gVisor tier)
registries = ["docker.io", "ghcr.io", "quay.io", "registry.k8s.io", "public.ecr.aws", "mcr.microsoft.com", "gcr.io"]
```

**Journal durability.** With `always`, a tool call answers once its journal entries are on disk.
Each call waits for two fsyncs, about 10 ms on a drive without power-loss protection. With
`interval`, the journal is written in the background every `journal_interval`. Calls don't wait,
and a crash loses at most that window. A clean stop flushes everything.
