# Observability

Basera reports what it does in three ways, besides its own logs:

| Signal | Where | Use it for |
|---|---|---|
| **Metrics** | `GET /metrics` (Prometheus/OpenMetrics) on the socket, and over TCP with `[metrics] listen` | Dashboards and alerts: throughput, latency, errors, agents by phase, sandbox start times |
| **Traces** | OpenTelemetry over OTLP/HTTP, with `[tracing] otlp_endpoint` or `OTEL_EXPORTER_OTLP_ENDPOINT` | Following one slow or failing call through the daemon |
| **Journal** | `basera events AGENT`, `GET .../events`; as an audit trail, `GET /audit` and `[audit] sinks` | The record of everything one agent did, per call |
| Logs | stderr, text or JSON (`[daemon] log_format`) | The daemon itself |

```mermaid
flowchart LR
    D["baserad<br/>or a chunk"]:::cp -->|"GET /metrics<br/>socket or metrics listen"| P["Prometheus<br/>Grafana · alerts"]:::star
    D -->|"OTLP/HTTP"| T["trace collector"]:::star
    D -->|"stderr"| L["your log pipeline"]:::star
    D --> J[("journal<br/>per agent")]:::store
    J -->|"GET /audit<br/>audit sinks"| A["SIEM · webhook · file"]:::star
    J -->|"chunks ship it"| R["routers"]:::cp
    R --> PG[("Postgres<br/>cluster audit")]:::store
    PG -->|"GET /cluster/v1/audit<br/>event webhooks"| A
    R -->|"capacity gauges<br/>metrics listen"| P

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

![The Basera dashboard in Grafana](assets/grafana-dashboard.png)

## Try it in one command

```sh
cd examples/observability
docker compose up -d --build
docker compose exec basera basera bench          # some traffic
open http://localhost:3000                       # Grafana: dashboard "Basera"
open http://localhost:16686                      # Jaeger: service "baserad"
```

The stack runs Basera, Prometheus (scraping it every 5 s), Grafana with the dashboard provisioned,
and Jaeger receiving traces.

## Metrics

All names start with `basera_`. Labels are low-cardinality on purpose: tools, outcomes, runtimes,
phases and layers. Agent names and tenants never become label values, except in the per-agent
family below, which is capped; otherwise they're in traces and the journal.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `tool_calls_total` | counter | `tool`, `outcome` | Tool calls; `outcome` is `ok` or the error code (`policy_denied`, `exec_failed`, `deadline_exceeded`...) |
| `tool_call_duration_seconds` | histogram | `tool` | Tool latency as the caller sees it, journal writes included |
| `sandbox_start_duration_seconds` | histogram | `runtime`, `kind` | Time to `create`, `restore` (gVisor) or `thaw` a sandbox |
| `sandbox_start_failures_total` | counter | `runtime` | Sandboxes that failed to start |
| `restore_fallbacks_total` | counter | `runtime` | Checkpoints that would not restore (another `runsc`, missing CPU features): the agent started fresh over its files, journalled as `restore_failed` |
| `checkpoint_duration_seconds` | histogram | `runtime` | Time to checkpoint on suspend (gVisor) |
| `warm_slots` | gauge | | Booted warm sandboxes waiting for an agent (AgentClass `warmPool`) |
| `warm_claims_total` | counter | | Agents that started on a warm slot instead of booting |
| `warm_source_errors_total` | counter | | Refills of a class with `warmFrom` whose snapshot couldn't be had or restored |
| `warm_source_downloads_total` | counter | | Downloads of a `warmFrom` snapshot; the slots of one save share one |
| `recording_steps_total` | counter | | Display calls recorded as steps (`spec.recording`) |
| `recording_frame_bytes_total` | counter | | Bytes of recorded frames written |
| `recording_frame_errors_total` | counter | | Recorded frames that couldn't be stored: their step names none |
| `agents` | gauge | `phase` | Agents by phase, counted at scrape time |
| `live_agents` | gauge | `runtime` | Agents with a sandbox (running or frozen) |
| `accelerators` | gauge | `class`, `state` | Accelerator devices by class: `free`, `used` (held by an agent's sandbox), or `unavailable` (found, but no runsc here drives them under the host's driver: `basera doctor --accelerators` says why) |
| `agent_transitions_total` | counter | `to`, `reason` | Phase changes; `reason` is `idle`, `owner`, `frozen_too_long`, `restart`, `thaw`, `thaw_failed`, `shutdown`, `oom_killed`, `crashed`, `error` or empty |
| `egress_decisions_total` | counter | `allowed`, `via` | Egress gateway decisions; `via` is the upstream a route used, `unknown`, or `direct` |
| `policy_denials_total` | counter | `layer` | Denials Basera observed: `platform`, `tenant`, `agent`, `workspace`, `sandbox`, or `policy` when no single layer is to blame |
| `journal_batch_size` | histogram | | Writes per group commit; above 1 means calls are sharing fsyncs |
| `journal_commit_duration_seconds` | histogram | | One group commit, fsync included |
| `http_requests_total` | counter | `method`, `route`, `status` | API requests; `route` is the route template |
| `http_request_duration_seconds` | histogram | `runtime` | API latency by route; the label is named `runtime` but holds the route template |
| `process_resident_memory_bytes` | gauge | | Daemon RSS |
| `snapshot_uploads_total` | counter | `outcome` | A single daemon's snapshot uploads after a suspend: `saved`, `failed`, or `skipped` (a newer suspend, a deleted agent, or one that started while being packed) |
| `backups_total` | counter | `result` | A cluster chunk's backup rounds of running agents: `uploaded`, `unchanged` (nothing written), `skipped` (moved, or no snapshot store) or `failed` |
| `backup_age_seconds` | gauge | | The oldest durable copy among running agents that take backups: how much work a lost chunk could cost |
| `janitor_removed_total` | counter | `kind` | What the janitor removed: `orphan`, `checkpoint`, `image`, `snapshot` or `recording` (days of expired frames) |
| `janitor_reclaimed_bytes_total` | counter | `kind` | Bytes those removals freed (not counted for store snapshots) |

**Memory kills.** An agent that stays over its memory limit loses its largest process to Basera
(a gVisor agent its whole sandbox). There is no metric of its own; it shows as:
- the daemon log line `out of memory: killed its largest process`, with the cgroup;
- `sandbox_exited` in the journal with `reason: OOMKilled`, when the sandbox itself died, and
  `agent_transitions_total{to="Failed", reason="oom_killed"}`;
- a call's error message ending in `out of memory (OOMKilled)`.

### Per-agent activity and usage

A platform that pauses idle agents or bills by use reads these. They are labelled `tenant` and
`agent`, so every agent adds a series: they are on by default, capped at
`[metrics] agent_series_max` agents (1000; agents past the cap still answer `/stats` and count in
`agent_series_dropped_total`), and `agent_series = false` turns the family off where agent names
must not reach a scraper. At 1000 agents that is 5,000 series per daemon. On the token-checked
API a tenant's `/metrics` keeps only its own agents' series; the `[metrics] listen` scraper port
has no tokens, so bind it where only the scraper reaches it.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `agent_last_activity_timestamp_seconds` | gauge | `tenant`, `agent` | Last tool or API call, bytes on an open session (stream, terminal, proxied WebSocket), or CPU or network use (see below) |
| `agent_cpu_seconds_total` | counter | `tenant`, `agent` | CPU used, across the sandbox's restarts on this node |
| `agent_memory_bytes` | gauge | `tenant`, `agent` | Memory of a running sandbox |
| `agent_disk_bytes` | gauge | `tenant`, `agent` | Disk a running sandbox uses on its workspace and root disks; only for agents with a disk |
| `agent_network_bytes_total` | counter | `tenant`, `agent`, `direction` | Bytes through the agent's egress gateway: `rx` received, `tx` sent |
| `agent_series_dropped_total` | counter | | Samples not exported because the cap was reached |

Running agents are sampled every `[metrics] sample_interval` (10 s; at most 15 s): Light and
gVisor with a cgroup read it, gVisor without one asks `runsc events --stats`, and network bytes
come from the egress gateway's counters. A sample that finds the agent averaged more than `[metrics]
active_cpu` (50m) since the last one, or moved any bytes through its gateway, marks it active;
keepalives count, since they are bytes too. A running process or an open session alone doesn't,
except where a suspend would end the process (no memory checkpoint, or devices held): there a
running process, terminal or pipe-attach program counts at every sample. While an agent is suspended its memory, CPU and
network series stop; `last_activity` stays. Code serving an agent outside a tool call marks it
active with `AgentManager::touch`.

The same numbers for one agent, read on the spot: `basera status AGENT`, `GET
.../agents/AGENT/stats`, or the gateway's `GET /v1/stats`. [See what an agent is
using](GUIDE.md#see-what-an-agent-is-using) has the fields and PromQL for idle agents, per-tenant
CPU and egress.

### Cluster routers

In cluster mode each router serves capacity gauges and its API latency on `--metrics-listen`
(Helm: a separate `<release>-metrics` Service, since the `pool` label can name a tenant). Use them
for dashboards, or for KEDA or an HPA if Basera doesn't size the pools itself.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `cluster_chunks` | gauge | `pool` | Live chunks taking placements |
| `cluster_empty_chunks` | gauge | `pool` | Live chunks with no agents |
| `cluster_free_cpu_millis` | gauge | `pool` | Unreserved CPU across the pool's chunks |
| `cluster_free_memory_bytes` | gauge | `pool` | Unreserved memory across the pool's chunks |
| `cluster_agents_lost` | gauge | `pool` | Agents waiting for a lost chunk ([RFC-0009](rfcs/0009-lost-chunks.md)); they wake elsewhere, or fail, after `--move-after` |
| `cluster_leader` | gauge | | 1 on the router acting as controller |
| `cluster_chunk_retries_total` | counter | `outcome` | Calls whose chunk refused the connection, tried again until it answered (`reached`) or the retry window or its lease ran out (`gave_up`) |
| `cluster_stale_agent_reads_total` | counter | | Agent reads answered from Postgres because the agent's chunk did not answer |
| `http_request_duration_seconds` | histogram | `method`, `runtime`, `status` | API latency as the router answers it, cluster store writes included; a call it proxies to a chunk counts up to the moment it is sent, as the chunk times the rest. `runtime` holds the route template as on the chunks, `status` the class (`2xx`, `4xx`, `5xx`) |

From the command line:

```sh
basera metrics                      # everything
basera metrics tool_call_duration   # one family
```

### Prometheus

```yaml
scrape_configs:
  - job_name: basera
    static_configs:
      - targets: ["basera-host:9464"]    # [metrics] listen = "0.0.0.0:9464"
```

The TCP listener serves only `/metrics`: aggregate counts, no API and no agent data, so it needs
no authentication.

### Kubernetes

The Helm chart serves metrics on port 9464 of its Service, and annotates the pod with
`prometheus.io/scrape`, `port` and `path`, which most Prometheus setups pick up as is. With the
Prometheus Operator:

```sh
helm upgrade basera deploy/helm/basera --reuse-values \
  --set metrics.serviceMonitor.enabled=true \
  --set tracing.otlpEndpoint=http://otel-collector.observability:4318
```

Import `dist/grafana/basera-dashboard.json` into Grafana for the dashboard above.

### Alerts worth having

```yaml
groups:
  - name: basera
    rules:
      - alert: BaseraToolErrors
        expr: sum(rate(basera_tool_calls_total{outcome!~"ok|policy_denied"}[5m])) > 1
        for: 10m
      - alert: BaseraSandboxStartFailures
        expr: sum(rate(basera_sandbox_start_failures_total[5m])) > 0
        for: 5m
      - alert: BaseraSlowExec
        expr: histogram_quantile(0.95, sum by (le) (rate(basera_tool_call_duration_seconds_bucket{tool="exec"}[5m]))) > 0.5
        for: 10m
      - alert: BaseraSandboxesDying
        expr: sum(rate(basera_agent_transitions_total{to="Failed",reason=~"oom_killed|crashed"}[10m])) > 0
        for: 10m
      - alert: BaseraSlowJournal
        expr: histogram_quantile(0.95, sum by (le) (rate(basera_journal_commit_duration_seconds_bucket[5m]))) > 0.05
        for: 10m
      - alert: BaseraSnapshotsFailing
        expr: sum(rate(basera_snapshot_uploads_total{outcome="failed"}[15m])) > 0
        for: 15m
      - alert: BaseraRestoresLosingMemory
        expr: sum(increase(basera_restore_fallbacks_total[1h])) > 0
      - alert: BaseraAgentsLost
        expr: max(basera_cluster_agents_lost) > 0
        for: 5m
      - alert: BaseraBackupsStale
        expr: max(basera_backup_age_seconds) > 2 * 15 * 60
        for: 15m
      - alert: BaseraChunkRestartsFailingCalls
        expr: sum(increase(basera_cluster_chunk_retries_total{outcome="gave_up"}[15m])) > 0
```

`BaseraAgentsLost` means a chunk is gone and its agents are waiting for it; see [When a node
goes away](INSTALL.md#when-a-node-goes-away). Set `BaseraBackupsStale`'s bound to twice your
`backupEvery`.

`BaseraRestoresLosingMemory` fires once after an upgrade that drops a `runsc` (see
[INSTALL](INSTALL.md#upgrade-and-uninstall)); at any other time it usually means nodes' CPU
features differ. `BaseraChunkRestartsFailingCalls` means a chunk took longer to come back than
`cluster.router.chunkRetry`, or went for good: raise it above your chunks' restart time, or look
for the lost chunk.

A high rate of `policy_denials_total` isn't an error, but a sudden change is worth a look: an agent
probing its boundaries, or a policy change that went too far.

## Traces

Set `[tracing] otlp_endpoint = "http://collector:4318"`, or the standard
`OTEL_EXPORTER_OTLP_ENDPOINT` variable. The daemon then exports spans over OTLP/HTTP to any
OpenTelemetry collector, Jaeger, Tempo or Honeycomb.

| Span | Attributes |
|---|---|
| `tool_call` | `tenant`, `name` (agent), `principal`, `tool`, `outcome` |
| `agent_start` | `agent`, `tenant` |
| `agent_suspend` | `uid`, `reason` |
| `agent_snapshot` | `tenant`, `name`, `snapshot` |
| `agent_rollback` | `tenant`, `name`, `snapshot`, `principal` |

Tracing costs nothing when unset: no exporter is created.

## The journal

Metrics say how many and how fast. The journal says exactly what happened to one agent, call by
call, durably. See [ARCHITECTURE.md](ARCHITECTURE.md#10-journal-and-store) for its event types.

```sh
basera events my-agent              # tool calls, results, denials, egress decisions, phases,
                                    # and sandbox_exited with its reason (OOMKilled, exited)
basera events my-agent -f           # follow live
```

Entries worth watching beyond tool calls:

| Type | Written when |
|---|---|
| `sandbox_exited` | The sandbox died: `reason` (`OOMKilled` or `exited`) and the class's `restartPolicy` |
| `restore_failed` | A checkpoint would not restore; the agent started fresh over its files (`reason`, `kept: files`) |
| `snapshot_saved`, `snapshot_failed` | A single daemon's copy after a suspend was written (`ref`, `bytes`) or not (`error`) |
| `snapshot_restored`, `snapshot_missing` | The agent's files were gone from the node and came back from the store, or the store had none and it started empty |
| `restored_from_snapshot` | `basera snapshots restore` recreated the agent from its snapshot's record |
| `restored_from_backup` | Cluster: the agent woke from a lost chunk's backup or older snapshot (`snapshot`, `taken_at`, `age_seconds`): work after `taken_at` is in its `rescued-*` snapshot if the chunk came back. A backup is a fuzzy copy, read file by file while the agent ran |
| `snapshot_created`, `snapshot_deleted`, `rolled_back`, `forked` | Named snapshots ([SNAPSHOTS.md](SNAPSHOTS.md)) |
| `policy_denied`, `net_allowed`, `net_denied` | A denial Basera observed, with its layer; an egress decision (`host`, `port`, `reason`, and `via` when a route sent it to an upstream) |
| `process_start`, `process_exit`, `pty_open`, `pty_close` | Background processes and terminals |
| `pipe_open`, `pipe_close` | A pipe attach: its program, then its `exit_code` (and `signal`) and how long it ran (`ms`) |
| `port_opened`, `port_closed` | A connection to a shared port or a port tunnel (`tunnel: true`), and how long it lasted (`ms`) |
| `trace_exec`, `trace_exit`, `trace_dropped` | Process trace, below; past 200 entries a second, one `trace_dropped` counts those left out |

### The audit trail

The journal is also the audit trail other systems read: every entry as a CloudEvent 1.0
(`id` = `uid:seq`, `type` = `dev.basera.agent.<kind>`, `data.principal` = who acted, with the
details their sign-in carried). Read it at `GET /audit` on a daemon or `GET /cluster/v1/audit` on
routers, or have it sent to a signed webhook, a JSON-lines file or stdout (`[audit] sinks`; on
routers `--event-webhook-audit`). [Send the audit trail to your
system](GUIDE.md#send-the-audit-trail-to-your-system) has the setup, the signature check and the
pull API; [Add your own identity details to audit](GUIDE.md#add-your-own-identity-details-to-audit)
shows how OIDC claims, verify webhooks and token labels reach it.

### Process trace

With `[light] trace = true`, the journal records the commands Basera starts in a Light agent and
their exits (`trace_exec`, `trace_exit`). See [Trace the commands an agent
runs](GUIDE.md#trace-the-commands-an-agent-runs). A gVisor trace is next.
