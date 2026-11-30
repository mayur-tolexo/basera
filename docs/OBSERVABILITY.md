# Observability

Basera reports what it does in three ways:

| Signal | Where | Use it for |
|---|---|---|
| **Metrics** | `GET /metrics` (Prometheus/OpenMetrics) on the socket, and over TCP with `[metrics] listen` | Dashboards and alerts: throughput, latency, errors, agents by phase, sandbox start times |
| **Traces** | OpenTelemetry over OTLP/HTTP, with `[tracing] otlp_endpoint` or `OTEL_EXPORTER_OTLP_ENDPOINT` | Following one slow or failing call through the daemon |
| **Journal** | `basera events AGENT`, `GET .../events` | The audit record of everything one agent did, per call |
| Logs | stderr, text or JSON (`[daemon] log_format`) | The daemon itself |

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
phases and layers. Agent names and tenants never become label values; they're in traces and the
journal.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `tool_calls_total` | counter | `tool`, `outcome` | Tool calls; `outcome` is `ok` or the error code (`policy_denied`, `exec_failed`, `deadline_exceeded`...) |
| `tool_call_duration_seconds` | histogram | `tool` | Tool latency as the caller sees it, journal writes included |
| `sandbox_start_duration_seconds` | histogram | `runtime`, `kind` | Time to `create`, `restore` (gVisor) or `thaw` a sandbox |
| `sandbox_start_failures_total` | counter | `runtime` | Sandboxes that failed to start |
| `checkpoint_duration_seconds` | histogram | `runtime` | Time to checkpoint on suspend (gVisor) |
| `agents` | gauge | `phase` | Agents by phase, counted at scrape time |
| `live_agents` | gauge | `runtime` | Agents with a sandbox (running or frozen) |
| `agent_transitions_total` | counter | `to`, `reason` | Phase changes; `reason` is `idle`, `owner`, `frozen_too_long`, `restart`, `thaw`, `thaw_failed`, `shutdown`, `oom_killed`, `crashed`, `error` or empty |
| `egress_decisions_total` | counter | `allowed` | Egress gateway decisions |
| `policy_denials_total` | counter | `layer` | Denials Basera observed: `platform`, `tenant`, `agent`, `workspace`, `sandbox`, or `policy` when no single layer is to blame |
| `journal_batch_size` | histogram | | Writes per group commit; above 1 means calls are sharing fsyncs |
| `journal_commit_duration_seconds` | histogram | | One group commit, fsync included |
| `http_requests_total` | counter | `method`, `route`, `status` | API requests; `route` is the route template |
| `http_request_duration_seconds` | histogram | `runtime` (the route) | API latency by route |
| `process_resident_memory_bytes` | gauge | | Daemon RSS |
| `snapshot_uploads_total` | counter | `outcome` | A single daemon's snapshot uploads after a suspend: `saved`, `failed`, or `skipped` (a newer suspend, a deleted agent, or one that started while being packed) |
| `janitor_removed_total` | counter | `kind` | What the janitor removed: `orphan`, `checkpoint`, `image` or `snapshot` |
| `janitor_reclaimed_bytes_total` | counter | `kind` | Bytes those removals freed (not counted for store snapshots) |

### Cluster routers

In cluster mode each router serves capacity gauges on `--metrics-listen` (Helm: a separate
`<release>-metrics` Service, since the `pool` label can name a tenant). Use them for dashboards,
or for KEDA or an HPA if Basera doesn't size the pools itself.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `cluster_chunks` | gauge | `pool` | Live chunks taking placements |
| `cluster_empty_chunks` | gauge | `pool` | Live chunks with no agents |
| `cluster_free_cpu_millis` | gauge | `pool` | Unreserved CPU across the pool's chunks |
| `cluster_free_memory_bytes` | gauge | `pool` | Unreserved memory across the pool's chunks |
| `cluster_leader` | gauge | | 1 on the router acting as controller |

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
```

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

Tracing costs nothing when unset: no exporter is created.

## The journal

Metrics say how many and how fast. The journal says exactly what happened to one agent, call by
call, durably. See [ARCHITECTURE.md](ARCHITECTURE.md#10-journal-and-store) for its event types.

```sh
basera events my-agent              # tool calls, results, denials, egress decisions, phases,
                                    # and sandbox_exited with its reason (OOMKilled, exited)
basera events my-agent -f           # follow live
```
