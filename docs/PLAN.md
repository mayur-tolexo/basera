# Plan

Basera is a language-agnostic agent OS: any program in any language runs in an agent's sandbox,
and any agent framework can drive it over HTTP or MCP. The design is in
[RFC-0001](rfcs/0001-core-model.md); decisions and their reasons are in
[DECISIONS.md](DECISIONS.md).

| Milestone | Delivers | Status |
|---|---|---|
| M0 Skeleton | Workspace, configuration, host probes, `basera doctor`, CI on Linux, macOS and Windows | Done |
| M1 Store + API | SQLite resources and append-only journal, generic resource API with watch, `ResourceDefinition` | Done |
| M2 Light tier | `basera-exec` (namespaces, seccomp, three stacked Landlock rulesets), the Light runtime, the agent manager (start on demand, idle parking, scrub on delete), the 14 agent tools over HTTP, `basera up`, `exec`, `cp`, `python`, `ps`, `logs`, `kill`, and `basera mcp` | Done |
| M3 Safe internet | Egress gateway inside each agent's network namespace; per-tenant and per-agent host allowlists; every connection journalled; HTTP(S) proxy environment set for agents | Done |
| M4 Install anywhere | Release binaries for Linux x86_64 and aarch64, an install script, a container image for macOS and Windows hosts, a systemd unit, and an AppArmor profile | Done |
| M5 Integrations | Cedar tool policies (cedar-for-agents) and agentgateway: MCP over HTTP, egress chaining with agent identity, trusted endpoints | Next |
| M6 Snapshots and fork | Workspace snapshots, fork an agent from a snapshot plus a journal position, journal blobs for large payloads, and journal retention | Planned |
| M7 Multi-tenant | gVisor runtime (the tenant boundary), PAT authentication, OPA authorization that fails closed, per-tenant quotas, TCP API | Planned |
| M8 Replay | Replay a journal onto a fresh agent and report where results diverge | Planned |

Tier 0 (Wasm) was dropped (ADR-020): it runs only Python and Wasm modules, and Basera's point is
running anything.

## Crates

| Crate | Role |
|---|---|
| `basera-core` | Names, phases, tiers, isolation levels, policy rule types. No I/O. |
| `basera-api` | Wire types: the object envelope, built-in kinds, the tool catalogue, watch and journal events. |
| `basera-store` | SQLite resources and the append-only journal. |
| `basera-policy` | Policy layer validation and intersection, and the `basera-exec` request format. |
| `basera-platform` | Driver traits, capabilities, the shared Python interpreter protocol, host-report types. |
| `basera-linux` | Linux host probes and the Light runtime. |
| `basera-exec` | The policy helper binary. Synchronous, no network. |
| `basera-server` | The resource API, the agent manager and the tool endpoints. |
| `baserad` | The daemon: configuration, bootstrap defaults, the private socket. |
| `basera-cli` | The `basera` binary, including `up` and `mcp`. |
