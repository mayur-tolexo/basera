# Phase 1 plan

Linux, single node. Each milestone ends with passing tests, a demo command, measured numbers and
open questions. The design is in `rfcs/0001-core-model.md`.

| Milestone | Builds | Demo | Done when |
|---|---|---|---|
| M0 Skeleton (done) | Workspace, config, tracing, driver traits, host probes, `basera doctor`, CI (fmt, clippy `-D warnings` and tests on Linux, macOS and Windows) | `basera doctor` | Doctor reports every probe on macOS and in the Linux VM, and CI is green |
| M1 Store + API (done) | SQLite store and migrations, journal with gapless per-object `object_seq`, Agent state machine, generic resource CRUD and watch over HTTP, `ResourceDefinition` with JSON Schema validation | `basera apply -f agent.yaml`, `basera events researcher` | Transition table test, journal append-only test, concurrent-append ordering test, a custom kind round-trips |
| M2 Light tier | Journal blobs for payloads over 4 KiB and journal retention (both moved from M1, since exec output is the first large, high-volume event), `basera-policy`, `basera-exec` (no_new_privs, seccomp, three stacked Landlock rulesets, then execve), namespaces, cgroups v2, workspace, concurrent exec, streaming output, Light single-tenant guard | `basera exec researcher -- cat /etc/shadow` is denied and journalled | Escape tests pass (outside `/workspace`, write `/usr`, ungranted port, agent widening tenant), 10 parallel execs pass, cold start measured |
| M3 gVisor | runsc Isolator with the same conformance suite as M2; the launcher under its own Landlock ruleset | same as M2 with `runtimeClass: gvisor` | Shared conformance suite green on both tiers |
| M4 Park/resume | runsc Snapshotter, Pool controller, router with bounded park queue, idle-suspend controller | `basera suspend` then `exec` resumes | Resume p50/p95 measured against the 1 s target; running agents never queue |
| M5 Tenancy | PAT authenticators, OPA authorizer (fails closed), quotas, per-tenant encrypted snapshots, netns default deny, egress gateway with host allowlist, scrub | two-tenant suite | No leak across tenants, including after scrub and worker reuse |
| M6 MCP | rmcp server with the hosted tool catalogue, `ToolSet` (`builtin`, `command`), contract test against recorded cloud fixtures | an MCP client switches between hosted and local by URL | Contract test green, schema diff clean |
| M7 Fork + replay | Fork from a snapshot plus journal position, replay a journal onto a fresh agent with a divergence report | `basera fork researcher --at 120 --name r2` | Fork and replay tests green |

## Crates

| Crate | First milestone | Role |
|---|---|---|
| `basera-core` | M0 | ids, isolation and tier enums, errors; later the state machine. No I/O. |
| `basera-platform` | M0 | driver traits, capability and probe types, non-Linux stubs |
| `basera-linux` | M0 | Linux probes; then the Light and gVisor drivers |
| `baserad` | M0 | daemon binary |
| `basera-cli` | M0 | `basera` binary |
| `basera-api` | M1 | wire types: the envelope, built-in kind specs, watch and journal events, errors |
| `basera-store` | M1 | SQLite, migrations, journal, blobs |
| `basera-server` | M1 | axum API, kind registry, generic handlers, watch; controllers from M2 |
| `basera-policy` | M2 | policy layers and intersection, serialised for `basera-exec`. No async, no I/O. |
| `basera-exec` | M2 | helper binary: apply policy, then execve |
| `basera-router` | M4 | worker claim, park queue |
| `basera-tenancy` | M5 | Authenticator, Authorizer, quotas, KeyProvider, snapshot crypto |
| `basera-gateway` | M5 | egress proxy |
| `basera-mcp` | M6 | MCP server and ToolSet handlers |
| `basera-testkit` | M2 | gated-test helpers, two-tenant fixtures |

Crates are created in the milestone that first needs them, not up front.
