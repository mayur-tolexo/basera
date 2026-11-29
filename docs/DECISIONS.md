# Decisions

Short ADRs. Each records what was decided, why, and what would reopen it. Assumptions taken
without an explicit answer are marked **assumption**, and the milestone summary raises them.

## ADR-001 Name, repository, terminology (2026-11-29)
The project is **Basera** (बसेरा, a roost where birds rest for the night): agents rest when idle and
wake on demand. Binaries are `baserad` (daemon), `basera` (CLI) and `basera-exec` (policy helper).
The repository is `basera`, standalone because it is intended for open source. The brief's "Actor" is called **Agent**.
Reopen if the trademark check (RFC-0001 Q1) fails.

## ADR-002 Resource model, journal, drivers (2026-11-29)
Adopt RFC-0001: one generic resource API, one SQLite journal, three policy layers, seven driver
traits, and `ResourceDefinition` / `ToolSet` for extension.

## ADR-003 MCP schema source (2026-11-29)
The MCP tool surface is the hosted sandbox service's generated catalogue (protocol v1–3, 14 tools
including `interpreter_run`). It is not vendored here until publishing it is approved. Developers
keep a copy at the git-ignored path `docs/schema/sandbox-mcp-schema.json`, and tests read it from
`BASERA_MCP_CATALOG`. It is never edited by hand. Updates are a re-copy.

## ADR-004 Tier 0 stays a trait slot (2026-11-29)
The PoC (`poc/FINDINGS.md`) measured Python-on-WASI cold start at 12 ms and confirmed strong default
deny. It also found no subprocesses, no `ssl`, no pip, and no snapshot of stock CPython. Tier 0
therefore can't serve the full tool surface. It isn't built in Phase 1. When it is built, it
advertises only `fs_*` and `interpreter_run`.

## ADR-005 Linux test environment (2026-11-29, assumption)
This repo is developed on macOS. Linux-only tests run in a privileged container on Docker Desktop's
Linux VM (kernel 7.0.12-linuxkit), driven by `scripts/linux-test.sh`. Performance numbers from that
VM are labelled as such. Numbers quoted as targets must be re-measured on a real Linux host.
Production hosts are never used for tests.

## ADR-006 Privilege model (2026-11-29, assumption)
Hosts that enable the gVisor tier run `baserad` as root, because netns, veth, cgroups and runsc
checkpoint need it. Each helper runs under its own Landlock ruleset. Light-only hosts run
unprivileged and use user namespaces and a delegated cgroup subtree where the host provides them.

## ADR-007 Templates are local (2026-11-29, assumption)
`AgentClass.spec.rootfs` names a local OCI image layout or an unpacked directory. Pulling from a
registry is out of scope for Phase 1.

## ADR-008 Configuration (2026-11-29)
TOML file plus `BASERA_`-prefixed environment variables, with `__` separating nested keys (for
example `BASERA_DAEMON__LOG_LEVEL=debug`). The environment wins over the file.

## ADR-009 Wall-clock deadlines (2026-11-29)
Every CPU or time limit is checked against a monotonic wall clock, never a tick count. The PoC
measured a 40% overshoot from counting 5 ms epoch ticks on macOS, and an overshoot under 3 ms with a
wall-clock check.

## ADR-010 seccompiler for seccomp (2026-11-29)
`basera-exec` uses `seccompiler` (pure Rust, no libseccomp C dependency), which keeps the helper
small and statically linkable.

## ADR-011 Host probes measure, they don't infer (2026-11-29)
`basera doctor` reports what a syscall actually returned. Examples: the Landlock ABI comes from
`landlock_create_ruleset(NULL, 0, LANDLOCK_CREATE_RULESET_VERSION)`, and user-namespace support
comes from a forked child calling `unshare`. It does not infer support from kernel version numbers
or distribution names. A probe that can't run reports `unknown` and the reason.

## ADR-012 Light tier owner (2026-11-29, assumption)
"The host owner" in the single-tenant rule is `host.owner_tenant` in configuration, set by
`basera up`. If it's unset, the Light tier is refused for every tenant.
