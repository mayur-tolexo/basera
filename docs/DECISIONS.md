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
*Since then:* the 14 tools are compiled in (`basera_api::tools::catalog()`), kept identical to the
hosted catalogue (protocol v1–3); no external file is read.

## ADR-004 Tier 0 stays a trait slot (2026-11-29)
The PoC (`poc/FINDINGS.md`) measured Python-on-WASI cold start at 12 ms and confirmed strong default
deny. It also found no subprocesses, no `ssl`, no pip, and no snapshot of stock CPython. Tier 0
therefore can't serve the full tool surface. It isn't built in Phase 1. When it is built, it
advertises only `fs_*` and `interpreter_run`.
*Superseded by ADR-020.*

## ADR-005 Linux test environment (2026-11-29, assumption)
This repo is developed on macOS. Linux-only tests run in a privileged container on Docker Desktop's
Linux VM (kernel 7.0.12-linuxkit), driven by `scripts/linux-test.sh`. Performance numbers from that
VM are labelled as such. Numbers quoted as targets must be re-measured on a real Linux host.
Production hosts are never used for tests.

## ADR-006 Privilege model (2026-11-29, assumption)
Hosts that enable the gVisor tier run `baserad` as root, because netns, veth, cgroups and runsc
checkpoint need it. Each helper runs under its own Landlock ruleset.
*As built:* runsc checkpoint/restore and cgroups need root; sandboxes use `--network=none`, so
there is no veth. runsc is not separately Landlock-confined: the Sentry is the tenant boundary.
The egress gateway runs inside the daemon (ADR-023). Light-only hosts run
unprivileged and use user namespaces and a delegated cgroup subtree where the host provides them.

## ADR-007 Templates are local (2026-11-29, assumption)
`AgentClass.spec.rootfs` names a local OCI image layout or an unpacked directory. Pulling from a
registry is out of scope for Phase 1.
*Superseded by ADR-034:* the field is `spec.image`, pulled from a registry.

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

## ADR-013 Local callers are the host owner until M5 (2026-11-29, assumption)
Until authentication lands in M5, every request on the daemon's socket acts as principal
`local:<uid>`, with tenant `host.owner_tenant` and platform-admin rights. The socket is mode `0600`
in a `0700` directory, so only the daemon's own user can connect. If `owner_tenant` is unset,
tenant-scoped requests are refused with `no_tenant`. The daemon serves no TCP until M5.
*Since then:* tokens and the TCP API landed in M7 (ADR-029); the socket still acts as the owner.

## ADR-014 Durable journal writes on macOS (2026-11-29)
On macOS the store sets `fullfsync` and `checkpoint_fullfsync`. Without them, `synchronous=FULL`
measured 23,507 events/s, which is not durable: `fsync` leaves data in the drive cache. With them it
measured 253 events/s (4 ms p50). That still clears N4 (40/s). Linux uses `fsync`, whose
durability depends on the disk. A real-host number is still owed.

## ADR-015 Schemas: generated for built-ins, sandboxed for extensions (2026-11-29)
The JSON Schemas for built-in kinds are generated from the Rust types (`schemars`), so code and
schema can't drift. `ResourceDefinition` schemas are compiled with `jsonschema` with default
features off. That leaves no HTTP or file `$ref` resolution, so a user-supplied schema can't make
the daemon fetch URLs or read local files.

## ADR-016 Only sectioned environment variables are configuration (2026-11-29)
`baserad` reads `BASERA_<SECTION>__<KEY>` and ignores other `BASERA_*` names, so the CLI's
`BASERA_SOCKET` and the `BASERA_CONFIG` flag variable can't break startup. A typo inside a section
still fails, because unknown keys are rejected. Found by running the demo; a regression test covers it.

## ADR-017 The journal sequence is per object (2026-11-29)
The brief's per-agent sequence is implemented as a gapless `object_seq` for every object, keyed by
uid, so extension kinds get the same audit trail. For agents the two are the same thing.

## ADR-018 YAML parsing with yaml_serde (2026-11-29)
`serde_yaml` is deprecated. The CLI uses `yaml_serde`, which the YAML Organization maintains as its
successor.

## ADR-019 Fixes from the M1 reviews (2026-11-29)
Two independent reviews (correctness and security) found these bugs, reproduced several, and each
now has a regression test:
- **Watch streams.** A watch with no starting version hung once a kind had more than 256 objects,
  because the initial list filled the channel before the response was returned. Now everything is
  sent from the stream's task. Watch tasks also leaked when a client disconnected from a quiet
  stream; they now also wait on the channel closing.
- **Definition races.** Two concurrent `ResourceDefinition`s of one kind could both commit and
  then stop the daemon from restarting. Definition writes now take a lock exclusively, and object
  writes take it shared and re-resolve their kind under it. A stored definition that fails to
  compile is logged and skipped at startup instead of being fatal. A definition's `kind` and
  `scope` are immutable, since changing them orphaned existing objects.
- **Request checks.** A malformed `resourceVersion` returns `400` instead of becoming an
  unconditional write. `/status` is limited to platform admins, which means controllers.
- **Bounded responses.** List and journal responses are paginated (`limit` up to 1000, plus a
  `continue` token). Request bodies are capped at 1 MiB. Watch catch-up filters by tenant in SQL,
  backed by a new index (migration 0002).
- **Local access.** The daemon sets `umask 077`. It refuses a state or socket directory owned by
  another uid and tightens one that is group- or world-accessible. It never removes a non-socket at
  the socket path, and it rejects connections whose `SO_PEERCRED` uid isn't its own.

## ADR-020 Tier 0 is dropped from the roadmap (2026-11-29)
Basera is meant to be language-agnostic. Tier 0 runs only Python and programs compiled to Wasm
(`poc/FINDINGS.md`), so its millisecond start doesn't justify a tier. ADR-004 is superseded. The
Light tier covers trusted single-owner use, and gVisor (Tier 1) is the planned tenant boundary.
Both run any Linux program. The PoC and its numbers stay as a record.

## ADR-021 Landlock read grants never include execute (2026-11-29)
The `landlock` crate's `AccessFs::from_read()` includes `Execute`. Built from it, every read
grant was also an execute grant, and a test that expected `/workspace/tool.sh` to be refused
watched it run. `basera-exec` now maps read to `ReadFile | ReadDir` only, and execute must be
granted explicitly. Rights are requested through ABI 9 on a best-effort basis; ABI 9 adds
`ResolveUnix`, which also guards `connect()` to Unix sockets on kernels that have it.

## ADR-022 Light tier mechanics as built (2026-11-29)
- **Bind sources.** They're opened as `O_PATH` descriptors before the new root's tmpfs is mounted,
  and bound from `/proc/self/fd/N`. The host often keeps workspaces under the very directory the
  tmpfs hides.
- **Namespace files.** All of them are opened before the first `setns`, because after joining the
  mount namespace `/proc` belongs to the agent.
- **The status pipe** (fd 4) is close-on-exec and closed in pid 1, so it reaches EOF exactly when
  the program starts.
- **Signals.** The helper puts the program in its own process group and maps the daemon's signals
  onto it: USR1 → TERM, USR2 → INT, and TERM → KILL, which is what timeouts send. (Since the
  zygote, M5, commands get their signals from pid 1 over the control channel, each as itself.)
- **Measured** in Docker Desktop's Linux VM, as root and as uid 1000: cold start (create, then
  first `true`) 7.5 ms p50 / 25 ms p95; exec on a running agent 3.1 ms p50.

## ADR-023 Egress through a per-agent gateway (2026-11-29)
A Light agent's network namespace has no route out, and the daemon is unprivileged, so there is no
veth or NAT. Each running agent instead gets an HTTP proxy in the daemon, on a Unix socket
bind-mounted into its root at `/run/basera/egress.sock`. A relay forked from the agent's pid 1
listens on `127.0.0.1:3128` inside the namespace, and the agent's environment sets
`HTTP(S)_PROXY`, `ALL_PROXY`, `NO_PROXY` and `NODE_USE_ENV_PROXY`, so curl, pip, npm, git,
Python, Go and Node use it without configuration.
- **Allowlist.** It is the effective policy's network grants: `{proto: tcp, port, host}`, where
  `host` may be `*.example.com`. With no grant there is no egress, and a grant without a host
  allows any host on its port.
- **Internal addresses.** Destinations resolving to loopback, link-local (cloud metadata),
  private, CGNAT or ULA addresses are refused even when allowlisted. The gateway connects to the
  address it checked.
- **One request per plain-HTTP connection,** so keep-alive cannot reach a second host unchecked.
- **Journal.** Every decision is recorded as `net_allowed` or `net_denied`.
- **Landlock.** Layers that restrict ports also get the relay port, because the gateway, not
  Landlock, decides what lies beyond it.
- **Limit.** Only proxy-aware TCP clients get out. Raw sockets, UDP and DNS stay inside the
  namespace, which is the point.

## ADR-024 Packaging: static binaries, a user service, a narrow container (2026-11-29)
- **Static binaries.** Releases are static musl builds for x86_64 and aarch64, so one tarball runs
  on every distribution, Alpine included. The tarball also carries the systemd unit and the
  AppArmor profile.
- **A systemd user service, not a system one.** `basera up` runs under the user's systemd
  manager with `Delegate=yes`. That gives per-agent cgroup limits without root, and keeps the
  socket's single-owner model (ADR-013). A system-wide service waits for multi-tenant
  authentication (M7).
- **Cgroup take-over.** It now moves every process in the delegated cgroup into leaves before
  enabling controllers. With only the daemon moved, enabling failed with `EBUSY` whenever
  `basera up` shared its cgroup with the shell that started it. Limits were verified in a
  delegated cgroup: 64 MiB OOM-kills a 200 MiB allocation, 500m gives 1.02 CPU-seconds in 2 s of
  wall time, and pids are capped.
- **AppArmor.** A profile grants `userns` to the three binaries at their installed paths and
  otherwise leaves them unconfined, the same approach Ubuntu takes for browsers. CI runs e2e with
  AppArmor's restriction on and the profile installed.
- **Container.** The image needs `seccomp`, `apparmor` and `systempaths` unconfined, each shown
  necessary by removing it. It doesn't need `--privileged`, and the daemon runs as uid 1000.
- **The egress gateway tries every resolved address, IPv4 first.** In Docker, the first answer was
  often an unreachable IPv6 address, and the connect hung until the timeout.

## ADR-025 Commands are forked by the agent's pid 1, and the journal group-commits (2026-11-29)
`basera bench` measured the first design: `exec` at 3.8 ms p50 and 554 calls/s, flat from 4
callers up; `fs_read` at 1,784 calls/s. strace and a no-process comparison found two ceilings:
- **Per command,** the daemon forked itself, `basera-exec` started from scratch, joined six
  namespaces, and rebuilt the Landlock ruleset, re-opening every granted path. Forking a
  multithreaded daemon also contends on its address-space lock, which is why throughput fell as
  callers were added.
- **Every call** read the agent and wrote two fsync'd journal entries on one SQLite connection
  behind a mutex.

Changes:
- **pid 1 is a zygote.** It prepares seccomp and Landlock once, then serves `Spawn` requests on a
  `SOCK_SEQPACKET` socket, forking each command from itself. Stdio travels as `SCM_RIGHTS`
  descriptors. A forked child holds its own copy of the prepared rulesets, so restricting costs
  microseconds. If a granted path didn't exist yet at start, that layer is rebuilt per command, so
  a path created later still gets its rule.
- **Group commit** for agent journal entries, without weakening "journalled before it runs": each
  caller awaits its own entry's commit.
- **Read connections** (4, read-only) keep reads off the writer. List-plus-head reads share one
  transaction.
- **A fast path** for running agents skips the database. Owner suspend and delete remove an agent
  from the table before it can be hit.

Result on the same host:
- exec 1.9 ms p50, and about 3,000 calls/s at 32 callers (4,089 at 64);
- fs_read 9,000 to 12,700 calls/s;
- sandbox creation 345/s;
- the first interpreter call 19 ms (was 38 ms).

Idle memory per agent rose from 193 to 247 KiB PSS, the prepared policy held by pid 1.

**Security.**
- pid 1 never applies the agent's policy to itself, as before. The control socket is held only by
  pid 1 and is close-on-exec everywhere else.
- Children run under seccomp, which denies `ptrace` and `process_vm_*`.
- `/proc/1/mem` is read-only to them through the platform layer. Reaching pid 1 still means
  escaping the sandbox first.

## ADR-026 Parking freezes first, then suspends (2026-11-29)
Parking used to stop the sandbox, so a woken agent kept its files but lost its processes and
interpreter state. Parking is now two stages:
- **Frozen.** After `idleTimeout` (default 1m), the sandbox is frozen in place: processes and memory
  are kept, and the next call thaws it first.
  - With a delegated cgroup, this is the kernel's cgroup v2 freezer (`cgroup.freeze`). It's
    invisible to the processes and covers ones forked later.
  - Without one, pid 1 stops and continues every other process in the namespace (`kill(-1)`).
- **Suspended.** After `suspendAfter` frozen (default 1h), the sandbox is stopped and its memory
  released, as before.

Details:
- **Measured thaw:** 0.046 ms with the cgroup freezer, 0.15 ms with signals. A counting thread
  makes no progress while frozen, and interpreter variables survive (`light.rs` and
  `light_cgroup.rs` tests, and e2e).
- **Agents with background processes** (`process_start`) are never frozen, so a dev server keeps
  serving.
- **Status writes** for both stages join the journal's group commit, so they keep order with tool
  calls. The `Running` write on thaw is queued, not awaited, so it shares the call's own commit.
- **Measurement pitfall.** End to end, a call that thaws an agent costs what any call costs after
  the same idle pause. On Docker Desktop's VM, that is about 5 to 7 ms for the first call after 2 s
  idle, frozen or not, against 1.6 ms back to back.

**Not addressed:** freezing keeps memory in RAM. Keeping it across a full suspend (on disk) needs a
checkpoint, which the gVisor tier (`runsc checkpoint`) will provide.

## ADR-027 The gVisor tier as built (2026-11-29)
RFC-0003 is implemented as the `gvisor` runtime (`basera-linux/src/gvisor`).
- **Zygote in the sandbox.** `basera-exec --sandbox` is the sandbox's pid 1. It connects to the
  daemon's per-agent socket through `--host-uds=open`, forks each command, and frames its output.
  Descriptors can't cross gVisor's host-socket bridge. After a restore, the old connection reads
  EOF, and the zygote reconnects with every process and pipe intact.
- **Policy as mounts.** gVisor implements no Landlock, so the effective policy becomes the mount
  table: an ungranted path is absent, read-only grants are `ro`, and grants without execute are
  `noexec`. The network is `--network=none`, with the egress relay going to the gateway over a
  host socket.
- **Suspend checkpoints.** The manager suspends a runtime that advertises `Checkpoint::Memory` with
  `checkpoint`, records the image in `status.snapshot`, and resumes with `restore`, falling back
  to a fresh sandbox. Interpreter ids are parked across the checkpoint and re-subscribed on
  restore, so Python state survives a suspend.
- **Detached runsc.** `runsc run -detach` leaves processes holding its stdio, so the driver sends
  that stdio to a file and waits only for `runsc` to exit. Capturing it hung forever.
- **Exit reporting (both tiers).** A command's exit is reported after its output reaches EOF, or
  100 ms after it exits. Without that, `sh -c 'sleep 30 & echo started'` held the call open until
  the background child exited.
- **Root and the Light tier.** A root daemon refuses Light agents unless `light.allow_root` is set,
  because uid 0 in the agent's user namespace would be the host's root and could read every
  root-only file its grants cover. Without Light, the default class on a root daemon is `gvisor`.

Measured end to end with `basera bench --runtime gvisor` (arm64 VM, root):

| | gVisor | Light |
|---|---|---|
| New agent, first command | 35.7 ms | 7.0 ms |
| exec | 3.9 ms | 2.0 ms |
| Suspend, then back | 36.4 ms, memory restored | 7.7 ms, files only |
| Idle memory per agent | about 21 MiB | about 250 KiB |

At the runtime level, checkpoint takes 33 ms and restore 37.6 ms with a 25.6 MB interpreter
variable.

## ADR-028 Observability: Prometheus metrics, optional OTLP traces (2026-11-29)
- **Metrics** use `prometheus-client` (OpenMetrics text, no global macros). They're served at
  `/metrics` on the socket, and with `[metrics] listen` on a TCP listener that serves nothing
  else, so scrapers need no credentials.
- **Labels are bounded by design**: tools, outcomes, runtimes, phases, layers, and HTTP route
  templates (`MatchedPath`). Free-text reasons map to a fixed set. Agent names and tenants go to
  traces and the journal, never to labels, so a million agents can't blow up a Prometheus.
- **Agent gauges** are computed at scrape time from the store and the live table, so they can't
  drift from the truth.
- **Traces** use OpenTelemetry over OTLP/HTTP with a batch exporter. They're on only when an
  endpoint is configured (`[tracing] otlp_endpoint` or `OTEL_EXPORTER_OTLP_ENDPOINT`), with spans
  for tool calls, agent start and agent suspend.
- **`examples/observability`** runs Basera, Prometheus, Grafana (dashboard provisioned from
  `dist/grafana/basera-dashboard.json`) and Jaeger with one `docker compose up`. All four were
  verified: the target is up, tool counts are visible, the dashboard is provisioned, and Jaeger
  shows `tool_call` spans with tool and outcome.

## ADR-029 Remote access: bearer tokens, a TCP API with TLS, quotas (2026-11-29)
- **Tokens** are `bsr_<id>_<secret>`. Only a SHA-256 of the secret is stored, compared in constant
  time. Each token carries a tenant, an optional platform-admin flag and an optional expiry.
  Platform admins create, list and revoke them (`POST/GET/DELETE /tokens`, `basera token`); the
  token is shown once.
- **The TCP API** (`[api] listen`) serves the same routes as the socket, behind a bearer-token
  layer that sets the principal. With `tls_cert` and `tls_key` it speaks TLS: rustls with the
  pure-Rust ring provider, so static musl builds keep working. Without TLS, it refuses
  non-loopback addresses unless `allow_plaintext = true` says the network is protected otherwise
  (a service mesh, for example).
- **The CLI** takes `--url`, `--token` and `--ca` (or `BASERA_URL`, `BASERA_TOKEN`, `BASERA_CA`)
  and speaks to a remote daemon. Every command works remotely, `basera mcp` included.
- **Quotas.** A tenant's `Quota` named `default` caps `maxAgents` (checked at creation; updates
  always pass) and `maxRunning` (checked when a sandbox starts). Only platform admins write
  quotas. Two concurrent creates can briefly exceed `maxAgents` by one; the count isn't locked.
- **Tenancy** comes from the token. Access-control runtimes (Light) still serve only
  `host.owner_tenant`, so other tenants' tokens are for the gvisor runtime.

## ADR-030 Kubernetes, one node per release, through a Helm chart (2026-11-29)
- **Shape.** One StatefulSet with one replica, and a volume for `~/.basera` (resources, journal,
  workspaces, checkpoints). Basera keeps its state in local SQLite and files, so one pod is one
  node. Scaling past one node needs the router and shared storage of M8b, not more replicas.
- **One image, two variants.** `GVISOR=true` adds `runsc`, downloaded and checked against its
  sha512. `runtime: gvisor` selects the `-gvisor` tag and runs the pod as root. Light runs as uid
  1000, as in Docker.
- **Admin token.** The chart creates a random `bsr_admin_<secret>` Secret, and keeps it across
  upgrades with `lookup`. The daemon reads `api.admin_token_file` at start and registers it with
  `register_admin`. That call is idempotent, and it rotates the token when the Secret changes. A
  non-admin or revoked record with the same id is replaced, never trusted.
- **Privileges.** Sandboxes need user namespaces, mounts and a fresh `/proc`, which pod defaults
  block. `privileged` is the default because it works everywhere. `unconfined` grants the same
  without privileges, using `hostUsers: false` and `procMount: Unmasked` (Kubernetes 1.33+). It is
  experimental until it's verified on a cluster with user namespaces; kind can't start such pods.
- **Measured** on kind 1.35, arm64: 5.3 s (Light) and 4.2 s (gVisor) from `helm install` to the
  first output. In-pod `basera bench` matches the host within noise. Remote exec through
  port-forward with the admin token, rejection of a bad token, metrics scraped from the Service,
  workspace persistence across pod deletion, and token stability across `helm upgrade` were all
  checked by hand. Helm lint and template rendering run in CI.

## ADR-031 gVisor agents run unprivileged inside the sandbox (2026-11-29)
- **Found while testing the Helm chart.** gVisor agents ran as uid 0 inside the sandbox, and the
  host's `/etc` is bind-mounted read-only. Mode bits still let root-owned files through, so an
  agent could read the host's `/etc/shadow`, SSH host keys, and anything else only root can read.
  That breaks the tenant boundary. The e2e suite had skipped its `/etc/shadow` check on root
  daemons, which is how this went unseen.
- **Fix.**
  - Pid 1 (`basera-exec --sandbox`) keeps root inside the sandbox, but the OCI spec now grants it
    only `CAP_SETUID` and `CAP_SETGID`.
  - Each command clears its supplementary groups, then `setgid`/`setuid` to `SANDBOX_UID` (1000)
    before `no_new_privs`, seccomp and exec, so commands hold no capabilities.
  - The workspace is handed to that uid on the host: recursively, once, for workspaces from
    before. Files the API writes take the workspace owner's uid and gid.
  - The sandbox's `/` is mode 0755 so the agent user can walk it.
- **Compatibility.** `SandboxInit.uid`/`gid` are `serde(default)` 0. An older zygote reading a
  newer request ignores them, and a newer zygote reading an older request keeps the old behaviour.
  A checkpoint taken before the change restores with its processes still root. They become
  unprivileged at the next fresh start.
- **Tests.** The gVisor section of `scripts/e2e.sh` now checks `id -u` is 1000, that
  `/etc/shadow` is refused, and that the agent can edit a file the API wrote. The whole suite
  passes as root with the gVisor tier.

## ADR-032 Journal durability is configurable (2026-11-30)
- **Measured cost.** With `journal_sync = "always"` every tool call waits for two fsyncs, its call
  and its result. On a test node's NVMe (no power-loss protection) each fsync is 5 ms, so 10 ms of every
  call was disk: `fs_read` took 10.9 ms, against 0.4 ms of actual work.
- **`interval`** answers first. The writer waits one `journal_interval` after the first queued
  entry, then commits everything queued, in 256-entry transactions back to back, so the delay
  stays one window under any load. Phase changes still wait, as do flushes. A clean stop flushes
  everything; a crash loses at most the window.
- **Default stays `always`**, in the Helm chart and the CI benchmark too. With `interval` set,
  `exec` went from 14.3 to 2.2 ms and file calls from 11–16 to 0.4 ms on that node, in the run
  recorded here; PERFORMANCE.md's 32-core table is a later run (2.8 ms and 0.06 ms).

## ADR-033 Per-sandbox cgroups for the gVisor tier, opt-in (2026-11-30)
- **Mechanism.** Each gVisor sandbox gets a leaf under the daemon's cgroup with `cpu.max`,
  `memory.max` and `pids.max`. `linux.cgroupsPath` points runsc at it, so the Sentry and gofer are
  inside it and the kernel enforces the limits. The daemon's cgroup is taken over once per
  process and shared with the Light tier (`Cgroups::shared`).
- **Opt-in (`gvisor.cgroups = true`).** Taking over a cgroup on hosts that didn't delegate one
  would change existing installs, so the default is off and a warning says limits aren't
  enforced. With the setting on and no delegation, agents asking for limits are refused.
- **Over the limit the whole sandbox is OOM-killed,** as a pod would be. The agent then reports
  `sandbox exited: OOMKilled` (ADR-035).
  *Since then (ADR-057):* the limit is `memory.high` and Basera, not the kernel, does the kill.
- **Verified** on a cluster node: the leaf of a 1 CPU / 2 GiB agent reads `100000 100000`, `2147483648` and
  `4096`, with the sandbox's processes inside. In tests, a 128 MiB agent can allocate 32 MiB and
  is killed allocating 400 MiB.

## ADR-034 OCI images as gVisor roots, treated as untrusted input (2026-11-30)
- **Pull.** `basera-image` uses oci-client over rustls with the host's platform. Layers download
  in parallel to scratch files, each capped at its declared size and checked against its digest.
  They are unpacked in order with OCI whiteouts and published by rename under
  `images/<digest>/rootfs`. A per-digest lock and a unique scratch directory per pull stop two
  references to the same digest from corrupting the cache. A reference→digest index lets a
  cached image start without the registry: an outage or a rate limit doesn't stop a resume.
- **Security, from a review that found a host-file deletion bug before release.** Every path an
  image names is resolved inside the image root: symlinks are followed but confined, absolute
  targets restart at the root and `..` stops there, as with `openat2(RESOLVE_IN_ROOT)`.
  Whiteout names are validated. Existing entries are removed, never followed, before being
  replaced. Hard links are made by Basera inside the root. Unpacked size (8 GiB) and entry count
  (2M) are bounded, pulls time out after 10 min, and only allowlisted registries are contacted.
  Tests cover each attack: opaque dirs, whiteouts, files and directories through a link to the
  host, implicit parents, relative links climbing out, and hard links re-created by later layers.
- **Runtime.** The image is the sandbox's read-only root. Writes go to a per-agent overlay
  (`--overlay2=root:dir=`) on local disk, kept across suspend and removed with the agent. Host
  paths aren't bound in. The image's `Env` comes first in each command's environment, so classes
  and the egress gateway can override it.
- **Policy.** An image agent needs write and execute on `/tmp` in its effective policy: its root
  adds nothing beyond that scratch space, and a tenant that narrowed `/tmp` can't be escaped this
  way.
- **The sandbox helper must run in any image.** Release builds of `basera-exec` are static musl.
  A debug build needs the image's libc to match.
- **Measured** on a 32-core x86 server: a first pull of a 400 MB image to the first command took
  8.0–8.5 s; from the cache, 0.04 s. Details in PERFORMANCE.md.

## ADR-035 Sandbox death, restart policies and clean restarts (2026-11-30)
- **Detection.** Both runtimes signal when a sandbox's pid 1 goes away (its control channel
  closes). The manager drops the dead sandbox under the agent's start gate (a new sandbox reuses
  the worker id, so a racing start waits). It records `sandbox_exited` with the reason (`OOMKilled`
  from the cgroup's `memory.events`, else `exited`; since ADR-057 also when Basera's memory watch
  killed it) and marks the agent `Failed`. A sandbox that
  went away because Basera suspended or deleted it is no longer live, and is ignored.
- **`restartPolicy`** on AgentClass: `OnDemand` (default) starts it on the next call; `Always`
  restarts it through the background loop after 1 s doubling to 5 min, reset after ten minutes up,
  like a kubelet's backoff; `Never` refuses calls (`agent_failed`) until the agent is updated.
- **Clean stops keep memory.** On SIGTERM, running agents on runtimes that checkpoint memory are
  suspended in parallel within 25 s, then the journal is flushed. Interpreter reattach ids are
  saved with the checkpoint, so a restarted daemon reattaches interpreters too.
- **Critical tasks are supervised.** If the journal writer, the reaper or the restart loop ever
  panics, the process exits so the service manager restarts it, instead of running half-alive.
- **Verified end to end on gVisor:** an OOM-killed agent reports it and restarts on the next call;
  `kill -9` of a sandbox under `Always` is journalled and restarted unasked; a Python variable
  survives a SIGTERM restart of the daemon.

## ADR-036 A trusted gateway listener (2026-11-30)
- **Need.** A platform with its own edge (authentication, routing, tenancy) should be able to use
  Basera as its sandbox runtime without changing its clients or doing work twice.
- **Shape.** `[gateway] listen` serves `POST /v1/tools/call` and `/v1/tools/list` in the
  sandbox-daemon protocol: dotted tool names, `{"result": ...}` on success, `{reason_code,
  message}` with the matching status on errors, and `X-Protocol-Version` 1 to 3. The agent comes
  from a header the gateway sets. Every gateway agent lives in one tenant, and calls go through
  the same `tools::call` as the API. A gateway's cell `deadline` argument is dropped.
- **No credentials on this listener.** The gateway has already authenticated the caller. Only the
  gateway may reach the port, through a NetworkPolicy or a private bind. The management API
  keeps its tokens.
- **Thin mode.** `journal_sync = "off"` skips tool-call journal entries; `idle_timeout` and
  `suspend_after = "off"` leave pausing to the platform. A call then costs a header read, an
  in-memory agent lookup and the fork in the sandbox.

## ADR-037 Cluster mode: chunks, a router in the call path, Postgres (2026-11-30)
- **Decision.** Implements part 1 of [RFC-0004](rfcs/0004-cluster-mode.md). A chunk is a Basera
  daemon of a fixed size that admits agents against it (`[cluster] cpu`/`memory`, or a downward
  API directory). `basera router` is stateless; Postgres holds chunks, agents, shared kinds and
  tokens. A single daemon without `[cluster]` is unchanged.
- **Hot path.** A tool call to a running agent is a cache lookup and one forwarded request: no
  store access, no plugin. Routes are invalidated by `LISTEN/NOTIFY`; a stale one is caught by
  the chunk (421 `agent_not_here`) and repaired with one store read.
- **Lifecycle.** Each create, suspend, resume or delete is one transaction. Placement is power of
  two choices over the router's view of chunks, confirmed by a conditional reservation in
  Postgres, with the chunk's admission as the final check. A chunk's reservation is recomputed
  from its agents on every lease renewal, so it heals itself.
- **Trust.** Routers authenticate callers and name them to chunks in headers backed by a shared
  secret (`[cluster] secret_file`); chunks trust nothing else on those headers.
- **Leases.** Chunks renew every 2 s with a 10 s TTL. Routers stop placing on and fail fast for a
  lapsed chunk; a chunk that can't renew refuses routed calls (`503 lease_lost`).
- **Not yet.** Snapshots in object storage, restoring agents after a lost chunk, the route feed
  for edges, plugins, and the `ChunkPool` controller are parts 2 and 3 of RFC-0004.

## ADR-038 Cluster durability: snapshots, moves, lost chunks (2026-11-30)
- **Decision.** Implements part 2 of [RFC-0004](rfcs/0004-cluster-mode.md).
- **Snapshots.** A `SnapshotStore` (local directory or S3-compatible, via request signing only)
  holds an uncompressed tar of an agent's workspace and checkpoint. Unpacking refuses `..`,
  absolute paths, hard links, devices and writes through symlinks. A chunk uploads after every
  suspend, in the background with retries, and records the reference only if the agent is still
  at the epoch it was taken at; an older upload never replaces a newer one.
- **Epochs.** Routers label every agent they send a chunk with its placement epoch
  (`basera.dev/epoch`). Every move adds one.
- **Moves.** Resuming an agent whose chunk is full or gone, or calling an agent the cluster
  suspended, claims it for a chunk with room in one compare-and-set (epoch + 1, room reserved).
  The chunk creates it suspended (a new lifecycle edge, Created → Suspended), restores the
  snapshot into its own paths, and resumes it. A router that loses the race waits for the winner.
- **Lost chunks.** One router at a time is the controller, elected by a session advisory lock in
  Postgres. It declares chunks lost 10 s after their lease runs out: agents with a snapshot
  become Suspended (to wake elsewhere), the rest Failed. A returning chunk is told its
  assignments on every renewal and drops copies of agents that moved. A chunk lost for a day is
  deleted, so chunk ids that never return (a pod or node replaced) don't pile up or hold their
  pool; one that does return registers again.
- **Not yet.** Timed checkpoints of running agents (the runtimes can't checkpoint without
  stopping), snapshot compression and garbage collection of superseded snapshots.

## ADR-039 Pools, and chunks without cluster credentials (2026-11-30)
- **Decision.** Implements the tenancy revision of [RFC-0004](rfcs/0004-cluster-mode.md).
  Pools are the tenant boundary: `shared` (tiers allowed) or `dedicated` to one tenant. A
  tenant's agents are placed, moved and restored only in its dedicated pool, else in a shared
  pool its tier allows, else refused (403 `no_capacity_assigned`).
- **Secrets.** A pool's secret is HMAC-SHA256 of the router key over the pool's name. Routers
  derive it to sign calls to the pool's chunks and to check the chunks' calls; nothing stores
  it, and `basera pool-secret` prints it for an operator. Rotating the router key rotates every
  pool's secret.
- **Credentials only in routers.** Chunks hold their pool's secret and nothing else: they renew
  leases and record snapshots through a chunk-facing router API, and move snapshots through URLs
  presigned for one key (`tenants/<tenant>/<agent>/<epoch>-<seq>.tar`; a local store is served
  by the routers under `/cluster/v1/blobs/`). A dedicated pool's chunks refuse other tenants.
- **Fencing.** A snapshot is recorded only for the agent's current uid, epoch and pool, and never
  over a newer sequence. The router deletes an upload only when a newer sequence of the same
  placement beat it, never on a fence miss, so no chunk can delete another's snapshot. A chunk
  claims a snapshot before packing it: the agent is pending until that (or a newer) upload is
  recorded, so a move never restores an older one. An upload the chunk gives up on (refused by
  object storage, or after about half an hour of retries) is abandoned, so the agent can move
  with its last recorded snapshot; a lost chunk falls back to it too.
- **Stopping a chunk.** A chunk that stops cleanly suspends every running agent and waits for
  their uploads, so a rollout or drain loses nothing; only a crash falls back to older snapshots.
- **Stale starts.** The controller settles an agent left Starting by a router that died: Running
  only if its chunk reports it running at the row's epoch, else abandoned.
- **Flags win.** `--pool` flags are applied on every router start, overwriting edits made through
  `/cluster/v1/pools` to the same pool: the deployment is the source of truth for the pools it
  names.
- **Breaking.** Chunks no longer take `store_dsn_file` or `[cluster.snapshots]`; routers take
  the snapshot store (`--snapshots-kind`, `--s3-*`). Cluster mode had not been released.
- **Not yet.** Per-pool secret rotation, presigned multipart uploads (one presigned PUT is 5 GiB
  on S3), pool sizing and headroom (`ChunkPool`).

## ADR-040 Lifecycle events, the route feed, the gateway at routers (2026-11-30)
- **Decision.** Implements RFC-0004 F1 and F10 and extension seams 2 and 8.
- **Outbox by trigger.** A Postgres trigger on `agents` writes one outbox row per lifecycle
  change (insert, phase change, move, delete) in the same transaction, so no code path can
  forget an event. The row id is the cluster's change version and each event's idempotency key
  (a kind can repeat at one epoch, so `agent/epoch/kind` from the RFC sketch would collide).
- **Reading safely.** Ids are taken before commit, so readers stop at a settled frontier: the
  highest id below which every id is present, or missing for longer than 10 s by the database's
  clock (a rollback). Placement looks for room before inserting, so a refused create takes no
  id. A router starting on an empty outbox waits for transactions then open to end.
- **Delivery.** The controller sends each webhook its next batch past a stored cursor and moves
  the cursor only on success: at least once, in order, one task per sink so a slow one delays
  only itself, and a new leader resumes from the cursor. Events are kept 7 days, with or without
  sinks, and never pruned before every sink has them.
  (Since ADR-047 a delivery is a CloudEvents batch signed the Standard Webhooks way.)
- **Route feed.** Platform admins only. Each route carries an edge secret derived from its
  pool's secret: chunks accept it for forwarded calls, routers never accept it as a chunk's
  credential, and the pool's secret can't be recovered from it. An edge can still act as any
  tenant toward those chunks, as a router can. A version older than what is kept, or newer than
  the cluster's, gets a full sync.
- **Gateway.** The protocol mapping moved to `basera_core::gateway`; routers translate gateway
  calls into their own agent tool calls, so waking and stale-route repair apply. Agent and tool
  names must be plain names before they become path segments.
- **Not yet.** gRPC sinks and admission, placement and authenticator plugins (part 3b); the
  `ChunkPool` controller and headroom (part 3c).

## ADR-041 Authenticator, admission and placement plugins (2026-11-30)
- **Decision.** Implements RFC-0004 extension seams 1, 3 and 5, loaded from one router file
  (`basera router --plugins`, Helm `cluster.plugins`).
- **Authenticators.** Basera tokens stay built in; other tokens go through a chain: OIDC/JWT
  (verified locally against the issuer's JWKS, RSA and EC keys only, issuer, audience and expiry
  checked, tenant from a claim, platform admin by a claim value, keys refetched on an unknown id
  at most once a second) and HTTP verify webhooks (`TokenReview`). Successes are cached by token
  hash, never past the credential's expiry; an outage keeps serving callers verified in the last
  10 minutes, but never a token refused since. An issuer only sees tokens that name it, so
  several issuers and a webhook share the chain.
- **Admission.** On create and on every start (created running, resumed, woken), the router
  enforces each tenant's Quota (`maxAgents`, `maxRunning`) across the cluster, then asks each
  admission webhook (`AdmissionReview`) configured for that action; a create that runs at once
  also asks the hooks that judge starts. A denial is 403 `admission_denied` and leaves nothing
  behind. The cluster quota is checked before placement, not in its transaction: requests that
  race can pass it together (each chunk still enforces its own share). Only platform admins set
  or delete Quotas.
- **Hooks.** Every webhook must name its timeout, fail mode (`open` or `closed`) and cache TTL
  (at least 1 s for verify webhooks, so authentication answers from cache), speaks
  `basera.dev/v1`, and answers in another version count as failures.
- **Placement.** The tenant's pools filter first, always; then the label selector
  (`spec.placement.selector`, or the class's); then `spread` (power of two choices, the default)
  or `pack` (fullest chunk that fits first, so the rest can be scaled away).
- **Schema.** AgentSpec and AgentClassSpec gain `placement`; AgentClassSpec gains `wakeOnCall`,
  which chunks refused before (ADR-038 documented it, but a real chunk rejected the class).
- **Not yet.** gRPC adapters (the opt-in placement scorer and out-of-process snapshot stores),
  cluster quotas on CPU and memory.

## ADR-042 Pool sizing: headroom, scalers and capacity metrics (2026-11-30)
- **Decision.** Implements RFC-0004 seam 9 without a Kubernetes operator in Basera: a pool's
  sizing (`minChunks`, `maxChunks`, `headroom` and a scaler) lives in the cluster store, set by
  platform admins (`--pool-scale`, `PUT /cluster/v1/pools/<id>/scaling`, Helm), never by chunks.
- **Controller.** The leader keeps `headroom` empty chunks per scaled pool between min and max.
  It removes only chunks with no agent rows: each is first drained under the chunk's row lock,
  checking for agents only once the lock is held (placement needs an active chunk, so a racing
  placement either lands first and stops the drain, or fails over to another chunk). A scale
  that fails undrains its chunks at once; a drain the scaler accepted but didn't carry out is
  undone after 5 minutes. `headroom` must be at least 1 unless `max = min`, since headroom is
  what grows a pool.
- **Scalers.** Kubernetes: reads the chunk Deployment's live replica count, marks the drained
  pods `controller.kubernetes.io/pod-deletion-cost: -1000`, then sets the count up or down by
  the change, so pods the store doesn't count (starting, lost but running) are never taken as
  spare; a pod it can't mark stops the scale. The ReplicaSet still removes unready pods before
  marked ones, so chunks get a 5 s readiness timeout. The service account token is read on every
  call (it rotates); without one the router runs, minus this scaler. The router's
  ServiceAccount gets a Role in each scaled pool's namespace for that Deployment and its pods.
  Webhook: a `ScaleRequest` (`pool`, `replicas`, `add`, `remove`), signed with
  `--scale-webhook-secret-file`.
- **Flags.** `--pool-scale` rows follow the flags: a flag removed stops resizing its pool; rows
  set through the API are left alone. Turning scaling on in Helm keeps the running replica count.
- **Metrics instead.** `--metrics-listen` exports per-pool `basera_cluster_chunks`,
  `basera_cluster_empty_chunks` and `basera_cluster_free_{cpu_millis,memory_bytes}`, so an HPA or
  KEDA can scale pools when the controller doesn't. They name pools (a dedicated pool carries its
  tenant's name), so Helm serves them on their own Service, not the API's.
- **Not yet.** Draining chunks that still hold idle agents (since done: ADR-043), and a
  `ChunkPool` custom resource.

## ADR-043 Scaled pools pack, release sleeping agents, and wait briefly for room (2026-11-30)
- **Pack by default where pools scale.** `[placement] strategy` is optional. Unset, a pool with
  a scaling row packs (fullest chunk that fits first) and any other pool spreads. With `spread`,
  each new empty headroom chunk is the least loaded and takes the next agent, so the controller
  adds another: at a steady pace a simulated 50 agents ended on the pool's max of 12 chunks with
  `spread` and on 7 with `pack`. An explicit setting still wins; pools with different strategies
  are tried in the tenant's pool order.
- **Scale-down releases sleeping agents.** A chunk whose every agent is Suspended with a current
  snapshot counts as spare, after the truly empty chunks (fewest agents first). Removing it
  unlinks those agents (no chunk, epoch + 1) in the drain's transaction, so each wakes from its
  snapshot on any chunk with room at its next call. "Current" is a new `snapshot_current` flag:
  set when a snapshot is recorded, cleared by a trigger whenever the agent enters Starting,
  Running or Paused, so a snapshot from before the agent last ran never counts (uploads start
  after the suspend, and the router may record `Suspended` before or after them). The drain
  locks the chunk, then the agent rows with `SKIP LOCKED`: a resume locks its agent first, so a
  busy row means a wake is under way and the drain backs off rather than deadlock. Without a
  snapshot store nothing is released. Running and frozen agents still keep their chunk.
- **Placements wait for room.** When no chunk has room but a candidate pool is scaled and below
  its max, a create or a wake retries placement every 250 ms for up to `--capacity-wait`
  (default 20 s, 0 off; Helm `cluster.router.capacityWait`) before answering 507. Waiting
  placements share one reread of the chunks per step; no lock is held while waiting, and a
  caller that hangs up ends its wait.

## ADR-044 Snapshots for a single daemon, and a janitor (2026-11-30)
- **One snapshot object per agent.** With `[snapshots]` set (`local` directory or `s3`), a single
  daemon packs a suspended agent's workspace, and its gVisor checkpoint when there is one, in the
  cluster's tar format and writes it to `tenants/<tenant>/<uid>/0-0.tar` in the store. Each
  suspend overwrites that one object (a local store renames into place, S3 replaces whole
  objects), so the store only ever holds the latest and there is nothing superseded to delete.
  The uid in the key means a recreated agent with the same name never sees the old one's files.
- **Uploads never hold up a call.** They run after the suspend, one per agent at a time; a queued
  older one is skipped when a newer suspend exists. A pack taken while the agent started again is
  dropped (its next suspend saves again), because files changing under the packer can tear it.
  Failures retry with backoff and are journalled (`snapshot_saved`, `snapshot_failed`).
- **Restore only when the files are gone.** Starting a Suspended agent whose workspace is missing
  while its record survives (a state directory moved with only `basera.db`, a backup without the
  workspaces) fetches its snapshot first. No
  snapshot in the store starts it fresh and journals `snapshot_missing`; a snapshot that exists
  but can't be read fails the start with 503 rather than run the agent empty and later overwrite
  the only good copy.
- **Each snapshot carries its agent's record.** The tar's first part, `basera/manifest.json`,
  holds the Agent object (uid, spec, labels), its AgentClass and its tenant's `Policy/default` as
  they were at the suspend. A daemon that lost `basera.db` recreates agents from them with an
  explicit `basera snapshots restore [--all | AGENT...] [--dry-run]`, never on its own: the
  operator decides when the store is the truth. Agents come back as Suspended with their uid, so
  each wakes from its own snapshot on its next call (memory too on gVisor). An agent, class or
  policy that already exists is never overwritten; restore skips it and says so. Snapshots saved
  before records were kept are reported and skipped.
- **Env values are sealed in records (2026-12-01).** A record (of a suspend snapshot or a named
  one) keeps the agent's env names; the
  values go only into `env_sealed`, encrypted with AES-256-GCM under `[snapshots]
  secret_key_file` (32 bytes, raw or base64) and bound to the agent's tenant and uid, so a value
  can't be moved into another agent's record. Without a key the values are not stored at all.
  Restore puts them back when the daemon has the same key; otherwise the agent still comes back,
  without them, and the report says "env values not stored; re-apply them" (or why they couldn't
  be decrypted). `RegistryCredential`s are not part of records, so a tenant re-creates them.
- **A snapshot wins over a disk image left behind (2026-12-01).** When a workspace is restored
  from its snapshot, a disk image that outlived it is discarded and a fresh one at
  `spec.resources.disk` is made, with the restored files moved in.
- **Deleting an agent deletes its snapshot.** An upload that finishes after the delete removes its
  object again; anything left is the janitor's to prune.
- **The janitor reclaims disk every `interval` (default 10 min).** It removes workspaces,
  checkpoints, image overlays, disk images (unmounted first, with any move into one a crash
  interrupted) and egress sockets of agents that no longer exist; checkpoints a running agent no
  longer needs (restore removes its own, so these are leftovers); and least
  recently used images beyond `image_cache_max` (default 10 GiB), never one an agent or class
  names or prefetch lists. With `prune_snapshots` it deletes store snapshots whose agent is gone (local and S3
  stores list theirs; S3 with ListObjectsV2, page by page). Every removal re-reads the agents and checks the live table first, and
  `grace` (10 min) spares images just used and checkpoints a suspend may be writing. `dry_run`
  logs and removes nothing.
- **Not yet:** lifecycle webhooks (`pre-start`, `post-checkpoint`, `pre-restore`). Restore reads a
  whole snapshot to find its record; a record object of its own would save the download if
  stores grow large. The Helm chart's single mode keeps the database and workspaces on one
  volume, so it doesn't offer `[snapshots]`.

## ADR-045 Exec, attach and file transfer for running agents; platform protocols are adapters (2026-12-01)
Tools are request/response. Some work isn't: output as it arrives, an interactive terminal, a
large file moved as a plain body and resumed after a drop. Platforms built on sandboxes also
bring their own SDKs, each with its own REST surface, terminal protocol and upload scheme.
- **Decision.** Basera's core offers a few generic calls, in the spirit of `kubectl exec`,
  `attach` and `cp`, on the resource API (`/apis/basera.dev/v1alpha1/agents/{name}/...`) with
  normal API auth: `POST exec` (an NDJSON stream), `GET attach` (a terminal over a WebSocket),
  `POST processes/logs` (with `follow`), and `GET`/`HEAD`/`PUT files/raw?path=` (bytes, with
  `Range` and `Content-Range`). Everything else, file operations included, stays a tool. A
  platform's own protocol lives in an adapter outside Basera that maps its API onto these
  (GUIDE.md, "Protocol adapters"; `examples/protocol-adapter/`).
- **Why not mirror an SDK.** One platform's REST surface in the core would be a second API for
  every operation the tools already have, versioned to someone else's release cycle, and every
  other platform would want theirs. Small general calls compose: an SDK's file write is
  `fs_write` or a raw `PUT`, its command run is `exec`, its terminal is `attach`. The adapter owns its users,
  its auth and its quirks; Basera owns isolation, policy and the journal.
- **Routers.** They forward the four paths like tool calls, waking a suspended agent first,
  stream bodies unbuffered, and splice the WebSocket upgrade to the agent's chunk over a raw
  HTTP/1.1 upgrade. A `HEAD` keeps its `Content-Length`. The gateway listener serves only the
  tool protocol (`/v1/tools/call`, `/v1/tools/list`): these calls need a token on the resource API.
- **Streamed answers are NDJSON**, one object per line, bytes base64: `{"stdout"}`, `{"stderr"}`, then
  `{"exit"}` or `{"error"}`. An error before the stream starts (unknown agent, bad input) is an
  ordinary JSON error. A client that hangs up kills its exec unless it asked to `detach`.
- **Documented for users.** GUIDE.md, "Working with a running agent", covers each call from the
  CLI and curl, the exact protocol, and protocol adapters, with runnable examples
  (`examples/terminal/`, `examples/protocol-adapter/`).
- **Ranged files instead of an upload protocol.** `GET` honours one `Range` (206, or 416 past the
  end). `PUT` with `Content-Range: bytes START-END/TOTAL` writes at START, which may not pass the
  file's end (409 otherwise); a range from 0 starts the file afresh and the one ending at TOTAL
  ends it. `HEAD` answers the size and `Last-Modified`, so a client resumes from the size after a
  drop. Nothing is kept beside the file, so there is no upload state to expire, and what arrived
  survives a suspend because it is the file; the cost is that a partial file is visible at its
  path until the last piece (an adapter that minds uploads to a temporary name and moves it). A
  plain `PUT` takes up to 4 GiB, refused up front when `Content-Length` says more; bigger files go
  in pieces.
- **Terminals.** A `tty` option on `Spawn` and a `Resize` message. On Light the daemon opens the
  pty on the host and passes the slave as the command's stdio; pid 1 makes it the controlling
  terminal of a new session and reports an exec failure before replying, so a missing program
  never opens a session. On gVisor pid 1 opens the pty in the sandbox's devpts and frames it like
  any output. Light mounts no devpts, so `ttyname(3)` finds no path for the terminal while
  `isatty` and job control work. Sessions survive a dropped client for five minutes (thirty when
  `persistent`) and replay their last 256 KiB; a reattach takes the session over from a client
  whose connection still looks open; an open terminal is activity, so the agent isn't parked
  under it. With no program named, a terminal runs bash where the image has it, else sh.
- **Not built:** a change watch (an adapter can poll `fs_list`), and
  a version report beside `RuntimeClass` capabilities, which already say what a runtime can do.

## ADR-046 Agent env, private registries, disk sizes and live resize (2026-12-01)
- **`spec.env`.** `[{name, value}]` on the Agent, after the class's `env` and before the egress
  gateway's proxy variables, so an agent overrides its class but can't unset the gateway's. Names
  must be POSIX and appear once. Applied at every start and restore, and to new commands as soon
  as the spec changes (a running process keeps the environment it started with).
- **Secrets stay in the object.** Env values and a `RegistryCredential`'s password are dropped
  from journal entries (and so from watches) and from reads by anyone but a platform admin. A
  write that leaves a value out keeps the stored one, so a read-modify-write (`basera suspend`)
  can't erase it; a new variable without a value is refused. Routers do the same on their agent
  rows and shared objects, which is what a chunk receives on a move. Values are stored in plain
  text in the daemon's SQLite store and the cluster's Postgres: protect those as secrets. A single
  daemon's snapshot records seal them under `[snapshots] secret_key_file`, or leave them out
  (ADR-044).
- **Private registries.** `[images] credentials_file` (a Docker `config.json`) holds the
  platform's credentials per registry; a tenant's `RegistryCredential` (`registry`, `username`,
  `password`) named by `spec.imagePullSecret` overrides it for that image, and must be for the
  image's registry. The allowlist still decides first (403 `registry_not_allowed`); a failed pull
  is 502 `image_pull_failed`. Pulls with credentials use their own registry client, so a cached
  token can't serve another caller, and a reference pulled with credentials is served from the
  node's cache only after the caller's credentials fetch the same manifest digest.
- **Credentials in a cluster.** A `RegistryCredential` is a tenant-scoped shared object: routers
  store it and push it only to chunks whose pools hold that tenant, so a chunk carries the
  credentials of the tenants it serves and nothing else (a dedicated pool, those of one tenant).
  Chosen over short-lived pull tokens, which no registry protocol makes portable. A pool's Helm
  release can mount its own platform credentials (`images.credentialsSecretName`).
- **`spec.resources.disk`.** The workspace becomes a sparse ext4 image of that size,
  loop-mounted (`nosuid,nodev`), so writes past it fail with ENOSPC on either runtime; existing
  files move in on first use. Mounting needs root with `CAP_SYS_ADMIN` and e2fsprogs (gVisor
  hosts, privileged pods, Light with `light.allow_root`); elsewhere an agent asking for a disk is
  refused (422 `disk_unsupported`) rather than run unbounded. A disk grows in place
  (`resize2fs` online); a shrink is refused. Disks aren't part of a chunk's capacity yet.
- **Live resize.** Changing `spec.resources` of a running agent applies CPU live on both
  runtimes (the sandbox's cgroup) and memory live on Light; under gVisor the Sentry fixes the
  memory it shows the workload at boot, so memory waits for the next start. A node reserves the
  new size first and refuses (keeping the old) when it lacks room. `status.resources` on reads
  of a running agent shows `applied` and the `pending` fields.
- **Resize in a cluster.** The router takes the difference on the agent's chunk in one
  transaction. When the chunk lacks room and a snapshot store is configured, the agent is
  suspended there, given its new size and woken from the snapshot that suspend took on a chunk
  with room; without one the resize is 507 and nothing changes. If the snapshot isn't stored
  within 60 s the agent stays suspended with its new size (202) and wakes on the next call.

## ADR-048 Preview ports: an agent's servers by slug or path (2026-12-01)
Agents run dev servers, notebooks and previews; callers outside need to reach them without
opening the sandbox's network.
- **One model: `spec.ports`.** An agent lists its shared ports as `[{port, slug?, public?}]`.
  There is no separate write API: `basera ports` edits the spec, and a manifest can carry ports.
  They travel with the agent through suspends, restores and moves. Reads show them in
  `status.ports` and `GET .../ports`, with a URL where the node has a preview domain. A slug is a
  DNS label, unique per daemon or cluster; omitted, the write fills in `<name>-<port>-<hash>` of
  tenant, agent and port, which every node derives alike. At most 32 ports; the in-sandbox egress
  proxy's port is refused.
- **Uniqueness by the store.** SQLite keeps a `ports` table by slug in the agent's write
  transaction; Postgres keeps one from `agents.spec` by trigger, so every path that writes a spec
  (create, update, wake, move) claims its slugs and a taken slug fails the write (409). A router
  checks a manifest's slugs before its chunk hears of them.
- **Inbound without a network.** Light keeps its private network namespace and gVisor its
  `--network=none`. Each agent gets a ports socket next to the egress socket (Light: bind-mounted
  at `/run/basera/ports.sock`; gVisor: in the run directory, a host UDS). For each request the
  daemon sends pid 1 `Connect{id, port}`; pid 1 forks a child that connects to
  `127.0.0.1:port` inside, dials the ports socket back and writes `{"id"}` (or `{"id","error"}`)
  before splicing bytes. Forking keeps pid 1 single-threaded; the child closes every descriptor
  it inherited (a held stdin pipe would keep a command from seeing end of input) and dies with
  pid 1. One connection per request, no pool: a whole GET to `python3 -m http.server` through
  the socket measured p50 0.8 ms on Light (privileged container) and 3.9 ms on gVisor (CI
  runner). A gVisor sandbox restored from a checkpoint taken before ports has a pid 1 that can't read `Connect`, so its ports answer 501 until it restarts.
- **Proxy.** Daemons serve `Host: <slug>.<preview.domain>` on their API listeners and
  `.../agents/{name}/ports/{port}/proxy/...` on the API. Routers serve slug hosts on their API
  listener and route them as agent calls to the proxy path, so waking, stale-route
  repair and WebSocket splicing are the existing ones. HTTP/1.1 to the agent, bodies and upgrades
  streamed unbuffered; `Host` becomes `localhost:<port>` (dev servers check it), with the caller's
  in `X-Forwarded-Host`. Paths that climb with `..` (also encoded) are refused before forwarding,
  since the HTTP client would resolve them into another agent route.
- **Errors.** 404 for an unknown slug, an unexposed port, or another tenant's slug; 502
  `port_closed` when nothing listens; 503 while the agent's chunk is unavailable or it is waking
  elsewhere. A request to a suspended agent wakes it.
- **Auth.** A slug needs a token of the agent's tenant unless the port is `public`. Basera tokens
  (`Bearer bsr_...`) and `X-Basera-*` headers never reach the agent, public port or not; a public
  port gets the caller's other `Authorization` (through routers as `X-Forwarded-Authorization`).
- **Platform edges.** The gateway listener stays tool calls only. An edge that logs its users in
  itself calls the API path with a Basera token for the tenant, or follows the route feed and
  sends slug hosts straight to chunks, checking users itself for ports that aren't public.
- **Route feed.** Each route lists the agent's ports with the chunk path to send them to; a
  change of ports on a running agent is a `ports` lifecycle event, so the feed upserts it.
- **Journal.** `port_exposed` and `port_revoked` always; `port_opened` and `port_closed` per
  connection, queued without waiting for the disk and following `journal_sync`.
- **Not built:** HTTP/2 to the agent, raw TCP ports (only HTTP and WebSocket), per-port rate
  limits, and a cache of slug lookups at routers (one indexed query per request).
## ADR-047 Activity and usage, an audit trail in standard formats, a process trace (2026-12-01)
- **Why.** A platform pausing idle agents, billing by use or keeping its own audit record had to
  infer all three from tool results. Basera already sees them: it serves every call, owns the
  cgroups and the egress gateway, and journals every action.
- **Activity and usage.** Each daemon samples running agents every `[metrics] sample_interval`
  (10 s, at most 15 s): CPU and memory from the agent's cgroup (Light, gVisor with `cgroups`) or
  `runsc events --stats`, bytes from counters in the egress gateway's copy loop. Activity is the
  last call, a running supervised process or an open session (an in-flight stream or terminal
  counts at each sample, not only when it began); `AgentManager::touch` lets other code add to it.
  Totals fold into the agent when its sandbox stops, so CPU and network survive suspend and
  restart on that node; samples carry a per-sandbox id so a late read of a stopped sandbox never
  counts twice. `GET .../agents/{name}/stats`, the gateway's `GET /v1/stats` and `basera status`
  read on the spot and never start an agent; routers relay to the agent's chunk.
- **Cardinality.** `basera_agent_*` are the only series labelled by tenant and agent: on by
  default (a platform wants them), capped at `agent_series_max` agents (1000, so 5,000 series),
  with drops counted, and `agent_series = false` removes them. A tenant reading `/metrics` with
  its token sees only its own agents' series. While an agent is suspended its usage series are
  removed and `last_activity` stays.
- **The audit trail is CloudEvents 1.0.** Every journal entry, read or delivered, is a structured
  JSON CloudEvent: `id` = `uid:seq`, `source` = `basera://<daemon or cluster>/<tenant>/<agent>`,
  `type` = `dev.basera.agent.<kind>`, `subject` = the agent, `data` = `{agent, uid, tenant, seq,
  principal, detail}`; batches are a JSON array (`application/cloudevents-batch+json`). Router
  lifecycle webhooks use the same envelope (ADR-040's body changes; its pull stream does not).
  A standard envelope lets SIEMs and event buses take the trail without a Basera-specific parser.
- **Idempotency key.** `uid` is the agent's uid where the entry was written and `seq` its gapless
  local number. A move recreates the agent on another chunk with a new uid and `seq` from 1, so
  the cluster uid can't be the key; it rides along as `data.cluster_uid` for joining with
  lifecycle events. A per-placement key also means a chunk can't pre-empt another chunk's entries
  by shipping its next `seq` first.
- **Delivery.** One pump reads the journal past a cursor file and moves it only when a sink
  accepts, so every sink gets entries at least once and in order across restarts. Daemon sinks
  (`[audit] sinks`) are a signed webhook, a JSON-lines file (synced after each batch) and stdout;
  the journal itself is always the first sink. A chunk ships the same pages to its router;
  routers keep them in a Postgres `journal` table with `unique (uid, seq)` and deliver them with
  ADR-040's settled frontier and per-sink cursors. What a router acknowledged survives the chunk;
  what a chunk had not yet shipped when it died is lost with it. OpenTelemetry logs are next: the
  daemon's OTel setup exports traces only today.
- **Standard Webhooks for every outgoing webhook.** Lifecycle events, the audit trail and scale
  requests carry `webhook-id`, `webhook-timestamp` and `webhook-signature: v1,<base64 HMAC-SHA256
  of "id.timestamp.body">`. Unlike the old `X-Basera-Signature` (removed) it carries a timestamp,
  so receivers can refuse replays, and every language has a verifier. The key is the secret's
  bytes, or the base64-decoded part of a `whsec_` secret as the spec says, so existing secret files
  keep working. A batch's `webhook-id` is derived from its first and last entry, so a retry of the
  same batch repeats it.
- **Who acted.** A principal is `{id, kind, extra}`. `extra` comes from the sign-in: OIDC
  `audit_claims`, a verify webhook's `response.extra`, a Basera token's labels, or the JSON form
  of `X-Basera-Principal`, which only platform admins and gateways may send. It is capped at 16
  entries (keys 64, values 256 characters): authenticator values past the caps are cut, a header
  past them is refused. Journals store the principal as its id when there is nothing else, or as
  ASCII-escaped JSON, so the existing column and the router-to-chunk header carry it unchanged.
- **gVisor trace: next.** runsc can report programs, exits and connects to a remote sink
  (seccheck). A first version connected but delivered no events in CI, so it is left for a
  change of its own, tested against a real runsc before it ships.
- **Light.** `[light] trace = true` reports what pid 1 starts and its exits, read off the control
  socket it already speaks. Programs those start, and connects, would need ptrace or eBPF: a
  non-goal for a tier whose point is running without privileges.
## ADR-049 Named snapshots, rollback and fork (2026-12-01)
- **Decision.** Implements M9's named snapshots and fork from a snapshot: `POST
  agents/<name>/snapshots {name}` answers `{snapshot, size, memory, created_at}`, `GET` lists
  them oldest first, `DELETE .../snapshots/<snapshot>` removes one, `POST agents/<name>/rollback
  {snapshot}` restores one in place, and an Agent created with `spec.from: {agent, snapshot}`
  starts from one under a new uid. `from` without a snapshot forks the source as it is now,
  through a snapshot named `fork-<new agent>` that is deleted once the fork has it; it skips
  `spec.snapshots.keep`, and the fork runs to its end even if the caller hangs up, so it is
  always deleted. `from` is
  read only when the agent is created. CLI: `basera snapshot`,
  `basera snapshots ls|rm`, `basera rollback`, `basera fork`.
- **Storage.** Named snapshots are tars in the cluster's format (record, workspace, checkpoint) in
  the snapshot store under `named/<tenant>/<agent uid>/<snapshot>.tar`, apart from suspend
  snapshots, so no suspend overwrites one and a recreated agent with the same name never sees
  them. They stay until deleted or until `spec.snapshots.keep` newer ones exist. A single daemon
  keeps each one's size and age as an object of an internal kind (`AgentSnapshot`) that no API
  serves, so listing never reads the store; a router keeps them in Postgres (`named_snapshots`).
  Without a store every call answers 501 `snapshots_unavailable`.
- **Taking one.** One snapshot or rollback per agent at a time (409 `snapshot_in_progress`), and
  names are unique per agent (409 `snapshot_exists`). The agent's start gate is held while its
  files are read. A running Light agent is frozen while it is packed (read as it runs where the
  runtime can't freeze). gVisor can't checkpoint without stopping the sandbox, so a running
  gVisor agent is checkpointed, packed with its files while stopped, so files and memory match,
  and restored in place under the same worker id; it pauses for the checkpoint, the packing and
  the restore. Each in-place restore bumps a sandbox generation, so the watcher of the stopped
  sandbox doesn't record a death, and a suspend or delete arriving meanwhile waits for the restore
  (both take the agent's park lock), so no sandbox outlives its agent. A suspend also holds the
  agent's start gate, so a call arriving mid-suspend waits and then resumes from what it kept. That wait runs in its own
  task, so other agents' events and the idle reaper never wait on it; the reaper skips an agent
  whose park lock is held. A start that waited on the gate reads the agent again, so it never
  starts a deleted agent or misses a checkpoint a fork or rollback just installed. A restore that fails leaves
  the agent Suspended with that checkpoint, as a suspend would, and saves its durable copy. A suspended agent is packed as it lies, memory included when it
  has a checkpoint. A full disk is 507 `insufficient_storage`.
- **Rollback.** A running agent is stopped (background processes end, as on a suspend), the
  snapshot's workspace and checkpoint replace its own, and it is started again from them, so its
  memory comes back on gVisor; a stopped agent stays stopped and its durable copy is saved again.
  A snapshot that can't be unpacked changes nothing on a stopped agent. The agent keeps its
  name, uid and journal, which records `rolled_back`.
- **Fork.** The snapshot is fetched before the agent exists, so a missing one creates nothing.
  The new agent begins Suspended with the snapshot installed under its uid (journal: `forked`),
  holding its start gate while it is installed, so its first call is a resume: restore from the checkpoint on gVisor, a fresh sandbox over the
  files on Light. On gVisor this restores a checkpoint under another container id and other host
  paths; a restore that fails starts the fork fresh over its files.
- **Cluster mode.** Routers do the bookkeeping and chunks the work, through presigned URLs. A
  router wakes the agent if the cluster suspended it (one its owner suspended and scale-down
  released is refused, 409 `agent_suspended`, rather than woken running), claims the name in
  Postgres at the uid and epoch it routes by, presigns a PUT for exactly that key and asks the
  agent's chunk to capture and upload (`POST /cluster/v1/agents/<name>/snapshots`). The snapshot
  is recorded only if the agent is still at that uid and epoch; otherwise its claim and object
  are removed (409 `fenced`). Once claimed, the work finishes even if the caller hangs up. Each
  claim carries a random token: only that token records or releases it, so a router that outlived
  its claim never finishes or drops the claim that replaced it, nor deletes that claim's object.
  A claim older than the upload URL's lifetime plus a minute (16 minutes) is a dead router's,
  and is dropped with its object.
  Rollback hands the chunk a presigned GET (`/cluster/v1/agents/<name>/rollback`). A fork is
  placed like a new agent on any chunk with room, created asleep, restored from a presigned GET
  (the existing restore call, with `forked_from` for its journal) and then given the caller's
  state. Chunks ignore `spec.from`; moves carry it along harmlessly. Like any new agent, a fork
  has no suspend snapshot until it first suspends, so a chunk lost before then leaves it Failed
  (fork it again).
- **Deleting.** Deleting an agent forgets its snapshots' records at once. A single daemon leaves
  their objects to the janitor, which prunes `named/` like suspend snapshots when
  `prune_snapshots` is set; a cluster, which has no janitor, deletes them with the agent.
- **Not yet.** Forking at a journal position (needs replay, M10), journal blobs and their
  retention. After `basera snapshots restore` rebuilds a lost database, named snapshots stay in
  the store but are not listed again. Snapshot writes have no tenant quota.

## ADR-050 Sandboxes never see the daemon's own files (2026-12-01)
- **Why.** Agents without an image see the host's `/usr`, `/bin`, `/lib*` and `/etc` read-only,
  mounted recursively. In a chunk pod `/etc` holds Basera's own Secrets (`/etc/basera/pool`,
  `tls`, `registries`, and on a single daemon `admin`), mounted by Kubernetes readable by every
  uid, so an agent could read them; on a shared pool that is another tenant's way to the pool
  secret and registry logins. Reproduced on real gVisor and Light before the fix.
- **Decision.** The daemon hides `/etc/basera` and every file its config reads secrets from
  (`[api] tls_cert`, `tls_key`, `admin_token_file`, `[cluster] secret_file`, `[snapshots]
  s3_credentials_file`, `secret_key_file`, `[images] credentials_file`, audit webhook
  `secret_file`) and a local
  audit file. Each runtime covers a hidden path wherever a bound host directory would show it:
  an empty read-only tmpfs over a directory, an empty read-only file (gVisor) or `/dev/null`
  (Light) over a file. Paths outside every bind need nothing. gVisor settles which hidden paths
  exist when the daemon starts, so a checkpoint and its restore always have the same mounts. Images bring their own `/etc`, so
  image agents never saw these.
- **Helm.** Secret volumes are mounted `0440`: root and the pod's `fsGroup` (the daemon) only.
  On gVisor, agents run as uid 1000 and can't read them even if a path were missed.
- **Not covered.** A config file given with `--config` outside `/etc/basera`, and secrets an
  operator places under a bound directory without naming them in the config. Agents that will
  get root inside the sandbox (for installs) build on this; their root comes from an image or a
  base root rather than the host's `/etc`.

## ADR-051 Root agents that keep what they install (2026-12-01)
- **Why.** Agents need tools the sandbox lacks. They ran as uid 1000 on a read-only root, and the
  writable root that images had was runsc's own overlay (`--overlay2=root:...`), which lives in the
  sandbox's memory: a checkpoint carried it, but a stop, a move without memory or a fork did not.
- **Decision.** `root: true` on an agent or class (gVisor; Light refuses it, sharing the host
  kernel). The daemon mounts an overlayfs on the node, lower the image (or `[agents]
  root_image`, by default the official image of the release), upper and work under
  `overlays/<tenant>/<uid>/`, and gives it to runsc as `/` with `--overlay2=none`, so writes go
  through the gofer to plain files. Commands run as uid 0 with a container root's default
  capabilities; the sandbox still mounts no node directory but the workspace and its run
  directory. The overlay is unmounted before the agent's bundle is removed.
- **Snapshots.** The upper layer is a snapshot part (`upper/`) in suspend snapshots, named
  snapshots and cluster uploads, so installs follow the agent to any chunk, into forks and back
  on rollback. The tar keeps owners, and stores the layer's deletions and opaque directories as
  OCI layers do (`.wh.<name>`, `.wh..wh..opq`), so it stays plain files, directories and links;
  unpacking turns them back into overlay whiteouts and the opaque attribute. Verified on real runsc:
  a checkpoint restored over the overlay keeps memory and files, also at a new path after a move.
- **Egress presets.** `{preset: NAME}` in `policy.net` stands for a set of hosts and ports: the
  package registries, `internet` (any host on 80 and 443), and the operator's own under
  `[policy.presets]`, which can't replace a built-in name. It intersects like the hosts would;
  the gateway's refusal of private, loopback and link-local addresses still applies.
- **Not covered.** Light agents keep installs in `/workspace` only.
- **Root disks (2026-12-05).** The upper layer lives on an ext4 image of its own, loop-mounted
  `nosuid,nodev` on the agent's overlay directory, `resources.rootDisk` or `[agents] root_disk`
  (10Gi; `0` for none) in size, so an agent can't fill the node's disk or inodes and nothing it
  writes is a setuid binary or device on the node. Not `noexec`: gVisor maps installed binaries
  from those files. A layer from before, or restored from a snapshot, is moved onto a fresh
  image at the next start, keeping its whiteouts and opaque directories; that image is made big
  enough for it. The image never shrinks, so lowering the default can't stop an agent starting. The image also gives
  overlayfs a real upper filesystem where the state directory itself is an overlay.


## ADR-052 Group commit for resource writes (2026-12-02)
Resource and token writes committed with `synchronous=FULL`, one fsync each, one writer at a time.
In a burst, a chunk's writes queued behind each other's fsyncs: a create, then each claimed agent's
phase changes, about 50 commits per chunk for 100 creates over 4 chunks. With 3 to 6 ms per fsync
on local disks (more on network disks), that alone was 150 to 300 ms of a create's tail.

On Linux the writer now commits with `synchronous=NORMAL` and, after releasing the connection,
waits for an fsync of the write-ahead log that covers its commit. One writer runs the fsync at a
time; writers that commit while it runs share the next one. A write is still on disk before it is
acknowledged, so RFC-0001 N7 holds, and store events are sent only after that. SQLite itself syncs
around checkpoints in this mode. macOS keeps FULL with `fullfsync` (ADR-014), since `fsync` there
doesn't reach the media. Measured in a test: 320 concurrent commits from 16 threads share a fraction
of the fsyncs; without sharing they took one each.

## ADR-053 Checkpoints across runsc upgrades and nodes (2026-12-03)
A gVisor memory checkpoint restores only under the `runsc` that wrote it, with the same OCI spec,
on a host that has every CPU feature it used. Each was a way to lose a suspended agent's memory
without saying why: an image rebuild pulled the latest `runsc`, a container runtime upgrade changed
the spec's version, a resume landed on another node.

- **Pinned runsc.** The image and the install script pin a gVisor release (`GVISOR_RELEASE`), so a
  rebuild changes nothing; a new one is a release note.
- **A fixed spec version.** `config.json` carries Basera's own `ociVersion`, not the host's.
- **Stamps.** Each checkpoint holds `runtime.json`: the `runsc` version line and the spec version.
  A restore that can't work is refused with the reason before `runsc` runs.
- **The previous runsc kept.** A release that changes `runsc` keeps the one before
  (`GVISOR_PREVIOUS`, under `/usr/local/lib/basera/runsc/<release>/`, or `[gvisor] runsc_previous`).
  A checkpoint restores with the `runsc` that wrote it, and its sandbox stays on it until it next
  starts without a checkpoint. One release back: an agent suspended across two such upgrades loses
  its memory.
- **A CPU baseline.** `[gvisor] cpu_features` (x86_64) limits sandboxes to features every node
  has, so a checkpoint restores on any of them. runsc's restore check ignores gVisor's internal
  annotations, so turning it on doesn't break checkpoints taken without it.
- **Otherwise** the agent starts over its files, journalled as `restore_failed` and counted in
  `basera_restore_fallbacks_total`.

Not chosen: converting checkpoints between versions (gVisor's format is neither stable nor
documented), and relaxing runsc's restore validation, which would hide real incompatibilities.

- **Pod restarts (2026-12-05).** A file the daemon hides inside a hidden directory (a token
  under `/etc/basera`) got a mount of its own, and Kubernetes serves Secrets from a timestamped
  directory that changes with every pod. runsc then saw different mounts and refused every
  restore after a restart, so suspended agents came back from their files. Files under a hidden
  directory now get no mount of their own. `scripts/k8s-upgrade.sh` (CI job `upgrade`) upgrades
  from the previous release and restarts the pod with a suspended agent, checking files and
  memory; checkpoints written by 0.3.18 or earlier still come back from their files once.
- **What a restored process runs from (2026-12-14).** gVisor reads a restored process's code
  from its files again, so a checkpoint restores only while those files are unchanged. The
  daemon copied its own `basera-exec` into the run directory before every restore, so under any
  other build pid 1 crashed ("the sandbox did not connect"), and an image rebuilt with newer
  Debian packages crashed restored programs (a newer libc killed the interpreter). The CI job,
  whose image is built from source, failed both ways on every run, unseen: `script | tee` hid
  the exit status.
  - Each checkpoint keeps its `basera-exec`, its release and SHA-256 in the stamp, and restores
    with it; one from before uses the binary its run directory still holds, which started it.
    `[gvisor] min_exec_version` retires older ones: they come back from their files.
  - The bundle directory, which no sandbox reaches, holds pid 1's binary. The run directory,
    which a root agent can write links into, is emptied and rewritten at every start, and pid 1
    is copied following no link, as a new file of mode 0755 and at most 64 MiB.
  - The image pins its base by digest and its packages to a Debian snapshot date, as it pins
    runsc (`basera doctor` shows it as `sandbox-root`). The stamp records what the sandbox ran
    from: that pin for an agent without an image or on a Basera image, else the image's digest.
    A restore over other files, after a new pin or a moved tag, is refused with the reason and
    the agent comes back from its files, instead of its processes crashing. Keeping the previous
    release's files to restore over, as with runsc, is left for later: they are most of the
    image.
  - CI steps run in bash, with `pipefail`; the upgrade job also checks processes, and a running
    agent checkpointed as the pod stops.

## ADR-054 Any public registry (2026-12-05)

Operators asked to let agents bring images from any registry without listing each one. A plain
wildcard would let an image reference reach the host's network: `169.254.169.254/x`, a service
on loopback, or a public name that resolves, or redirects, to a private address.

- **`*` in `[images] registries`.** A listed registry is reached as before. One admitted only by
  `*` is refused with `registry_not_allowed` if its name resolves to any internal address. The
  check runs when a pull needs the registry, so an image already cached still starts offline.
- **Every connection checked.** Its pulls go through a CONNECT proxy inside the daemon, on
  loopback with a per-process secret. The proxy resolves each target, refuses it unless every
  address is public, and connects to the addresses it checked. That covers blob redirects to
  other hosts and a DNS answer that changes after the first check. Plain HTTP is refused, so a
  redirect to `http://` can't go around it.
- **Internal** means loopback, private, link-local, shared (100.64/10), reserved, multicast and
  documentation ranges, and the same inside IPv4-mapped, NAT64 and 6to4 IPv6 addresses.

Not chosen: a custom DNS resolver in the registry client (the client library has no hook for
one), and checking only the first lookup, which redirects and rebinding defeat.

## ADR-055 Encrypted snapshots (2026-12-05)

RFC-0008 has the problem and the format. With `[snapshots] secret_key_file`, every snapshot a
daemon or chunk writes (suspend copies, named snapshots, cluster uploads, gVisor memory included)
is AES-256-GCM in 64 KiB segments under a fresh data key, which the file's key wraps.

- **Bound to the agent, not the path.** The data key and every segment are bound to
  `<tenant>/<uid>`, as sealed env values are: on a chunk the cluster uid, the same on every chunk
  an agent moves to; on a single daemon its own uid. A fork opens its source's snapshot as the
  source; in a cluster the router records `sealed` per named snapshot and sends
  `forked_from_uid` only for a sealed one.
- **Verified before anything is touched.** A restore decrypts the whole snapshot into a copy
  and unpacks only once every tag checked, so a damaged snapshot never leaves half an agent. The
  copy is unlinked as soon as it is made (0600), so no one else can open it and a crash leaves
  nothing behind. A record read (`basera snapshots restore`) decrypts only as far as the record.
- **Keys.** `previous_key_files` only decrypt, for rotation; `require_encryption` refuses a
  snapshot in the clear. Helm mounts `cluster.snapshots.keySecretName` on chunks: the same
  Secret for every pool a tenant can reach, since a fork may land in any of them. Rotation takes
  two rollouts (the new key decrypt-only everywhere, then current).
- **Key separation.** The wrapping key is HKDF-SHA256 of the file's key ("basera snapshot wrap
  v1"), so a wrapped data key and a sealed env value are never under the same key.
- **Compatibility.** Snapshots in the clear restore as before. Routers record `sealed` for named
  snapshots and chunks read encrypted ones only from this release: upgrade routers, then pools,
  then set the key (a snapshot taken through an older router is recorded unsealed, and its forks
  fail). A fork of a snapshot in the clear sends exactly what it sent before, so a new router
  works with old chunks.

Measured: 2.9 GB/s to encrypt and 2.4 GB/s to decrypt on one core (Apple M4 Pro, 256 MiB in
memory), against N1's 1 GB/s.

Known limits, both needing write access to the store: without `require_encryption` a plain tar
put in a snapshot's place restores, and an agent's own snapshots open under the same binding, so
one can be swapped for another.

Not chosen: binding to the store key as RFC-0008 proposed (a fork and a move read the snapshot
under another agent's path), and streaming decryption straight into the unpacker, which would
leave a partly restored agent when a later segment fails.

## ADR-056 Warm pools as built (2026-12-05)
RFC-0005 has the problem: under a burst, boots queue for the node's CPUs. A class with
`warmPool: N` keeps N sandboxes booted on each daemon or chunk.

- **The slot's uid becomes the agent's.** A slot is planned and booted as an agent of the class
  with no settings of its own, under a uid chosen for it. A new eligible agent is created with
  that uid, so its workspace, sockets and runtime state need no rename; its first start takes
  the slot if the tenant's policy layers are unchanged and the sandbox is alive (read from its
  exit watch, so a claim runs no runtime command), and boots otherwise.
- **Eligible** means each of `policy`, `image`, `root` and every `resources` field the agent sets
  equals its class's, and no `imagePullSecret`: a platform can send the full shape. Root
  classes and disks are ready in the slot. Only tenant-boundary runtimes keep pools; a chunk
  keeps none for a class whose `placement` it doesn't match.
- **Refill without slowing claims.** Slots refill `[agents] warm_concurrency` at a time (0: one
  per CPU, at most 16), once claims pause for 250 ms (at most 1 s into a burst), and boot at
  `cpu.weight` 1 until claimed (`SandboxSpec.background`, `Isolator::foreground`), so they use
  only CPU the new agents leave idle.
- **Accounting.** Slots count against the node's capacity; an agent that can't claim one and
  finds no room stops a free slot. The janitor spares a slot's files from boot to claim, since
  no agent has the uid yet. In a cluster, chunks report free slots per `tenant/class` in lease
  renewals and routers try chunks with one first (a hint: a chunk that ran out boots).

Not chosen (RFC-0005): restoring each agent from a snapshot of a booted sandbox, which queues
the same way and adds storage; empty sandboxes given their image on claim, since gVisor can't
change its root after start; bigger chunks, which cost capacity at rest.

## ADR-057 Basera kills over memory, never the kernel (2026-12-05)
Under systemd, the unit holding the sandboxes (the daemon's service, or a pod's container scope
under the systemd cgroup driver) is ended whole, as its `OOMPolicy` says, when the kernel
OOM-kills anything in it. A sandbox reaching its `memory.max` was such a kill: one agent out of
memory restarted its chunk, or the daemon, and every agent on it.

- **Two marks.** An agent's leaf gets `memory.high` at its limit and `memory.max` a quarter (at
  least 64 MiB) above, as a backstop the kernel should never reach; swap is off.
- **A watch thread** (`basera-memory`, every 100 ms) kills the largest process of a leaf that
  stays over `memory.high` for 5 checks in a row, or gets halfway to `memory.max`: a gVisor
  agent's Sentry, or a Light agent's program, as the kernel would. Reclaim brings a leaf that
  only held cache back under `high`, so a streak, not a single sample. The exit still reads
  `OOMKilled`, and a call it cut short says so.
- **gVisor boots at the limit.** The Sentry sizes the memory it shows the workload from
  `memory.max` at boot; with the backstop there, runtimes sized themselves for memory they
  couldn't have. A sandbox now boots with `memory.max` held at the limit, raised once it is up.
- **Room for the node.** A chunk sized from `capacity_dir` keeps `[cluster] reserved_memory`
  (default 512Mi) of its pod's limit back from agents, for the daemon and the kernel.

Not chosen: `memory.max` at the limit with `OOMPolicy=continue`, which Basera can set on its own
service but not on a pod's scope, which the container runtime owns.

## ADR-058 Background processes survive a suspend on gVisor (2026-12-05)
gVisor's checkpoint keeps processes, but Basera ended its record of them at a suspend: after a
resume a dev server still ran, while `process_get`, `process_logs` and `process_kill` answered
404, so it could no longer be stopped through the API.

- **Command ids.** A runtime reports each exec's id once it runs (`ExecIo::started`), keeps the
  ids still running in its checkpoint, lists them after a restore (`Isolator::surviving`) and
  follows one again (`Isolator::reattach`). gVisor implements them; the defaults keep none.
- **Parked, not ended.** Before a checkpoint, running processes are set aside and saved in
  `procs.json` beside it with the last 256 KiB of their log, so they travel with snapshots,
  moves and forks. A restore brings them back under the same `process_id` and follows them; one
  that ended meanwhile is gone with the checkpoint. A failed checkpoint ends them as before.

Not chosen: restarting background processes after a resume, which loses their state and runs
side effects twice.

## ADR-059 Images and root agents behave like a machine (2026-12-06)
Real workloads in image and root agents (dev servers, builds, databases, `su`) failed on what
a container runtime normally supplies.

- **`/etc/hosts`.** Images leave it to the runtime, so `localhost` didn't resolve. The image
  store adds one naming `localhost` (IPv4 and IPv6) to an image without it. Later also to an
  empty one, or one naming no `localhost`, keeping its entries: Docker images ship it empty.
- **The agent user.** Agents run as uid 1000, which images rarely list: `whoami` failed and
  `getpass.getuser()` raised. The store adds `agent` (uid and gid 1000, home `/workspace`) to
  `/etc/passwd` and `/etc/group` where the image names no such id, and a locked line in
  `/etc/shadow` where it has one, so PAM (`su agent`) finds the account. Both apply at unpack
  and to images already cached; a linked file or an existing entry is left alone.
- **A root agent's `/`** took the mode of the upper layer Basera made private (0700), so no user
  but root could walk it; it now gets the image's mode at mount.
- **A root agent's `/tmp`** is a directory on its root disk (mode 1777) instead of a tmpfs, so a
  build unpacking there spends disk, bounded by `rootDisk`, not memory. Other agents keep a
  tmpfs, since their root is read-only.

Not chosen: requiring images to carry these files, which most public images don't.

## ADR-060 Network edges say what happened (2026-12-06)
- **Egress statuses.** The gateway answered a failed lookup with the 403 of a policy denial, so
  a slow resolver looked like a refused host. A lookup that fails is now 502, as a failed
  connect is (504 on a timeout); outside the allowlist or resolving inward stays 403.
- **Absolute names.** Dotted names are looked up with a trailing dot, so the resolver skips the
  host's search domains: under Kubernetes' `ndots:5` each lookup first tried every one.
  Internal names are refused anyway.
- **Ports on `::1`.** Node binds `localhost` to ::1 only, so dev servers answered `port_closed`.
  The relay inside the sandbox dials 127.0.0.1, then ::1, on both runtimes.
- **`Content-Length` through routers.** A streamed request body lost its length and reached the
  agent chunked, which servers that read by length saw as empty; streamed answers lost theirs
  too. Both now keep it.

Not chosen: keeping 403 with another message for lookup failures, since tools such as npm
report the status and call it a policy refusal.

## ADR-061 Request limits and cut-short calls (2026-12-06)
Limits and races surfaced as the wrong error, which callers can't act on.

- **Bodies.** A body over 1 MiB was refused in plain text, and through a router arrived as
  `503 chunk_unavailable`, since the chunk closed mid-upload. Daemons now answer `413 too_large`
  in the API's JSON, and routers refuse a known oversized length themselves for every call but
  `files/raw` and ports, which stream.
- **Exec input.** `stdin` is capped at 512 KiB (half the body, so escaped JSON fits) and the
  program, arguments and environment at 192 KiB together: the sandbox's pid 1 reads them in one
  framed message, capped at twice that in JSON. More is refused up front (`422`) instead of
  failing in the sandbox; larger input goes in a file.
- **Calls cut short.** A call whose sandbox stops under it because the agent is being suspended
  answers `409 agent_suspended`, and one cut short by a delete `404 not_found`, as a call made a
  moment later would, instead of `500 sandbox_error` (the agent's live entry carries
  `suspending` and `deleting` flags).
- **Symlinks out of the workspace** are `403 outside_workspace`, like `..` and absolute paths,
  instead of cap-std's `400 io_error`.

Not chosen: raising the 1 MiB cap, which every daemon buffers per request; large input already
has `files/raw`.

## ADR-062 The workspace belongs to the user the agent runs as (2026-12-13)
Root agents on the gVisor tier still got ADR-031's workspace, uid 1000's and mode 0700.

- **Writes re-owned existing paths.** After an `fs_write`, a raw upload or a move, every path
  component that wasn't the workspace owner's was handed to it, so editing a file a root agent
  made gave the file and its directories to uid 1000, and git then refused the repository
  ("dubious ownership"). Only what the call creates gets the workspace's owner now; an existing
  file or directory keeps its owner and mode.
- **A root agent's workspace** is root's, and every agent's is mode 0755: the sandbox is
  single-tenant, and 0700 only shut out its own service users (`su postgres -c psql` failed to
  enter `/workspace`). At each start only the directory itself is corrected, from uid 1000 or
  from 0700; a root agent's files are never re-owned, and a mode the agent chose is kept.

Not chosen: re-owning a root agent's existing files to root, which would change files the agent
may have handed to its service users on purpose.

## ADR-063 Whole GPUs for agents, first part (2026-12-13)
RFC-0007's first part: agents ask for devices by class and get whole ones, NVIDIA on gVisor.

- **A driver per vendor, an inventory per daemon.** `Accelerator` (discover, driver version,
  supports, attach, stamp) is the only vendor code; the `Inventory` reserves specific ids per
  agent, all or nothing, and the router counts devices per class with no vendor logic. A start
  reserves; the ids go back only once the sandbox is gone, so a device is never in two.
- **Compatibility before offering.** The host driver must be in `runsc nvproxy
  list-supported-drivers` of the current runsc, else of the previous one (`DriverAging`, and that
  runsc starts the sandbox), else the class is offered nowhere (`AcceleratorsUnavailable`). Never
  `--nvproxy-allow-unsupported-driver`, whose ioctl interface may not match.
- **CDI read and applied in tree.** No maintained Rust crate covers it, and the part needed is
  small: device nodes, mounts, environment and hooks. gVisor runs no `createContainer` hooks, so
  the two NVIDIA's specs rely on are done as bind mounts at discovery: `create-symlinks` links,
  and the SONAME names `update-ldcache` would make, read from each library's ELF header.
- **The devices' environment reaches commands.** pid 1 gets it from the spec, but commands start
  with an environment of their own, so it is added to the agent's base environment too.
- **Files only on suspend, cold starts.** Whether nvproxy can checkpoint a sandbox holding a GPU
  is RFC-0007's open question 1, so agents with devices suspend with their files and devices go
  back; a warm slot can't be given a device later, so they take none, and a memory checkpoint
  taken without devices is not restored onto them (`restore_failed`).
- **409 at create.** A daemon refuses a new agent whose devices it can't give now, and the router
  tries the next chunk on that answer, so no agent is created that can't start.
- **Holds kept on disk, never dropped early.** `accelerators.json` survives a restart, and a hold
  that can't be written is refused; an unreadable file offers no devices. A device goes back only
  once its sandbox is gone: a stop that leaves it running keeps the hold, a start that fails puts
  back what the agent held before, and an agent whose sandbox from before a restart is still
  there doesn't start.
- **Fail closed on which GPUs are this daemon's.** A chunk or a privileged pod sees every GPU on
  its node, so it offers only what its allocation names (`NVIDIA_VISIBLE_DEVICES`, the device
  plugin's volume-mounts list) or `nvidia.devices` lists; a node being there counts only for a
  daemon that owns the host. Two chunks on a node never share a GPU.
- **Only files reach the sandbox.** With `--host-uds=open`, a CDI mount of a host daemon's socket
  (persistence, MPS, fabric manager) would let a tenant talk to it, so mounts are kept only for
  regular files and directories outside those daemons' paths, read-only, `noexec` except ELF
  files (libraries must map executable). nvproxy needs no hook, so none is kept.
- **Experimental, off by default.** `[accelerators] enabled` turns it on; a tenant `Quota` can
  cap devices per class (`maxAccelerators`).

Not chosen: one chunk per GPU through Kubernetes (RFC-0004's model has none per agent), device
time-slicing (no memory isolation), and discovery on SIGHUP for now: a pod's devices are fixed
for its life, and a restart finds them again.

## ADR-064 API file changes are made inside a running gVisor sandbox (2026-12-13)
`fs_write`, `files/raw` uploads, `fs_move` and `fs_remove` wrote to the workspace on the host,
behind gVisor's back. gVisor implements inotify in its Sentry, so no watcher inside saw them: dev
servers (Vite, webpack), `nodemon`, `uvicorn --reload`, `jest --watch` and `tsc -w` kept the old
code. Files the API created were also 0600 and directories 0700 (the daemon's umask 077), so an
agent's service users (`www-data`) couldn't read them.

- **The change is made by pid 1.** The daemon sends `File{id, nonce, change}` on the control
  socket; pid 1 forks a child that dials the ports socket back as root with the id and the
  random nonce, then becomes the agent's user under the commands' no_new_privs and seccomp,
  sets umask 022 and makes the change beneath `/workspace` with `openat2(RESOLVE_BENEATH)`. A
  write's bytes stream over that connection, never through control frames, so a 4 GiB upload
  isn't held in memory. Errors come back as errnos and read as the host's would. Port
  connections now carry a nonce too, required from a pid 1 that knows it.
- **Bounded.** The agent can stop its own child, so a change that makes no progress for 30 s
  gives up (`504 deadline_exceeded`); a long recursive removal reports progress. A checkpoint
  (owner suspend, daemon stop, idle suspend, snapshot) waits up to 5 s for changes in flight
  before it cuts them, so a short upload isn't left half written; no longer, since a daemon stop
  gives each checkpoint 20 s and losing the agent's memory is worse than a cut upload.
- **A runtime capability.** `Isolator::files` returns a `WorkspaceFiles` for a sandbox that makes
  its own changes; `None`, the default, keeps the host path. Light (the host's kernel already
  sees the daemon's writes), an agent with no sandbox and a sandbox restored from a checkpoint
  whose pid 1 predates `File` use it. Reads stay on the host.
- **Modes.** What the API creates is 0644, or 0755 for a directory, on either path; existing
  files keep their mode (ADR-062).
- **Cost.** A 1 KiB `fs_write` takes about 1.5 ms instead of 0.06 ms: a fork in the sandbox, its
  seccomp filters and a dial-back. A 200 MiB upload streams at about 1 GB/s.

Not chosen: replaying events with a watcher inside the sandbox (it can't fake another process's
write to a file a program holds open), and writing through the host and then touching the file
inside (two writes, and still the wrong owner and mode).

## ADR-065 Agents wait for a lost chunk; running agents keep backups (2026-12-13)
Implements [RFC-0009](rfcs/0009-lost-chunks.md). A chunk declared lost failed its agents
without a snapshot, moved the rest to whatever snapshot they had, however old, and on its return
deleted its copies of both, the newest state included.

- **Lost, not failed.** Only agents suspended with a current snapshot are unlinked when their
  chunk is lost. Every other agent becomes `Lost`, keeps its chunk and epoch, and answers
  `503 agent_lost` with the time; a chunk that renews gets each back in its earlier phase, with
  its sandboxes still running if it was only cut off.
- **Moved after `--move-after` (15 min).** A Lost agent with a durable copy (a backup, or an
  older snapshot) is then unlinked to wake elsewhere from it, journalled `restored_from_backup`
  with the copy's age; one without stays `Failed` on its chunk and comes back with it. If the
  chunk returns holding the copy before anyone woke the agent, the router moves the agent forward
  to it (epoch + 1, its current spec, nothing restored). A lost chunk is kept, not forgotten,
  while an agent names it.
- **Copies go only when superseded.** A returning chunk asks its router about every copy it is
  no longer assigned, and deletes one only if the agent was deleted or moved on, and only while
  the copy's uid and epoch still match. A copy of an agent woken elsewhere since it was unlinked
  is uploaded first as the named snapshot `rescued-<time>` (flagged, kept
  `--rescue-retention`, 7 days; not counted by `snapshots.keep`). Until then the agent never
  wakes on that chunk and the chunk is never drained or forgotten. Each report lists every copy
  the chunk holds, and only a report without the copy (or the retention) ends the wait: silence
  never does.
- **Stale starts.** A start abandoned after its agent ran at that epoch keeps the agent on its
  chunk (Suspended), which holds its newest state; only one that never ran there is unlinked to
  its snapshot.
- **No two copies at once.** Leases carry `ttl + lostAfter + moveAfter`; a chunk cut off for that
  less two renewals and 30 s suspends every agent that might wake elsewhere, and starts those
  still assigned to it again once it renews. Only an agent the last renewal marked as having no
  durable copy, with none recorded since, keeps running: it can't move. GPU agents suspend
  files-only, so their processes are lost.
- **Backups.** `durability.backupEvery` on a class, else `[agents] backup_every` (the chart sets
  `15m` on chunks), backs up a running agent's workspace and root layer without pausing it, only
  when a scan of names, sizes, inodes and change times differs. It is a fuzzy copy, not a point
  in time; a file that shrinks mid-read fails it. Backups claim nothing, use permits of their
  own, are recorded as the durable copy but never as current, and are refused once a suspend's
  snapshot is current or the agent isn't running. New router paths, so an older router refuses
  them.
- **Metrics.** `basera_cluster_agents_lost{pool}` on routers; `basera_backups_total{result}` and
  `basera_backup_age_seconds` on chunks; `lost` lifecycle events.

Not chosen: verdicts in every lease response (a store read per copy every 2 s), and
deduplicated backup uploads, which need a content-addressed snapshot format.

## ADR-066 Restarts don't fail calls (2026-12-13)
On a two-chunk cluster under load, deleting one of two router pods failed a few calls with
connection refused (the router closed its listener before it left the Service), and deleting a
chunk pod failed its agents' calls with `503 chunk_unavailable` for about 5 s although the chunk
came back with its lease and agents. Reading such an agent failed for as long as its chunk was
away.

- **Routers drain.** SIGTERM fails `/readyz` (`/healthz` stays liveness), serves for
  `--drain-delay` with `Connection: close` on every answer (kept-alive clients move before the
  idle connections are closed), then stops accepting and gives calls in flight
  `--drain-timeout` (above `--chunk-retry`, so a call waiting out a chunk restart isn't cut when
  both roll). Endless watches end cleanly; streams and WebSockets still open at the
  timeout are closed by the router. In process, not a `sleep` preStop hook, which needs a shell
  in the image.
- **Calls wait out a chunk restart.** A connection refused before any of the request is sent
  (connect failed, or a streamed body was never read), or a chunk's 503 marked `x-basera-fenced`
  (back from a restart, first renewal not yet returned, refused in middleware before any handler;
  only for bodies kept whole, never for calls to an agent's ports), is tried again with backoff while the chunk's lease holds, up to
  `--chunk-retry` (30 s: a gVisor chunk checkpoints its agents before it goes), rereading the
  chunk's address each time. Anything that may have reached a handler is never sent twice: an
  exec runs once or fails. Placement doesn't wait for a refused connection: it can pick another
  chunk. A create answered fenced does wait (every chunk is fenced at once after the store was
  away), then tries another chunk if it is still fenced.
- **Chunks stop taking calls first.** On SIGTERM a chunk closes its API and gateway listeners
  and lets calls under way finish (5 s) before suspending its agents, so no call starts on an
  agent being suspended; routers retry the refused connections. Connections a router keeps
  stay open for 3 s, each answer closing its own, and only then close: closing a kept
  connection as a call arrives on it loses the call with nothing to say whether it ran, which
  failed a call or two per chunk restart. Routers keep an idle connection 2 s, under those 3,
  so the connections a chunk closes are ones no router will use.
- **Reads answer from the store.** `GET` of an agent whose chunk refuses or has no lease answers
  from Postgres with a `ChunkReachable=False` condition (Kubernetes style), instead of 503, and
  without waiting for the retry window. The record lacks labels, which only the chunk keeps, so
  its `resourceVersion` is `"0"` and a router refuses it written back (`409
  chunk_unreachable`): read, change and write clients (`basera suspend`) would otherwise drop
  them.
- **A Postgres restart keeps routes.** Routers cleared their cached routes when the change feed
  dropped, which is when Postgres restarts, so calls to running agents failed with
  `store_unavailable` until it was back. They now clear them once the feed is back, or as soon
  as the store answers while the feed still doesn't.
- **Calls name the agent they mean.** A route kept a little longer must never reach a stale copy
  (a lost chunk back from a partition, a deleted and recreated agent). Routers send the agent's
  cluster uid and epoch (`x-basera-agent-uid`, `x-basera-agent-epoch`) with every call,
  snapshot and rollback included, and a chunk whose copy is labelled otherwise answers 421, so
  the router re-resolves (waking the agent if its chunk let it go). A router also re-resolves on
  a refusal marked `x-basera-not-run` (an agent its owner suspended), never on a call cut short
  once running. Chunks drop `x-basera-*` headers from what an agent's server answers, so it
  can't speak for them.

Not chosen: retrying any idempotent-looking call after a send failure (an exec is not
idempotent, and a request cut mid-body can't be resent), and a preStop `sleep`.

## ADR-067 A daemon that is pid 1 is its own init (2026-12-14)
The Helm chart's pods run `basera up` as their command, which replaces the image's entrypoint
(tini), so the daemon was pid 1. Every process orphaned in the pod goes to pid 1, among them the
helpers an agent's sandbox leaves when it stops, and the daemon never reaped them: a chunk under
steady create, exec and delete load held thousands of zombies within two minutes, until forks
failed with `Resource temporarily unavailable`.

- `basera up` and `baserad` check at start whether they are pid 1. If so they fork before any
  thread starts: the child runs the daemon, and pid 1 reaps every child and passes SIGTERM,
  SIGINT, SIGHUP, SIGQUIT and SIGUSR1/2 on, exiting as the daemon does.
- The chart's chunk pods now pass `args`, not `command`, so the image's tini stays pid 1; the
  daemon's own init covers every other deployment that makes it pid 1. `scripts/k8s-ha.sh`
  checks that no chunk holds zombies after its load.

Not chosen: only one of the two, since either alone leaves some deployments exposed.

## ADR-068 An agent's files can be watched (2026-12-14)
A platform in front of Basera that mirrors an agent's files, or reacts when a build writes its
output, had to poll `fs_list`. `POST files/watch` streams a directory's changes as NDJSON:
`create`, `write`, `remove`, `rename` (the old name; the new one is a `create`) and `chmod`, with
paths relative to `/workspace`, then `{"type": "end", "reason"}`: `timeout`, `suspended`,
`stopped` or `overflow`.

- **Watched where the changes are made.** gVisor's inotify lives in its Sentry, so a watch on the
  host would miss the agent's own changes; since ADR-064 the API's changes are made inside too.
  pid 1 forks a watch child as it does for `File`: the agent's user, no_new_privs, seccomp, the
  directory opened beneath `/workspace`, events back on a dial-back connection. On Light the
  daemon watches the host's workspace, which the agent shares.
- **Never through a symlink.** Each directory is opened one component at a time with
  `O_NOFOLLOW` and watched through its descriptor: `.` after `fchdir` in the child, which isn't
  dumpable and so has no `/proc/self/fd`; `/proc/self/fd/N` in the daemon, whose threads share a
  working directory. Recursive watches add directories as they appear and report what they
  already hold as created. The daemon passes on only changes under the watched path, overflows
  and the watched directory going, since a root agent can reach its watch child.
- **Deep trees can't hurt the daemon.** On Light the watch runs in the daemon, so a tree the
  agent makes must not exhaust its stack or memory: directories are walked with a list, not a
  call per level, and kept as parent and name, not a path each; a watch follows at most 256
  levels (`[agents] watch_max_depth`).
- **Lost changes are said.** The child keeps at most 16384 lines the daemon hasn't read and
  follows at most 8192 directories; past either, deeper than the limit, with a path over 4096
  bytes, or when the kernel's queue overflows, the watch ends with `overflow` and the client
  rescans. Repeated writes to a file not yet sent are one.
- **A watch whose directory goes stops.** Its delete event waits until nothing holds the
  directory open, and the watch does, so a quiet watch checks each second that its path still
  leads to it; when not, it reports a `remove` of it and ends `stopped`.
- **Bounded.** 32 watches per agent (`[agents] max_watches`, then `429 too_many_watches`) and an
  hour each (`[agents] watch_timeout`, which also caps `timeout_ms`); a client that stops
  reading is still ended then, and gives its place back. A Light host has at most 64 across its
  agents (`[light] max_watches`), each an inotify instance of the daemon's user, which the
  owner's own tools share. A watch doesn't keep its agent awake: an idle agent is frozen and
  suspended as usual. A snapshot with memory of a running agent checkpoints it, so it ends the
  agent's watches with `suspended` too.
- **Checkpoints don't wait.** A checkpoint tells every watch to end, hangs up and waits, within
  the 5 s it gives changes in flight, for each child to close its connection, so none is open in
  the checkpointed sandbox; the stream ends `suspended`. A sandbox restored from a checkpoint
  whose pid 1 predates `Watch` refuses watches (`501 unsupported`) until it restarts.

Not chosen: watching a gVisor agent's workspace on the host, which sees the gofer's view of the
agent's changes rather than the agent's own, and keeping a watch open across a suspend (its child
and its connection would be inside the checkpoint).
## ADR-069 A running agent can be reached over a binary pipe and a TCP tunnel (2026-12-14)
Clients that move bytes rather than run a terminal (file sync tools such as `rsync` and `scp`, a
remote command fed from a local file, a database client, `ssh -L`-style forwarding) had only a
terminal, which translates bytes and mixes stderr into stdout, or `exec`, whose input is one
512 KiB field.

- **Pipe attach.** `GET attach?pty=false&command=...` is the same WebSocket without a terminal:
  binary frames in are stdin, `{"type": "eof"}` ends it, binary frames out start with the
  stream (1 stdout, 2 stderr), and `{"type": "exit", "code"|"signal"}` comes last. The program
  starts before the upgrade, so a missing or refused one is a plain answer. It runs as `exec`
  runs it. There is no session: a client that goes away kills it.
- **Port tunnel.** `GET ports/{port}/connect` carries one TCP connection to the agent's loopback
  through the same pid 1 relay the preview proxy uses, so it reaches only that agent's
  127.0.0.1 or ::1, never the host's or another agent's. The port needn't be exposed: exposing is
  for sharing a URL, a tunnel is the owner's own access, like exec. A WebSocket can't
  half-close, so either side sends `{"type": "eof"}` for "no more bytes from me": the client's
  shuts the connection's write half, and the server sends one when the agent's side reads end of
  file. The server closes once both have (1000), after the client's last bytes reach the agent's
  side (1011 if they couldn't); a close from either side ends both directions.
- **Bytes don't pile up.** On gVisor a pipe command's stdin, stdout and stderr are connections
  its child dials back to the agent's ports socket before it execs (`Spawn.streams`), not pipes
  pid 1 frames onto the shared control socket, where one slow reader would stall every command.
  On Light they are host pipes passed to pid 1. Either way a reader that stops blocks the
  program at its next write. Messages are capped at 64 KiB and a few wait each way, so a stream
  holds at most about 320 KiB of input and of output; every send races the stream's end, so a
  client that stops reading can't keep it past a suspend or delete. Exits now carry the signal (`Exited.signal`) so `exit` can say `KILL` rather than 137.
- **Suspend ends them.** Their connections leave the sandbox, which no checkpoint can keep. A
  suspend, delete or named snapshot ends them first (a bounded wait of 3 s), killing a pipe's
  program and closing with 1001 and the reason; a gVisor checkpoint also kills any pipe command
  still running. While open they count as activity, like a terminal. A sandbox restored from a
  checkpoint whose pid 1 predates dialled stdio answers pipe attach with 501.
- **Limits.** `agents.max_streams` (64) pipe attaches and tunnels per agent, then `429
  too_many_streams`. Routers splice both like a terminal; the agent's uid and epoch go with them.
- **CLI.** `basera exec -i` without `-t` is a pipe attach; `basera port-forward AGENT
  [LOCAL:]REMOTE` listens locally and opens a tunnel per connection.

Not chosen: framing pipe output on the control socket (no per-command backpressure, base64 in
JSON), tunnels limited to `spec.ports` (that list is for public URLs), and a reattachable pipe
session (a byte stream that lost bytes in between is no use to the tools it serves).

## ADR-070 Snapshots nothing refers to are swept (2026-12-14)

A backup is uploaded first and recorded second. An agent deleted between the two, or a chunk that
dies between them, left the upload in the store for ever: delete removes only the snapshot the
agent's row names. Under create-and-delete churn this left one object per lost race.

The controller now lists `tenants/` every `--snapshot-gc-every` (1 h), reads every ref the
`agents` and `named_snapshots` tables hold (rescues included), and deletes the rest once the key's
own time (`<epoch>-<ms>.tar`) is older than `--snapshot-gc-grace` (1 day), at most 1,000 per
sweep. It lists before it reads the refs, so a snapshot recorded in between is kept; the grace
covers uploads not yet recorded. Named snapshots live under their own prefix and are not swept.

Not chosen: deleting the agent's whole prefix on delete (a name can be reused at once, and a
lost chunk's copy may still be rescued under it), or a store lifecycle rule (it can't tell a
referenced snapshot from an orphan).

## ADR-071 Long-suspended agents are released to the store (2026-12-15)

A suspended agent's chunk keeps its copy on the node's disk, beside the copy in the snapshot
store. With long retention, those copies fill chunk disks with agents nobody is using.

The controller now releases an agent suspended longer than `--release-suspended-after` (1 day).
It must have its latest state in the store (the same rule a scale-down uses, ADR-043). Releasing
unlinks it from its chunk at a new epoch. The router's verdict on the chunk's copy is then
`drop`, so the chunk frees it without a rescue. The next call wakes the agent from the store on
any chunk. At most 500 agents are released a minute, and a wake in progress is skipped.

Not chosen: dropping copies on the chunk by age (only the cluster knows the store copy is
current), or releasing at suspend (a quick resume would then always pay the download).


## ADR-072 A display in the agent (2026-12-19)

Browser and desktop agents need a screen their programs draw on, and callers need to see it and
drive it. RFC-0010 puts it inside the agent's own gVisor sandbox. It runs from a read-only bundle
Basera ships, so any image works and a checkpoint keeps the screen with everything else.

- **Spec.** `display: {width, height}` on an Agent or AgentClass, merged like `image`. It needs
  a runtime that reports `display` (gVisor with a bundle under `gvisor.display`) and at least
  512 MiB of memory, both checked on write by the daemon; the size and memory are checked by
  routers too. A warm slot is taken only by an agent whose display is unset or the class's.
- **Bundle.** Bound read-only at `/opt/basera/display`, with exec allowed, only into sandboxes
  with a display. The daemon copies each bundle it uses into its state, and every checkpoint
  keeps a hard-linked copy, as it keeps pid 1, so no upgrade, prune or move changes the files
  under a restored X server. A snapshot with memory carries about 32 MiB more for it.
- **Protocol.** Versioned: the controller reports `protocol` (1) and the checkpoint parks it.
  Changes are additive, the daemon sends an op only to a controller that knows it, and frozen v1
  transcripts are a test.
- **Controller.** The daemon starts `basera-display` once a fresh sandbox is up, through pid 1's
  `Spawn` with `root` set. pid 1 chroots it into the bundle in a user and mount namespace of its
  own, as the agent's user, and then applies the usual seccomp filter. pid 1 writes a non-root
  command's uid and gid maps itself, so the command is never dumpable, and so never reachable by
  the agent's processes, before its filter is on. It is not started lazily,
  so warm slots boot with the display up.
- **Calls.** One JSON line per request on the controller's stdin, one reply per id on its stdout,
  one call at a time, 30 s each. Its output is untrusted: lines over the cap are dropped, and the
  daemon checks and re-encodes every reply before it leaves. If the controller exits, the next
  call starts another.
- **API.** `GET display`, `GET display/screenshot`, `POST display/actions` and `GET display/vnc`
  (the port tunnel to RFB on the sandbox's loopback). Errors: `409 display_not_enabled`, `503
  display_not_ready`, `422 invalid_action` with `index`, `504 display_timeout` with the results so
  far, `501 unsupported`. API errors may now carry fields beside `code`, `message` and `details`.
- **Tools.** `display_screenshot` and `display_act` (`Needs::Display`), listed only for agents
  with a display; MCP returns screenshots as image content. The journal keeps action kinds and
  counts, never typed text or key names.

Not chosen: lifting pid 1's seccomp filter for the controller so it builds its own root (the
filter would no longer cover every command pid 1 starts), keeping only the previous release's
bundle in the image (an agent suspended across two upgrades would lose its desktop), starting the controller on the first call (a warm slot would boot without its
desktop), one Isolator method per call (one `display(op)` keeps custom runtimes to one method),
and controller replies passed through unchecked (they come from inside the tenant's sandbox).

## ADR-073 What computer-use agents need from a display (2026-12-19)

RFC-0011 answers what models driving a display trip over: coordinates read off downscaled
images, acting on screens still drawing, paying for unchanged images, and no held keys or window
list.

- **Shaping in the daemon.** `scale_to` and `region` on screenshots, and `coordinate_space:
  scaled` on actions, are done by the daemon, which already decodes and re-encodes every image.
  So displays restored with a protocol-1 controller get them too. It asks the controller for
  PNG whenever it will reshape an image.
- **Protocol 2 in the controller.** `key_down`/`key_up` (released when the call ends, also on an
  error), `wait_stable` (raw frames compared, so no encoding while it waits), `windows`, a
  screenshot anywhere in a list, and screen tokens. The controller keeps the last frame it
  captured under a token unique to the process, and diffs the next against it.
- **Gating.** The daemon sends a protocol-2 action or field only to a controller that reports 2.
  An older one answers `409 display_outdated` and keeps everything else. Frozen protocol-2
  transcripts join the protocol-1 ones.
- **HTTP.** The token is the screenshot's `ETag`, and `If-None-Match` gets `304`. The scale and
  the changed area travel as headers, so `GET display/screenshot` stays a plain image. The daemon
  hands out a digest of the controller's token salted with its sandbox's id, since forks and
  restores share the controller's memory, and drops a condition an older controller can't test.
  Every token is 16 URL-safe characters.
- **Untrusted pixels.** Rectangles are checked without overflow, a JPEG's header must say the
  size its reply did before it is decoded, and reshaping runs off the async workers. The
  journal keeps each screenshot's format and size, never its bytes.

Not chosen: scaling in the controller (restored older controllers wouldn't have it), a token
per caller (one per screen is enough, and a stale or foreign token only costs a full image), and
a window manager for the window list (the X tree's top-level windows are what an agent can act
on).

## ADR-074 Undo and branching for agents (2026-12-19)

RFC-0012 makes two uses of named snapshots easy for agents a model drives.

- **Undo tools.** `snapshot_save`, `snapshot_rollback` and `snapshot_list` are tools, listed where
  a snapshot store is set up (in a cluster, always: the router answers them with its store, as it
  answers the snapshot routes). They run before the tool path starts the agent, so saving a
  suspended agent never wakes it. A rollback ends calls running on the agent.
- **Forks in one call.** `POST agents/{name}/forks {count, snapshot?, prefix?, running?}` makes up
  to 32 copies from one snapshot, each by the path one fork takes. Every name is checked free
  first, the snapshot the call takes is deleted once the copies have it, and the answer gives
  each copy's outcome.

Not chosen: a `fork` tool (an MCP session is bound to one agent, so copies are for whoever
drives several), and a lock holding a named snapshot through the fan-out (that needs new cluster
state; a snapshot the call takes is unknown to anything else meanwhile).

## ADR-075 Warm slots restored from a saved state (2026-12-19)

RFC-0012 lets a class keep warm slots restored from a named snapshot (`warmFrom`), so an agent
that starts from that state, such as a logged-in desktop, gets it at warm-slot speed.

- **Same path as a fork, done early.** A slot fetches the snapshot, installs it under its own
  uid and restores it at the background CPU weight; its parked processes are followed again
  when an agent claims it.
- **Only for that state.** `takes_warm_slot` now also requires the agent's `from` to equal its
  class's `warmFrom`, so fresh-boot classes and restored ones never trade slots. A create asking
  for the state when no slot is free is forked from the same snapshot where it lands, on a chunk
  too, so the router places it as a warm create and needs no fallback.
- **Never a stale slot.** Each refill resolves the class's current snapshot reference (a chunk
  asks its router at most every 15 s); slots restored from another are discarded, and a claim
  checks the reference again. A source that can't be had or restored backs off, 5 s to 5 min.
- **Fair refills.** Pools take turns, one slot each. Restored slots boot slowly, so while the
  node keeps any blank pool they hold at most half of the concurrent boots (at least one): a
  big `warmFrom` pool never starves the blank ones, and with none to protect it uses them all.
- **Cluster.** A chunk gets the download from `POST /cluster/v1/snapshots/warm`, refused for a
  tenant its pool doesn't run. The journal records `forked` with `warm: true`.

Not chosen: restoring on claim (ADR-056 rejected it: every create waits for a restore), a
`status` field on the class for a missing source (a metric and a log line, without a new write
path for classes), and slots keyed by snapshot (one source per class keeps the router's warm key
as it is).

## ADR-076 Recording what an agent did on its display (2026-12-19)

RFC-0013 records an agent's display calls as steps with a frame before and after each, for
audit and debugging.

- **No capture before the reply.** Before is the screen the caller last saw: its last whole
  screenshot, or the previous step's after frame. After is the step's own last screenshot, or one
  the daemon takes once it has replied. A per-agent lock is held only until that capture, so the
  next step can't change the screen first; storing and journalling go through a short ordered
  queue per agent.
- **Steps in the journal.** A recorded call is one `display_step` entry, in place of
  `display_actions`, so steps keep their order, carry the principal and reach the cluster store
  like every entry. Typed text and key names are counted, never kept.
- **Frames by content.** JPEG at `frameSize`, named by the hash of their bytes under the day they
  expire, so an unchanged screen is stored once and retention deletes whole days.
- **Outside snapshots.** Frames live under the daemon's state, not the workspace: a rollback
  restores the agent, not its recording, and a deleted agent's recording stays until it expires.
- **Read without waking.** The recording endpoints read the journal and the frames, and a router
  forwards them only to a chunk that holds the agent.

Not chosen: a capture before each step (5–12 ms on steps of 1–30 ms), video (large, and a step
can't be found in it), and frames in snapshots (a rollback would rewrite the record).

## ADR-077 Recordings that outlive their chunk (2026-12-19)

RFC-0013 in a cluster: an agent moves, sleeps on no chunk and is deleted, so its recording can't
live only where it ran.

- **Steps in the cluster journal.** Chunks already ship every entry; routers read an agent's
  `display_step` rows (by cluster uid) and keep each until its frames expire, past the journal's
  usual retention.
- **Frames in the snapshot store.** After storing a frame, a chunk uploads it through a URL the
  router signs (`POST /cluster/v1/recordings/upload`), fenced by uid and epoch like a backup; no
  URL is given for a frame already expired. Keys start with the expiry day, so one sweep deletes
  whole days and a bucket lifecycle rule can do the same.
- **Routers serve it.** Steps, frames and the tar come from the journal and the store; a frame
  not uploaded yet is read from the chunk holding the agent. A deleted agent's recording is read
  with `?uid=`.
- **Only where it can be kept.** Without the audit trail or a snapshot store, routers refuse
  `spec.recording` rather than keep a recording that dies with its chunk.
- **Store files.** `SnapshotStore` gained `presign_put_file`, `read_file`, `list_dirs` and
  `delete_dir`, which default to refusing, so other stores still build.

Not chosen: a table of steps (the journal already holds them, ordered and attributed), and
redirecting frame reads to presigned URLs (the store may not be reachable from callers).

## ADR-078 People on an agent's display (2026-12-19)

RFC-0014 lets a person take over an agent's display and hand it back, and stops live views from
keeping agents awake.

- **Control in the daemon.** `display/control` holds `shared`, `agent` or `human` with the
  running agent; every display call and every view goes through the daemon, so no controller
  change is needed and displays started since 0.6.0 get it. `shared` is the default, as before,
  and after a restart.
- **The relay reads RFB.** After the handshake every client message has a known size, so the
  daemon forwards updates and encodings, forwards key and pointer events only while people may
  give input, drops clipboard text and resizes (discarded as they arrive, whatever their size),
  and closes a view that sends an unknown type.
- **Views are watchers, not activity.** A view's slot doesn't mark the agent busy; its input
  does. Views are capped per agent and close after a spell without input.
- **Lapses are journalled where they're seen.** A handoff past its timeout returns to the agent
  at the next display call, view message or read, journalled then.

Not chosen: a lock in the display controller (a protocol change for no gain), per-person locks,
and keeping the holder across restarts (the views end with the sandbox anyway).

## ADR-079 Browser DevTools through the API (2026-12-19)

Agents doing web tasks work better through a page's elements than its pixels, and the browser on
an agent's display already serves Chrome DevTools on its loopback.

- **The owner's own access, like exec.** `agents/{name}/devtools/...` relays to
  `agents.devtools_port` (9222) on the agent's loopback through the port relay, so upgrades and
  the journal come with it; the port needn't be exposed, and it can't be made public.
- **Not from a page.** Any request with an `Origin` is refused: a site the owner visits can't use
  their credentials to drive the browser. CDP clients send none.
- **A person's turn holds.** While a person holds the display (ADR-078), DevTools calls answer
  `409 human_in_control` like the agent's input actions.
- **URLs point back.** `/json` answers name WebSocket URLs on the browser's loopback; they are
  rewritten to the API path the caller reached, using `X-Forwarded-Host` and `-Proto` (routers
  now send the host). Frontend URLs are dropped.

Not chosen: a DevTools port per agent in its spec (one convention per daemon is enough, and the
browser is the owner's to start), and a public DevTools URL (it would hand the browser, cookies
included, to anyone with the link).

## ADR-080 Finding things on an agent's display (2026-12-19)

RFC-0015 lets agents find what to act on by its accessibility node, its text or a numbered mark.

- **In the agent's sandbox.** The accessibility bus and tesseract come in the display bundle and
  run beside X, so their CPU and memory are the agent's. Each is optional; a display reports what
  its bundle has in `features`.
- **The bus is named on X's root window** (`AT_SPI_BUS`), the first place AT-SPI clients look,
  so programs in any image find it without environment changes.
- **A small D-Bus client** in the controller, method calls only, batched per tree level: no glib
  in a static binary, and a 200-node page reads in about 25 ms.
- **Interactive by role and state**, not by action names: browsers give every node unnamed
  actions.
- **OCR is budgeted per agent per minute** in the daemon, from the CPU each call reports, so one
  agent can't spend its chunk's CPU on screenshots of text.
- **Marks are the daemon's.** It joins the tree and OCR, draws after scaling, and keeps the marks
  in display pixels, so `click` by mark needs no controller change.

Not chosen: OCR on the host (unbounded, and not the agent's CPU), a vision model for marks, and
libatspi in the controller.

## ADR-081 Handoff links (2026-12-20)

RFC-0016 gives a handoff a link a person can just open, and lets the agent wait for it.

- **A stored secret in the path.** 32 random bytes, kept with the handoff in the daemon's state
  directory, so Done, a cancel or the timeout revokes it at once. Signed tokens would need the
  same store to be revoked.
- **One link, one person.** A second viewer is refused: two people on one CAPTCHA race.
- **The daemon serves the page,** with noVNC embedded (about 0.7 MiB, MPL-2.0), so a handoff
  needs nothing outside Basera and no third party learns of it.
- **Kept on disk, checked before waking.** A suspended agent keeps its handoff, and a link wakes
  it only for the right secret. Routers send links on to the agent's chunk without a token.
- **Waiting doesn't keep the agent awake,** so an agent waiting hours for a person can suspend.
- **`agent` is the default holder.** Live views are view only until someone takes the display.
  This changes 0.7.0's default of `shared`, which let any viewer race the agent.

Not chosen: several links per handoff, a CDN for the page, and keeping `shared` as the default.

## ADR-082 A rollout hands agents on instead of losing them (2026-12-21)

A Deployment chunk comes back from a rollout under a new id with an empty disk, so its agents
survive only through their snapshots. The stop had a fixed 35 s inside a fixed 45 s grace period,
an upload over 60 s always failed (the client's read timeout also ran while it sent), and agents
whose uploads did finish still waited for the chunk to be declared lost before they could wake.

- **The lease says the chunk is stopping,** kept in a column of its own (`chunks.stopping`), so
  the chunk's state is untouched: routers that predate it still see it as active and route to
  it, a lost chunk is found as before, and a scaler's drain survives the renewal. New routers
  and the store's reservation place nothing there.
- **The chunk hands each agent on itself,** once the snapshot of its last suspend there is
  recorded and the agent doesn't run here: the store unlinks it only for that exact snapshot,
  current (not a backup), at its uid, epoch and pool, from a stopping chunk. Only the chunk knows
  the snapshot is the agent's final state; the store's phase doesn't, since a chunk suspends idle
  agents without telling it. A start drops what the chunk knew of the agent's suspends, and once
  an agent is handed on it may not start here again, so a resume never races a release. Handing
  on begins only after calls under way end.
- **Uploads fail once they stall** (no byte out for 60 s, or no answer 120 s after the last),
  with an overall limit of 2 min plus 1 MiB/s; the read timeout that also ran while sending is
  gone.
- **The grace period is the chart's**, at least 30 s, and the stop's budget is it less 15 s.
  What isn't uploaded in time takes the lost path, as before, and is logged and counted.
- **DaemonSet chunks keep their agents** (`release_on_stop` off): they come back as themselves,
  and a local resume beats a download.
- **Rolling updates default to `maxSurge: 1, maxUnavailable: 1`**, absolute: the Kubernetes
  default (25%) rounds to no unavailable chunk on a small pool, so the rollout waits for room for
  an extra chunk that a full pool doesn't have.
- Old routers have no release call: during a mixed rollout a chunk's agents take the lost path
  as before. Any holder of a pool's secret can release that pool's agents on a stopping chunk,
  the same trust it already has for leases and snapshots.

Not chosen: releasing every agent with a current recorded snapshot from the lease (stale after a
local resume), stable chunk ids for Deployment pods (a StatefulSet pins a pod to a name, not to
the node holding its disk), and a separate drain call (the lease already reaches a router every
2 s).

## ADR-083 Transparent egress (2026-12-21)

Only proxy-aware clients reached the network: a gVisor agent ran with `--network=none` and the
gateway was an HTTP proxy, so databases, SSH and anything over UDP couldn't get out even when the
policy allowed them ([RFC-0017](rfcs/0017-transparent-egress.md)).

- **A link of its own.** With `egress: transparent` on its class, an agent's sandbox joins a
  network namespace holding one end of a veth; the chunk's end sends TCP and UDP to the agent's
  gateway (`TPROXY`), accepts nothing else and forwards nothing. Every
  agent has the same address, so a fork or a moved agent finds the one its checkpoint holds; nothing
  on a link is connection-tracked, the chunk routes replies by a mark per link, and makes the namespace fresh on every start, since gVisor takes the interface.
- **The kernel moves the packets, the gateway decides.** A per-agent TCP listener and UDP socket
  sit beside the proxy, sharing its grants, journal and counters: a policy change still applies to
  the next flow, and internal addresses are still refused whatever the grants say.
- **The gateway is the resolver.** It answers only names the grants cover and keeps what each
  name resolved to, so a raw connection is checked against a name; a name taken from TLS SNI or
  HTTP `Host` counts only if the gateway's own lookup returns the dialled address. The map
  goes into the agent's checkpoints (never its workspace, which the agent could write), so a
  restore or a fork on any chunk keeps it.
- **Ping like a host.** An echo request from a link is delivered to the chunk, where one
  responder decides it by the same grants (any grant reaching the host), echoes from the
  chunk, and returns the reply on the link by its mark. A denied datagram gets a port
  unreachable. Other ICMP is dropped; `traceroute` can't work, as hops never see the agent.
- **Not an eBPF datapath, not a userspace TCP/IP stack.** Both were weighed: the kernel's own
  stack with one redirect per agent is enough at agent traffic, keeps every decision in one place
  that plugins can extend, and needs only `CAP_NET_ADMIN`, which a gVisor chunk already has.

## ADR-084 An agent's hostname is fixed for its life (2026-12-22)

A warm slot boots before its agent exists, under a placeholder name that was also its hostname,
and a restore set the hostname from the agent's name: a claimed agent's hostname changed on its
first suspend.

- **Set once, at boot.** The hostname is the agent's name, or a warm slot's random id, shortened
  to an id's last 12 digits. A claim keeps it, so nothing in the sandbox changes and pid 1 needs
  no new privilege; it says nothing about the pool.
- **Kept with checkpoints.** It goes into each checkpoint beside the agent's uid, and a restore
  for that uid takes it back, on any chunk. A fork or a slot restored from another agent's
  snapshot gets its own.

Not chosen: renaming a claimed slot's sandbox, which needs `CAP_SYS_ADMIN` in pid 1 and a new
control message, and a hostname field in the agent's spec.

## ADR-085 Chunks keep room on disk (2026-12-22)

Workspace and root disks are sparse images, so a node's disk was overcommitted with nothing
checking it. A full disk fails every agent on the chunk, breaks suspends and snapshots, and can
get the chunk evicted.

- **Chunks report their disk** on every renewal: free and total bytes of the state dir, the
  disk sizes of the agents they hold (running or suspended), and their running agents' memory.
  Floor and overcommit come with them, as `cpuOvercommit` does.
- **Placement checks two things.** Room above the floor for the running agents' checkpoints and
  the new agent's own; and disk sizes promised within the disk times the overcommit. Disk
  placed since the chunk's last report stays pending until it reports again.
- **Chunks guard themselves.** A start or restore is refused with `507 insufficient_storage`
  when less than the agent's memory is left above the floor, so racing routers or a single
  daemon can't fill the disk. Routers treat it like any other 507: the next chunk, or a wait
  for a scaled pool to grow. A chunk out of disk is no headroom, so such a pool grows.
- **Mixed versions work.** A chunk that reports no disk is placed on as before; disk fields are
  left out when zero, so older routers and chunks ignore them.

Not chosen: requiring a disk's full size free, which sparse disks don't need, and counting
written bytes, which an agent can grow past at any moment.

## ADR-086 Chunks take turns with node state (2026-12-22)

A Deployment chunk's state directory was named after its pod, and a pod gets a new name every
rollout, reschedule or eviction. Nothing removed the old directory, so each rollout left one
on every node, image cache included, until the disk filled. A rollout also started a new chunk
before stopping an old one, so it needed a node with room for one more chunk.

- **Slots.** A Deployment chunk claims a free `slot-N` under `chunk.stateDir` with a file lock
  that dies with its process. A restarted chunk (same pod) takes the slot it held and keeps its
  agents; a slot another chunk left is cleared (its agents were handed on when it stopped)
  except the image cache. A node holds at most as many slots as
  chunks it ran at once. The chunk's cluster identity is still its pod name.
- **Stop before start.** Chunks roll with `maxSurge: 0, maxUnavailable: 1`: one hands its
  agents on and stops, then its replacement starts, often reusing its slot. Capacity dips by one
  chunk; a scaled pool's headroom covers it.
- **Migration.** Directories from before slots are removed once their daemon stops answering on
  its socket and they have been idle for 10 minutes, so a chunk still running from the previous
  release keeps its state.

Not chosen: pinning chunks to nodes (a StatefulSet's pods are not tied to nodes, and a DaemonSet
gives up scaling), and sweeping by the cluster's leases (a chunk would need the store before it
knows its own directory).

## ADR-087 An agent's startup command (2026-12-23)

A caller wanting a server always up in its agent had to start it after every boot, and know
when a boot had happened.

- **`spec.command`** on the Agent, not the class: a program and its arguments started as an
  ordinary background process, so it lists, logs and journals like one from `process_start`.
- **Fresh starts only.** A boot runs it; a restore from memory, a thaw and an in-place snapshot
  don't, since the process is still there. A warm slot booted fresh runs it when claimed; one
  restored from a snapshot doesn't.
- **Once, never fatal.** It is not restarted when it exits, and one that can't start leaves the
  agent running. A change applies at the next fresh start.
- **For the agent's life.** Unlike other background processes it has no 24h limit, as a
  container's main process has none.
- **Not activity.** It doesn't keep the agent awake or move `last_activity`. A long-running
  server would otherwise make the idle timeout meaningless. Calls and port traffic that reach
  it still count. The mark is listed as `command: true` and kept by a memory restore. Processes
  parked by an older version are matched once, by program and arguments, on their first
  restore.

Not chosen: a restart policy for it (a supervisor inside the command does that), and putting it
on the class, which would make it part of what a warm slot fixes at boot.

## ADR-088 Image pull policy, as for pods (2026-12-23)

A node pulled a reference once and served its cache from then on, so a tag pushed again never
reached new agents on that node. Agents and classes now set `imagePullPolicy`, with the values
and defaults of a pod's:

- **`IfNotPresent`** serves the cache; the default for a versioned tag.
- **`Always`** asks the registry on every fresh start what the tag names for this node's
  architecture, and pulls only when that differs from the cache. A registry that can't answer
  fails the start. The default for `:latest` or no tag; a `@sha256:` reference is never asked.
- **`Never`** serves only the cache and fails when the image isn't in it. A private image needs
  its registry to prove access, so `Never` refuses one.
- **Resumes.** A memory restore keeps the cached image, since its processes run on those files.
  If the restore fails, the fresh start that follows applies the policy.
- **Warm slots** apply the class's policy when they boot; an agent with another policy boots
  its own.

Not chosen: checking cached tags on a timer, which serves a moved tag for up to the window and
starts silently on a stale image when the registry is down.

## ADR-089 Warm pools count across a cluster's pool, and stop when unused (2026-12-23)

A class's `warmPool` was booted on every chunk, so its cost grew with the pool: 2 on 12 chunks
was 24 sandboxes. Placement already sends a create to a chunk with a free slot, so a slot on
every chunk added nothing. And a pool was refilled forever, even when nobody used the class.

- **In a cluster, `warmPool` is the class's total** across the chunks of its pools, like a
  Deployment's `replicas`. A single daemon keeps it all, as before.
- **Routers split it** in the lease answer each chunk already gets (`warmShares`). Eligible chunks
  are live, not stopping, in a pool the class's tenant may use, and match its placement. They
  rank by a hash of the class and chunk: the top `N mod k` get one more than `N / k`. Every router
  computes the same split, classes land on different chunks, and a chunk joining or leaving moves
  only its own slots.
- **`warmIdleAfter`**, a positive duration, stops a class nobody wants. Chunks report when they
  last saw each class wanted (a claim, or a create that could have used a slot and found none),
  kept with the chunk's row as `warm_wanted`. Routers take the latest of those and the class's
  `metadata.updatedAt`, which a router stamps when the spec changes. Past the window every share
  is 0. Any claim or miss on any chunk brings the pool back on the next renewals.
- **Restarts don't bring idle pools back.** A restarted chunk reports nothing for a class until a
  real claim or miss. A new or edited class gets a full window from its `updatedAt`.
- **Compatibility.** A chunk with no split from its router (an older router, or no answer yet)
  keeps each class's whole `warmPool`, and with `warmIdleAfter` idles it from its own claims and
  misses. One answer without a split keeps the last split. An older chunk ignores the split.
- **The change in meaning** is for clusters only: one that sized `warmPool` per chunk keeps fewer
  warm sandboxes after the upgrade until it raises the number.

Not chosen: per-chunk sizes and idling (cost grows with chunks, and a miss re-arms only its own
chunk), a controller storing per-chunk targets (a loop and a table for what the lease carries),
and a separate scope field (`replicas` semantics are what users expect). RFC-0018 has the design.

## ADR-090 IP networks as grant hosts (2026-12-23)

A grant's `host` was compared as a string, so `1.1.1.0/24` never matched a connection to an
address in it, and `::ffff:1.1.1.1` never matched `1.1.1.1`.

- **Addresses and networks.** A host that parses as an address or `address/length` covers every
  address in it. IPv4 compares as IPv4-mapped IPv6, so both spellings match and `::/0` covers IPv4 too. Layers meet at the
  narrower of two nested networks.
- **Addresses only.** It doesn't cover names, so a resolver never answers a name because of it.
  The agent's resolver never asks upstream for an address written as a name, whose answer would
  otherwise be stored against that address's grant. Bits past the length are ignored.
- **By destination.** Transparent egress checks the destination address after the names, so a
  connection reached through any name is covered. A claimed name (SNI, `Host`) that resolves
  elsewhere doesn't undo that. The proxy still decides by the host the client asked for.
- **Checked when written.** A host written like an address (`/`, `:`, brackets, a zone, or only
  digits and dots) that doesn't parse as one (`1.1.1.0/33`, `010.0.0.1`) is refused when
  an Agent, AgentClass or Policy is written (by the router, in a cluster). A stored policy or an operator's preset with one
  still applies, and that host matches nothing, so an upgrade never stops an agent or a daemon.
  Internal addresses stay unreachable whatever the network.

Not chosen: a separate `cidr` field (a host already names a destination), and a new dependency
for parsing (std's address types and a mask do it).

## ADR-091 Warm slots of one save share one download (2026-12-26)

ADR-075 had each slot restored from `warmFrom` download the whole snapshot, so a pool of N
downloaded it N times, and once more for every refill.

- **One per pool.** A chunk keeps the class's downloaded tar, tagged with the save it came from
  and the agent it is sealed for. A slot of the same save installs from it; slots booting
  together wait for one download.
- **Let go with the pool.** A new save replaces it; a class that drops `warmFrom` or its pool
  lets it go. A slot still installing keeps the file until it is done.
- **Seen.** `basera_warm_source_downloads_total` counts downloads.

Not chosen: sharing the unpacked files between slots (each restore writes into its own), and
skipping the per-slot source check (it is how a new save is noticed).

## ADR-092 Activity is work, not an open handle (2026-12-29)

ADR-047 counted a running supervised process and an open session as activity at every sample.
An agent whose only activity was `sleep infinity`, or a tunnel nobody used, was active for ever:
it never froze or suspended, and a platform pausing by `last_activity` never paused it.

- **Calls.** A call counts while it runs and when it ends, as before. A proxied request counts
  until its response ends, so a long streamed response (server-sent events) still counts open.
- **Streams.** A pipe attach, port tunnel, terminal or upgraded proxied connection counts only
  while bytes move through it, touched at most once a second (or half the idle timeout). Anything
  the client sends thaws a frozen agent, without holding up the stream. A suspend still ends pipe
  attaches and tunnels (close 1001, `agent suspended`); terminals and proxied connections end
  with the sandbox.
- **Processes.** Each sample compares the sandbox's CPU and gateway bytes with its previous one:
  more than `[metrics] active_cpu` (50m, never zero) averaged, or any bytes, is activity, process
  or not. A sample less than a second (or half the idle timeout) after the last waits for the
  next; the first after a start sets the baseline, since the start counted already. Keepalives
  (WebSocket pings, SSH `ServerAliveInterval`, an app's own pings) are bytes too, so they count.
- **Parking.** The idle timer follows the same activity, and the reaper reads the counters again
  before parking, so work since the last sample is never missed. Where a suspend can't keep
  memory (a runtime without memory checkpoints, or an agent holding devices), a running process,
  terminal or pipe-attach program counts as activity at every sample and holds off parking, as
  before. Where it can, a quiet one parks and comes back with the agent; only a failed
  checkpoint ("checkpoint failed; stopping instead") stops it.

Not chosen: a per-process CPU reading (the runtime reports the sandbox's), and closing silent
streams at freeze (the client would lose a session that a thaw keeps).

## ADR-093 Egress routes through an upstream proxy (2026-12-30)

Some traffic must leave through an upstream proxy: a corporate forward proxy, or a gateway that
audits calls or adds credentials. Such a gateway often needs to know which agent is calling, and
agents on one node share its address.

- **Operator names upstreams, specs pick hosts.** `[egress.upstreams.<name>]` holds an address
  and optional `agent_header` and `tenant_header`; `egressRoutes` on an AgentClass, or on an
  Agent replacing its class's, sends hosts to one by name. A spec can't point traffic at an
  address of its choosing.
- **After the decision.** A route applies to a connection the grants already allow, matched on
  the name it was allowed by. Internal hosts stay refused (RFC-0017 invariants 3 and 4); a
  routed name the daemon can't resolve is left to the upstream, as nodes behind a proxy often
  have no outside DNS.
- **CONNECT, with identity.** The gateway opens `CONNECT host:port` to the upstream with the
  agent's current name (a warm slot's is its claimer's) and tenant in the configured headers.
  Plain HTTP goes in absolute form, as forward proxies expect. The gateway writes those headers
  and drops any the agent sent under the same names, so it can't forge them.
- **Fails closed.** An unknown, refusing or unreachable upstream fails the connection and is
  journalled; a routed host never falls back to going out directly.
- **TCP in both modes.** Proxy mode routes `CONNECT` and plain HTTP; transparent mode routes
  every TCP connection. UDP isn't routed.

Not chosen: an upstream address in the agent's spec (an agent could reach any internal proxy),
and PROXY protocol TLVs for identity (common gateways drop them).

## ADR-094 One agent can't take the daemon's file descriptors (2026-12-30)

Every agent on a node reaches the same daemon through its sockets. A sandbox could open
connections in a loop, each holding a daemon file descriptor until a timeout, and use up the
descriptors every other agent on the node needs.

- **Ports socket.** At most 64 connections per agent wait for their hello, and each waits 1 s
  (a real dial-back sends it at once). Past the cap a new connection is closed at once.
- **Egress.** At most 256 connections per agent at once, proxied and transparent together (each
  holds two descriptors), and 256 UDP flows (down from 1024; each holds one). A proxied request's
  head must arrive within 10 s.
- **Accepting survives errors.** An accept that fails, such as when descriptors run out, pauses
  100 ms and goes on, instead of leaving that agent's socket dead.
- **Sizing.** One agent holds at most about 850 descriptors this way (64 + 2 × 256 + 256). The
  daemon raises its open-file limit to the hard limit at start (systemd's soft limit is 1024);
  the hard limit should cover the agents a node runs.

Not chosen: a single daemon-wide limit, which one agent could still fill for the rest.

## ADR-095 A sandbox sees no host disk through its sockets (2026-12-30)

An agent's run directory (pid 1's binary, its sockets, `resolv.conf`) and its egress socket
were bind-mounted from the node's disk. `df` inside a sandbox showed the size and use of a disk
every agent on the node writes to.

- **A tmpfs per run directory.** Mounted on the host where the directory was, mode 0700 as
  before, so the sandbox's spec is unchanged and older checkpoints restore. Rebuilt at every
  start and restore, unmounted after a checkpoint and on delete. Its limit is pid 1's largest
  binary plus 4 MiB; it holds what is written, about 1 MiB.
- **One small tmpfs for egress sockets**, mounted when the daemon starts.
- Both need root. Without it the directories stay on disk, as before.

Not chosen: moving the sockets into the sandbox (the spec would change, and checkpoints taken
before wouldn't restore).


## ADR-096 Only pid 1 takes a restored sandbox's control channel (2026-12-30)

The daemon drives a gVisor sandbox's pid 1 over its control socket, and took the first
connection after every start and restore. After a restore every process of the agent resumes
with pid 1, so a root process dialling the socket could be taken instead: it saw the daemon's
requests and could answer them.

- **A token per connection.** The daemon sends pid 1 a random token (`ToInit::Token`) each time
  it takes its connection; pid 1 keeps it in memory only.
- **Proven after a restore.** A reconnecting pid 1 opens with `Hello{token}`. The daemon takes
  only the connection whose first frame carries a token it holds, gives each 1 s and at most 8
  at once, closes the rest, and sends a new token. It keeps the one pid 1 proved itself with
  too, since a checkpoint may catch pid 1 before it reads the new one.
- **Carried by the checkpoint.** The token is stamped with each checkpoint, where no sandbox can
  read it, so a restore, fork or warm slot on any node finds it.
- **Pid 1 is not dumpable**, so other uid-0 processes can't read the token from its memory.
- **Older checkpoints** have no token: their pid 1 may not know the frames, so the first
  connection is taken, as before, until the agent's next fresh start.
- **Mixed versions.** Pid 1 never waits for a token, and older daemons skip the hello.

Not chosen: checking the peer (every connection out of a gVisor sandbox comes from the same host
process), a token in `init.json` or the environment (readable by any root process), and hiding
the socket from other processes (needs `CAP_SYS_ADMIN` and a mount namespace for children).

## ADR-097 Chunks upload large snapshots in parts (2026-12-31)

Chunks hold no store credentials (ADR-039): a router presigned one `PUT` per snapshot, and S3
takes at most 5 GiB in one `PUT`. An agent with more than that in its files couldn't be
suspended, backed up, snapshotted or forked.

- **A grant beside the URL.** Wherever a router presigns a snapshot upload, it also signs a grant
  for that one key, with a key derived from the router key, valid for 2 hours. Stores that take
  any size in one `PUT` (the local store) get none.
- **The chunk decides.** A snapshot over 1 GiB goes up in parts, since its size is known only
  once it's packed. With the grant the chunk asks its router to start an upload, for a URL per
  part, and to join the parts; the router does each with its credentials, for that key only.
- **Parts.** At least 64 MiB, sized for at most 1,000 parts, 4 at a time, each streamed from its
  range of the file and retried on its own with a fresh URL. A part that still fails aborts the
  upload. A failed join doesn't: it may still finish in the store.
- **Compatible both ways.** A router sends a chunk the grant in a header, which older chunks
  ignore; older routers send none, and the chunk uploads in one `PUT` as before.
- **Claims last as long.** A named snapshot's claim is stale only once its grant has expired, so
  a slow upload isn't overtaken by the next snapshot of the same agent.
- **Leftover parts.** A node killed mid-upload, or a failed join, leaves parts behind: a bucket
  lifecycle rule aborts incomplete uploads.

Not chosen: presigning every part up front (the size isn't known when two of the four uploads
are asked for, and late URLs would expire), streaming uploads through the router (every byte
twice, and disk on a stateless router), splitting a snapshot into objects of at most 5 GiB (a
new storage format), and giving chunks credentials.

## ADR-098 A snapshot or fork keeps a running agent's sandbox (2026-12-31)

A named snapshot or fork of a running gVisor agent checkpointed it, which stopped the sandbox,
packed it, and restored it in place. Every open terminal, command stream and interpreter session
of the agent ended, and the agent stood still for the checkpoint, the packing and the restore.

- **Kept, paused.** The sandbox is paused, checkpointed with `--leave-running` and stays paused
  while its files are packed, so its memory and files match; then it runs on. Nothing is
  restored in place.
- **Sessions carry on.** Any checkpoint ends every host connection the sandbox holds, the
  control channel too. The daemon expects that end instead of taking it for a death, listens
  again, takes pid 1's connection when it proves itself with its token (ADR-096), and moves
  every session onto it with the same routes and command ids. Input sent meanwhile waits for
  that connection, and a program that ends meanwhile is still seen to end.
- **Finished either way.** The capture runs to the end even if its caller goes away, so a
  sandbox is never left paused.
- **Still ended:** pipe attaches, tunnels and open connections through the gateway, which reach
  out of the sandbox, as before.
- **Fallback.** An agent with a display, or whose pid 1 has no token (restored from an older
  checkpoint), is checkpointed and restored as before, and so is one whose kept checkpoint fails
  (a runsc too old for `--leave-running`). If pid 1 doesn't come back within 15 s, its sessions
  end as with its death.
- Suspending, parking, draining and upgrading still stop the sandbox.

Not chosen: reconnecting sessions after a restore in place (the agent would still stop for the
packing and the restore, about 1.8 s against 0.2 s measured for 430 MB).

## ADR-099 A gVisor sandbox over its memory loses one process, not itself (2027-01-01)

Basera's memory watch (ADR-057) kills a leaf's largest host process. For a gVisor sandbox those
are its Sentry, its gofer, and a pair of stub processes per address space, which hold the
workload's memory. The largest was a stub or the Sentry, and killing the Sentry, or a stub it
can't lose, ended the whole sandbox: one dev server's build out of memory killed every other
process of the agent.

- **Pid 1 picks.** The daemon sends `Reclaim`; pid 1 kills the largest process it can see
  (never itself, nor one of its own helpers such as the egress relay, nor one with
  `oom_score_adj` -1000) and answers with what it killed. The workload sees an ordinary OOM kill
  of one process, and a command killed so says `oom_killed` in its result.
- **Outside as a backstop.** One request at a time. While pid 1 killed something and the leaf
  stays over `memory.high`, it is asked again a second later, up to three times. A sandbox with
  nothing to kill, one whose pid 1 doesn't answer, one three quarters of the way to `memory.max`
  for half a second, or seven eighths of the way at all, is killed from outside as before.
- **Only to a pid 1 that has it.** An older pid 1 drops the connection over a request it can't
  parse, so a checkpoint's stamp says whether its pid 1 has it; fresh starts do.

Not chosen: killing a stub from the host (which stub, and whether the Sentry survives it, isn't
stable), and headroom above the limit alone (the workload would still meet the watch first).

## ADR-100 A sandbox's hostname resolves (2027-01-01)

A sandbox is named by its spec, but no `/etc/hosts` line named it, so looking it up failed:
Java's `InetAddress.getLocalHost()`, Erlang's distribution and other tools that resolve their own
host name. Docker names it in the `/etc/hosts` it writes.

- **Pid 1 names it.** At start, and after each reconnect (a restore), pid 1 adds
  `127.0.1.1 <hostname>` to `/etc/hosts` unless a line names it already. Its line carries a mark,
  so a fork, restored under a name of its own, replaces its source's line and never an image's.
- **Only in a root of its own.** The write goes to the sandbox's own layer. An agent without an
  image has the host's `/etc` bound in, so its pid 1 never writes there.
- A sandbox restored from a checkpoint older than this keeps its old pid 1, and its hostname
  resolves from its next fresh start.

## ADR-101 An unprivileged gVisor agent's /tmp is bounded (2027-01-01)

An agent without root gets a tmpfs at `/tmp`, held in its memory and counted against its limit,
with no size of its own. A build that wrote large temporary files reached the limit with no
process using much memory. Killing processes frees nothing there (ADR-099), so the sandbox was
killed whole.

- **Half the limit.** `/tmp` holds at most half the agent's memory limit, in whole MiB and at
  least 16 MiB. A write past it fails with `ENOSPC` in the sandbox, as a full disk would.
- **Only with a limit, only without root.** An agent without a memory limit keeps an unbounded
  `/tmp`; a root agent's `/tmp` is on its root disk.
- **Restores match.** gVisor restores only over the mounts a checkpoint had, so the bound is
  stamped on each checkpoint and restored as it was, even after the agent's memory changed, until
  its next fresh start. A checkpoint from before the bound restores unbounded. A release from
  before the bound can't restore a bounded checkpoint, as with `run_read_only`.

## ADR-102 A gVisor command's output keeps pace with its reader (2027-01-01)

pid 1 read a command's output as fast as it came and sent it on. The daemon queued what the
reader hadn't taken, without a bound. A command that wrote fast to a slow reader grew the daemon's
memory, and its `timeout_ms` didn't fire while the daemon waited on the reader. The exit then
waited behind everything queued, for minutes or for good.

- **A window.** pid 1 sends at most 1 MiB of a command's output that the daemon hasn't passed on,
  then stops reading its pipes, so the command blocks on its writes as with a slow pipe. The
  daemon credits the bytes back (`consumed`) as the reader takes them, or as they arrive when
  nothing streams.
- **The deadline doesn't wait.** It fires whatever the reader does. Output queued then goes only
  where the reader has room, and is credited, so the exit follows the kill.
- **The stream's own queue is small.** A streamed exec holds 16 chunks on the way to its reader.
- **Only for a pid 1 that has it.** The checkpoint stamp says so (`flow`). A sandbox restored from
  an older checkpoint reads as before until its next fresh start. A command kept across a
  checkpoint starts with fresh credit, since what the old daemon held went with it.

## ADR-103 A gVisor agent's /dev/shm follows its memory limit (2027-01-01)

`/dev/shm` was 64 MiB, the size Docker defaults to. Shared memory past it crashed the writer
with `SIGBUS`: a PyTorch DataLoader with workers, a browser's tabs, or Python's `shared_memory`
in a 4 GiB agent.

- **A quarter of the limit.** `/dev/shm` holds a quarter of the agent's memory limit, in whole
  MiB and at least 64 MiB, root or not: it is memory either way. A write past it fails with
  `ENOSPC`. Not half: killing processes frees none of it, so with `/tmp`'s half (ADR-101) a full
  pair still leaves processes room under the limit.
- **Without a limit, 64 MiB**, as before.
- **Restores match.** As with `/tmp` (ADR-101), the size is stamped on each checkpoint
  (`shm_size`) and restored as it was. A checkpoint from before it restores at 64 MiB. A
  release from before it can't restore a checkpoint with a larger one.

## ADR-104 A Light agent has a /dev/shm (2027-01-01)

A Light agent's root had no `/dev/shm`, so `shm_open` and `sem_open` failed with `ENOENT`, and
with them Python's `multiprocessing` locks, queues and pools.

- **A tmpfs, as `/tmp` is.** `nosuid,nodev,noexec`, mode 1777, at most 512 MiB. Its pages are
  charged to the agent's memory cgroup, so the agent's limit bounds it too.
