# Architecture

This page describes what exists in the code today. The full design is in
[RFC-0001](rfcs/0001-core-model.md), and [PLAN.md](PLAN.md) says which milestone adds what.

## Crates (as of M3)

| Crate | Role |
|---|---|
| `basera-core` | Validated names (`TenantId`, `AgentName`), `Phase` and its transition table, `DesiredState`, `Tier`, `Isolation`, policy rule types. No I/O. JSON Schema derives behind the `schema` feature. |
| `basera-api` | Wire types: the object envelope, `ObjectMeta`, built-in kind specs (`AgentSpec`, `AgentStatus`, `ResourceDefinitionSpec`), watch and journal events, `ApiError`. |
| `basera-store` | SQLite: the `resources` table, the append-only `events` journal, migrations, live event broadcast. |
| `basera-server` | The generic resource API: kind registry, handlers, `status` and `events` subresources, SSE watch. |
| `basera-platform` | Driver traits (`Isolator`, `Snapshotter`, `NetPolicy`, `FsPolicy`), capability types, `HostReport`, stubs for systems without a backend. |
| `basera-linux` | Linux host probes. The Light and gVisor drivers land here in M2 and M3. |
| `baserad` | Daemon: configuration, logging, opens the store, serves everything on a private Unix socket. |
| `basera-cli` | The `basera` binary: `doctor`, `api-resources`, `apply`, `get`, `delete`, `events`. |

Dependencies point one way: binaries → server → store → api → core. The core never depends on an
OS crate.

## Request path

```mermaid
flowchart LR
    CLI["basera CLI"]:::star -->|"HTTP over 0600 socket"| H["handler<br/>resolve kind · tenant from principal"]:::cp
    H --> V["validate spec<br/>JSON Schema + kind rules"]:::cp
    V --> T[("one transaction<br/>resource row + journal event")]:::store
    T -->|"broadcast"| W["watch streams"]:::cp
    T -.->|"catch-up and lag recovery"| W

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

1. **Resolve.** The handler finds the kind by `(group, plural)` and checks the version is served.
2. **Tenant.** Tenant-scoped kinds use the principal's tenant; platform-scoped kinds need a platform
   admin. A body naming another tenant is refused (`403 tenant_mismatch`).
3. **Validate.** The spec is checked against the version's JSON Schema. Kind rules then apply:
   - an `Agent` name must be a DNS label, and a new agent starts in `Phase::Created`;
   - a `ResourceDefinition` must be named `{plural}.{group}`, can't use the reserved `basera.dev`
     group, and must have valid version names and compilable schemas;
   - a group can't serve one kind under two plurals.
4. **Write.** The store writes the row and its journal event in one transaction, and the event's
   global `seq` becomes the object's `resourceVersion`. A stale `resourceVersion` returns `409`. A
   spec change bumps `generation`; a status change doesn't.
5. **Watch.** Watchers subscribe to the broadcast *before* reading history, then drop anything at or
   below the last `seq` they sent. If the broadcast lags, they re-read from the journal, so a slow
   watcher can't miss an event. A watch ends as soon as its client goes away.

**Concurrency.** Definition writes and deletes hold a definitions lock exclusively, and object
writes hold it shared, so a kind can't be redefined or deleted while an object of it is being
written.

**Limits.** Request bodies are capped at 1 MiB. Lists and journals return at most 1000 items per
page, with a `continue` token for the next page.

## Agents and tools

An agent is a record until something calls one of its tools. Then the agent manager
(`basera-server/src/agents`) does the following:

1. **Resolves the runtime:** `Agent.spec.class` → `AgentClass` → `RuntimeClass` → a driver. It
   refuses access-control runtimes (Light) for any tenant but `host.owner_tenant`.
2. **Builds the policy layers:**
   - platform: `basera_policy::platform_default()`;
   - tenant: the tenant's `Policy` named `default`;
   - agent: `Agent.spec.policy`, or else `AgentClass.spec.policy`.
3. **Creates the sandbox** on the workspace `state_dir/workspaces/<tenant>/<uid>` and records
   `Created → Running`, or `Suspended → Resuming → Running`.
4. **Parks the agent when idle.** After `idleTimeout` without calls, and with no background
   process running, it stops the sandbox and records `Suspending → Suspended`. The next call
   resumes it.
5. **Scrubs on deletion.** It stops the sandbox and removes the workspace, so a recreated agent
   starts empty.

After a daemon restart, agents that were running are marked suspended, because their sandboxes
are gone.

The 14 tools are served at `POST /apis/basera.dev/v1alpha1/agents/{name}/tools/{tool}`, and their
JSON is defined once in `basera_api::tools`.

| Tools | Where they run |
|---|---|
| `exec`, `process_*`, `interpreter_run` | Inside the sandbox, through the runtime |
| `fs_*` | In the daemon, against the workspace through a `cap-std` directory handle (no `..`, absolute or symlink escapes), after a check against the agent's effective policy |

`GET .../tools` lists only what the agent's runtime supports. `exec?stream=true` streams output as
server-sent events. Every call is journalled as `tool_call` and `tool_result`. A denial Basera
observes is journalled as `policy_denied`, naming the layer that refused.

## The Light tier

```mermaid
flowchart LR
    D["baserad"]:::cp -->|"fd 3: init request"| I["basera-exec --init<br/>pid 1 in new user mnt net pid uts ipc ns"]:::dp
    D -->|"fd 3: exec request"| E["basera-exec"]:::dp
    E -->|"setns into the init's namespaces"| C["child"]:::dp
    C -->|"no_new_privs · seccomp · 3 x Landlock · execve"| P["the program"]:::star

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

**The agent's root** is a tmpfs holding:
- read-only binds of `/usr`, `/bin`, `/sbin`, `/lib*` and `/etc`;
- a few devices;
- a fresh `/proc` and `/tmp`;
- the workspace at `/workspace`.

Nothing else of the host exists inside: not the daemon's socket, not its state directory, not
`/home`.

**The network namespace** has only loopback. The way out is the egress gateway (ADR-023). A relay
on `127.0.0.1:3128` inside the namespace forwards to a per-agent HTTP proxy in the daemon. The
proxy checks the host against the agent's allowlist, refuses internal addresses, and journals the
decision. **Commands** run as uid 0 inside the user namespace,
which maps to the daemon's own uid outside. The seccomp denylist blocks mount, namespace,
ptrace, BPF and kernel-administration calls.

**Policy layers.** Each layer is one Landlock ruleset, so the kernel computes platform ∩ tenant ∩
agent. Read grants never imply execute (ADR-021).

**Limits.** When the host delegates a cgroup v2 subtree, each agent gets a leaf with `cpu.max`,
`memory.max` and `pids.max`. Timeouts kill the program's whole process group.

## Store

| Table | Holds |
|---|---|
| `resources` | Current state, keyed by `(tenant, api_group, kind, name)`. Platform kinds use tenant `''`. |
| `events` | The journal. A global `seq`, a gapless per-uid `object_seq`, and the full object snapshot for resource writes. Triggers reject UPDATE and DELETE. |

Pragmas: WAL, `synchronous=FULL`, and on macOS `fullfsync` (ADR-014). Migrations are embedded SQL
tracked in `PRAGMA user_version`. A database newer than the binary refuses to open.

Deleting an object removes its row and appends a `deleted` event carrying its last state. Its
journal stays readable through `.../events?uid=<uid>`, scoped to the same tenant, kind and name.

## Host probes

`basera doctor` and `GET /doctor` return the same `HostReport`. Each probe makes the real call and
reports what happened (ADR-011):

| Probe | How |
|---|---|
| landlock | `landlock_create_ruleset(NULL, 0, LANDLOCK_CREATE_RULESET_VERSION)` |
| seccomp | `seccomp(SECCOMP_GET_ACTION_AVAIL, 0, SECCOMP_RET_KILL_PROCESS)` |
| cgroup-v2 | The cgroup2 mount from `/proc/self/mountinfo`, our cgroup from `/proc/self/cgroup`, then whether that directory is writable |
| user-namespaces, network-namespaces | `unshare()` in a forked child |
| runsc, runsc-checkpoint | `runsc --version`, `runsc help checkpoint` |
| kvm | Opens `/dev/kvm` read-write |
| ebpf | Reads `kernel.unprivileged_bpf_disabled`. Reported only. |

## Configuration

Defaults, then `/etc/basera/basera.toml` (or `--config`), then `BASERA_<SECTION>__<KEY>` variables
(ADR-016). Unknown keys are rejected.

## Control socket and state

The daemon runs with `umask 077`, so `basera.db` and its WAL files are `0600`. The state directory
and the socket's directory must belong to the daemon's uid; any group or other access is removed.
The socket is `0600`, and connections whose `SO_PEERCRED` uid differs from the daemon's are refused. Until M5, whoever can open the socket acts as the host owner (ADR-013).
