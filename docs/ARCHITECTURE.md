# Architecture

This is the high-level design of what exists in the code today. The reasoning behind it is in
[RFC-0001](rfcs/0001-core-model.md) and [DECISIONS.md](DECISIONS.md). [PLAN.md](PLAN.md) says
which milestone adds what. To extend Basera, read [EXTENDING.md](EXTENDING.md).

Diagram colours are the same throughout:

| Colour | Meaning |
|---|---|
| Indigo | Management: the daemon's API, the manager and its decisions |
| Teal | Agents at work: sandboxes and the processes inside them |
| Gold | External, or the one critical hop in a flow |
| Slate | Persistent state |

## 1. System context

```mermaid
flowchart LR
    subgraph clients["Clients (any language)"]
        CLI["basera CLI"]:::cp
        MCP["MCP client<br/>Claude Code · Cursor · ..."]:::cp
        HTTP["your program<br/>HTTP over the socket"]:::cp
    end
    subgraph daemon["baserad (one per host)"]
        API["resource API<br/>/apis/..."]:::cp
        MGR["agent manager<br/>warm pools"]:::cp
        GW["egress gateway<br/>one per agent"]:::cp
        DB[("SQLite<br/>resources + journal")]:::store
    end
    subgraph sandboxes["sandboxes: Light or gVisor"]
        A1["agent demo<br/>/workspace"]:::dp
        A2["agent researcher<br/>/workspace"]:::dp
    end
    NET(("internet")):::star

    CLI -->|"0600 Unix socket"| API
    MCP -->|"stdio · basera mcp"| CLI
    HTTP -->|"0600 Unix socket"| API
    API --> DB
    API --> MGR
    MGR -->|"basera-exec or runsc"| A1
    MGR -->|"basera-exec or runsc"| A2
    A2 -->|"relay 127.0.0.1:3128"| GW
    GW -->|"allowlisted hosts only"| NET

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

- **The daemon** runs as an ordinary user, or as root where it runs gVisor sandboxes. It owns one
  SQLite file and one Unix socket that only its own uid can open.
- **Clients** talk HTTP over that socket. `basera mcp` is a stdio bridge for MCP clients. Nothing
  else needs to be installed.
- **Agents** are records. A sandbox exists only while an agent has work, and the record, its
  workspace and its journal outlive the sandbox.

## 2. Crates

```mermaid
flowchart LR
    CLI["basera-cli<br/>basera binary"]:::cp --> D["baserad<br/>config · bootstrap · socket"]:::cp
    D --> S["basera-server<br/>API · agents · tools · egress"]:::cp
    S --> ST["basera-store<br/>SQLite · journal"]:::store
    S --> PL["basera-platform<br/>driver traits"]:::cp
    S --> PO["basera-policy<br/>layers · wire format"]:::cp
    D --> LX["basera-linux<br/>probes · Light and gVisor runtimes"]:::dp
    S --> IM["basera-image<br/>OCI pull · unpack"]:::dp
    LX --> PL
    LX --> PO
    LX -.->|"spawns"| EX["basera-exec<br/>helper binary"]:::star
    EX --> PO
    ST --> API["basera-api<br/>wire types · tool catalogue"]:::cp
    S --> API
    API --> CORE["basera-core<br/>names · phases · rule types"]:::cp
    PL --> CORE
    PO --> CORE

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

| Crate | Role |
|---|---|
| `basera-core` | Validated names (`TenantId`, `AgentName`), `Phase` and its transition table, `DesiredState`, `Tier`, `Isolation`, and policy rule types. No I/O, and it builds everywhere. |
| `basera-api` | Wire types: the object envelope, built-in kind specs, the 20-tool catalogue, the display protocol, and watch and journal events. JSON Schemas are generated from these types. |
| `basera-store` | SQLite: the `resources` table, the append-only `events` journal, migrations, and a live event broadcast. |
| `basera-policy` | Validates policy layers, intersects them, answers "is this allowed", and defines the request format `basera-exec` reads. |
| `basera-platform` | The driver traits (`Isolator`, `Snapshotter`, `NetPolicy`, `FsPolicy`), capability types, the Python interpreter protocol, and `HostReport`. |
| `basera-linux` | Host probes, the Light runtime (which drives `basera-exec`), the gVisor runtime (which drives `runsc`), and per-agent cgroups with the memory watch (section 7d). |
| `basera-image` | Pulls OCI images from registries, unpacks them into root filesystems (ADR-034), and adds what images leave to a runtime: `/etc/hosts` and the agent user (ADR-059). |
| `basera-exec` | The policy helper. Small, synchronous, single-threaded. It applies namespaces, seccomp and Landlock, then `execve`s. |
| `basera-server` | The generic resource API, the agent manager and its warm pools, the tool endpoints, file tools, background processes, the egress gateway, the gateway listener and the chunk side of cluster mode. |
| `baserad` | The daemon: configuration, logging, bootstrap defaults, and the private socket. |
| `basera-cli` | The `basera` binary, including `up` (a per-user daemon), `mcp`, `bench` and `router`. |
| `basera-cluster`, `basera-router`, `basera-snapshot` | Cluster mode: the Postgres store, the router and its controller, and snapshot stores. See §15. |

Dependencies point one way, from the binaries down to the core. Only `basera-linux` and
`basera-exec` contain Linux-specific code; everything else builds and tests on macOS and Windows.

## 3. Resource model

Everything is an object with `apiVersion`, `kind`, `metadata`, `spec` and `status`, served at
`/apis/{group}/{version}/{plural}[/{name}]`.

```mermaid
flowchart LR
    AG["Agent<br/>spec.class · state · policy"]:::cp -->|"spec.class"| AC["AgentClass<br/>runtimeClass · resources<br/>policy · env · idleTimeout"]:::cp
    AC -->|"spec.runtimeClass"| RC["RuntimeClass<br/>driver · minLandlockAbi<br/>status.capabilities"]:::cp
    RC -->|"spec.driver"| DRV["driver in baserad<br/>light"]:::dp
    POL["Policy default<br/>the tenant layer"]:::cp -.->|"narrows"| AG
    RD["ResourceDefinition<br/>your kinds"]:::star -.->|"registers"| REG["kind registry"]:::cp
    AG --> J[("journal<br/>per-agent history")]:::store

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

| Kind | Scope | Who writes it | Purpose |
|---|---|---|---|
| `Agent` | Tenant | user | A durable agent: class, desired state (`Running`, `Frozen` or `Suspended`), its own policy layer |
| `AgentClass` | Tenant | user, bootstrap (`default`) | A template: runtime class, resources, default policy, environment, idle timeout |
| `RuntimeClass` | Platform | bootstrap, admin | Names a driver; the daemon writes the driver's capabilities into `status` on every start |
| `Policy` | Tenant | user | One policy layer. The one named `default` is the tenant layer for every agent of the tenant |
| `ResourceDefinition` | Platform | admin | Adds a kind with a JSON Schema (section 9) |

`metadata` carries `name`, `tenant`, `uid` (a UUIDv7, never reused), `generation` (bumped by spec
changes), `resourceVersion` (the journal `seq` of the last write), `labels`, `createdAt` and
`updatedAt`.

## 4. Resource API request path

```mermaid
flowchart LR
    C["client"]:::star -->|"HTTP over 0600 socket"| P["peer check<br/>SO_PEERCRED uid"]:::cp
    P --> H["handler<br/>resolve kind · tenant from principal"]:::cp
    H --> V["validate<br/>JSON Schema + kind rules"]:::cp
    V --> T[("one transaction<br/>resource row + journal event")]:::store
    T -->|"broadcast"| W["watch streams"]:::cp
    T -.->|"catch-up and lag recovery"| W
    T -->|"broadcast"| M["agent manager<br/>reacts to deletes and suspends"]:::cp

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

1. **Resolve.** The handler finds the kind by `(group, plural)` and checks the version is served.
2. **Tenant.** Tenant-scoped kinds use the principal's tenant. Platform-scoped kinds need a
   platform admin. A body naming another tenant is refused (`403 tenant_mismatch`).
3. **Validate.** The spec is checked against the version's JSON Schema, then kind rules apply. An
   `Agent` name must be a DNS label. A `ResourceDefinition` must be named `{plural}.{group}`, can't
   use the reserved `basera.dev` group, and can't change its kind or scope.
4. **Write.** The row and its journal event go in one transaction, and the event's `seq` becomes
   the object's `resourceVersion`. A stale `resourceVersion` returns `409`.
5. **Watch.** `?watch=true` streams server-sent events. Watchers subscribe before reading history
   and drop anything at or below the last `seq` they sent. A lagging watcher re-reads from the
   journal, so a slow one can't miss an event.

| Endpoint | Does |
|---|---|
| `GET /apis` | Discovery: every served kind, its plural, scope and versions |
| `GET .../{plural}` | List, paginated (`limit`, `continue`). With `?watch=true`, stream changes |
| `GET` / `PUT` / `DELETE .../{plural}/{name}` | Read, create or update (optimistic with `metadata.resourceVersion`), delete |
| `PUT .../{name}/status` | Status, platform admins and controllers only |
| `GET .../{name}/events` | The object's journal (`since`, `limit`, `watch`, `uid` for deleted objects) |
| `GET .../agents/{name}/tools` | The tools this agent's runtime supports, with input schemas |
| `POST .../agents/{name}/tools/{tool}` | Call a tool. `exec?stream=true` streams output |

**Concurrency.** Definition writes hold a definitions lock exclusively and object writes hold it
shared, so a kind can't be redefined or deleted mid-write. **Limits.** Bodies are capped at 1 MiB
(`413 too_large`, in the API's JSON) except `files/raw` and port traffic, which stream; pages hold
at most 1000 items.

## 5. Agent lifecycle

```mermaid
flowchart LR
    CR(["Created"]):::cp -->|"created Running<br/>or first call"| RU(["Running"]):::dp
    RU -->|"idleTimeout<br/>freeze in place"| FZ(["Frozen<br/>memory kept"]):::star
    FZ -->|"next call<br/>thaw in µs"| RU
    FZ -->|"suspendAfter<br/>release memory"| SG(["Suspending"]):::cp
    RU -->|"spec.state Suspended<br/>or no freezer"| SG
    SG --> SD(["Suspended<br/>files kept"]):::store
    CR -->|"restored from<br/>a snapshot"| SD
    SD -->|"next call"| RS(["Resuming"]):::cp
    RS --> RU
    RU -->|"sandbox failed"| FA(["Failed"]):::cp
    RS -->|"sandbox failed"| FA
    FA -->|"next call"| RS

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

Deleted is reachable from every phase except Suspending and Resuming, and is left out of the
diagram for clarity.

| Phase | Processes | Memory | Next call costs |
|---|---|---|---|
| Running | running | in RAM | the call |
| Frozen | paused (cgroup freezer, or SIGSTOP without a cgroup) | in RAM | a thaw, about 0.05 ms |
| Suspended | stopped | released | a new sandbox, about 5 ms; files intact |

- **`spec.state`** is what the owner wants. **`status.phase`** is what is true, and only the
  manager writes it. The store refuses any edge not in `Phase::can_transition_to`.
- **Start at create.** An agent created with `spec.state: Running`, or resumed by its owner,
  starts at once, so its first call finds it booted (section 5b). One suspended for idleness
  waits for a call.
- **Parking has two stages (ADR-026).**
  - After `idleTimeout` (default 1m) without activity (a call, bytes on a stream, or CPU or
    network use above `[metrics] active_cpu`), with no call in flight, the agent is frozen. A
    quiet background process, terminal or pipe-attach program holds this off only where a suspend
    would end it (no memory kept).
  - After `suspendAfter` frozen (default 1h), it's suspended.
  - Runtimes that can't freeze go straight to suspended.
- **Owner suspend** (`spec.state: Suspended`) parks a running or frozen agent and refuses calls
  with `409 agent_suspended` until it's set back to `Running`. A call the suspend cuts short
  answers the same.
- **Owner freeze** (`spec.state: Frozen`) freezes a running agent at once and refuses calls the
  same way; setting `Running` thaws it in place. It keeps its room until it is suspended: after
  its `suspendAfter` (as its spec has it when frozen), or sooner when a start on its node needs
  the room (warm slots go first, then the longest-frozen agents). A runtime that can't freeze
  suspends it at once, and an agent not running stays asleep. In a cluster a frozen agent is
  `Paused`: it holds its room on its chunk, and routers count it as running, until its chunk
  suspends it. Once it was suspended, setting `Running` starts it at once.
- **Delete** stops the sandbox and removes the workspace, so a recreated agent with the same name
  starts empty. A call the delete cuts short answers `404 not_found`. The journal stays readable
  by uid.
- **Daemon restart.** A clean stop first suspends agents on runtimes that checkpoint, so they keep
  their memory (ADR-035), and stops warm slots. At start, agents still marked Running or Frozen
  are marked `Suspended`, and one caught in `Resuming` is marked `Failed`.

## 5b. Starting: a warm slot, a restore or a boot

```mermaid
flowchart LR
    PUT["create"]:::star --> EL{"class keeps a warm pool<br/>agent repeats its class<br/>slot free"}:::cp
    EL -->|"yes"| PR["promise the slot<br/>agent gets its uid"]:::cp
    EL -->|"no"| NU["new uid"]:::cp
    PR --> ST["start<br/>at create or first call"]:::cp
    NU --> ST
    ST --> CL{"promised slot<br/>first start · same layers<br/>still alive"}:::cp
    CL -->|"yes"| FG["claim it<br/>cpu.weight 1 to 100"]:::star
    CL -->|"no"| CK{"checkpoint<br/>kept"}:::cp
    CK -->|"yes"| RS["restore<br/>reattach processes"]:::dp
    CK -->|"no"| BT["boot a sandbox<br/>over its files"]:::dp
    RS -->|"fails"| RF[("journal restore_failed<br/>kept: files")]:::store
    RF --> BT
    FG --> RU(["Running"]):::dp
    RS -->|"ok"| RU
    BT --> RU

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

Every start runs under the agent's start gate, so concurrent calls wait for one start.

- **Warm slots** (RFC-0005, ADR-056). A class with `warmPool: N` keeps N sandboxes booted: on a
  single daemon, or split among a cluster's chunks by the routers (RFC-0018), planned exactly as an agent of the class with no settings of its own, under a
  uid chosen for the slot. A new agent that sets nothing different from its class (each of
  `policy`, `image`, `root` and every `resources` field it sets equals the class's; no
  `imagePullSecret`) is created with a free slot's uid, so its workspace, sockets and runtime
  state are already its own. Its first start takes the slot if the tenant's policy is unchanged
  and the sandbox is alive; otherwise the slot is stopped and the agent boots. Root classes and
  disks are ready in the slot. Only tenant-boundary runtimes (gVisor) keep pools.
- **Refill.** Slots boot `[agents] warm_concurrency` at a time (0: one per CPU, at most 16), once
  claims pause for 250 ms (at most 1 s into a burst), at `cpu.weight` 1 until claimed
  (`Isolator::foreground`), so refills use only CPU the agents leave idle. Pools take turns, one
  slot each. While a node keeps any blank pool, slots restored from a snapshot (`warmFrom`) hold
  at most half of those boots (at least one), so a slow download never stalls the blank pools. Slots count against
  the node's capacity; an agent that can't claim one and finds no room stops a free slot first.
  The janitor spares a slot's files from its boot until it is claimed or stopped.
- **Split pools** (ADR-089). Each lease renewal reports when the chunk last saw each class wanted
  (`warmWanted`: a claim, or a create that could have used a slot and found none), and the answer
  gives the chunk its share of each class (`warmShares`). A router ranks the class's eligible
  chunks by a hash of class and chunk and gives the top `N mod k` one more than `N / k`, so
  every router agrees. With `warmIdleAfter`, a class wanted by no chunk, and unchanged, for that
  long gets no shares. A chunk keeps the last split it was given; with none it keeps each class's
  `warmPool` and idles it from its own claims and misses, as a single daemon does. Refills fill
  to the share; a lower one stops the extra free slots.
- **Restore** (gVisor). A suspended agent with a checkpoint is restored with its processes and
  memory, under the `runsc` and spec version that wrote it (ADR-053); background processes the
  checkpoint kept are followed again under their old ids (ADR-058). If the restore fails, the
  agent boots over its files, journalled as `restore_failed` and counted in
  `basera_restore_fallbacks_total`.
- **Files gone.** A suspended agent whose workspace is missing fetches its snapshot from the store
  first (ADR-044); one that exists but can't be read fails the start rather than run it empty.

## 5c. Suspending: checkpoint and parked processes

```mermaid
flowchart LR
    T["idle · frozen too long<br/>owner suspend · clean stop"]:::cp --> G["start gate and park lock<br/>out of the live table<br/>suspending flag set"]:::cp
    G --> M{"runtime checkpoints<br/>memory"}:::cp
    M -->|"gVisor"| P["park running processes<br/>with a 256 KiB log tail"]:::cp
    P --> C["runsc checkpoint"]:::star
    C --> D[("checkpoint dir<br/>image · runtime.json<br/>parked.json · procs.json · basera-exec")]:::store
    C -->|"fails"| K["end processes<br/>stop the sandbox"]:::dp
    M -->|"Light"| K
    D --> SM(["Suspended<br/>kept: memory"]):::store
    K --> SF(["Suspended<br/>kept: files"]):::store
    SM -->|"with a snapshot store"| U[("snapshot<br/>workspace · checkpoint · upper layer")]:::store
    SF -->|"with a snapshot store"| U

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

- **Out of the table first.** The agent leaves the running table before anything stops, so a
  new call waits on the start gate and then resumes it from what the suspend kept.
- **Parked processes** (ADR-058). The runtime reports each command's id when it starts
  (`ExecIo::started`). Before a checkpoint, running background processes are set aside rather
  than ended, and saved in `procs.json` with the end of their log. After a restore the runtime
  lists the commands still running (`Isolator::surviving`) and the manager follows each again
  (`Isolator::reattach`) under the same `process_id`, so `process_logs` cursors carry on.
  Snapshots, moves and forks carry the file. On Light, a suspend ends them.
- **Interpreters** are kept the same way (`parked.json`), so Python contexts survive.
- **Uploads** (ADR-044, ADR-038) run after the suspend and never hold up a call.

## 6. A tool call

```mermaid
flowchart LR
    C["client"]:::star -->|"POST tools/exec"| R["resolve agent<br/>start or resume if needed"]:::cp
    R --> CAP{"runtime supports<br/>this tool"}:::cp
    CAP -->|"no"| E501["501 unsupported"]:::store
    CAP -->|"yes"| J1[("journal tool_call")]:::store
    J1 --> K{"which tool"}:::cp
    K -->|"exec · process_* · interpreter_run · display_*"| SB["runtime<br/>inside the sandbox"]:::dp
    K -->|"fs_*"| FS["policy check"]:::cp
    FS -->|"reads · Light · no sandbox"| HOST["cap-std on the workspace"]:::cp
    FS -->|"changes on running gVisor"| P1["pid 1 inside<br/>as the agent's user"]:::dp
    SB --> J2[("journal tool_result<br/>or policy_denied")]:::store
    HOST --> J2
    P1 --> J2
    J2 -->|"JSON or SSE"| C

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

| Tools | Where they run | Notes |
|---|---|---|
| `exec` | In the sandbox | Waits for the program. A non-zero exit is a result, not an error. Default timeout 300 s, after which the whole process group is killed. Output capped at 1 MiB. `stdin` up to 512 KiB, and program, arguments and environment up to 192 KiB together, since the sandbox's pid 1 reads them in one message; more is refused up front (`422`). |
| `process_start`, `process_get`, `process_list`, `process_logs`, `process_kill` | In the sandbox | Background programs with a 4 MiB log per process, read by cursor. A running process counts as activity only while it uses CPU or the network, where a suspend keeps memory (gVisor without devices); there one waiting quietly lets its agent park and survives the suspend (section 5c). Elsewhere a running process keeps its agent active, since a suspend would end it. |
| `interpreter_run` | In the sandbox | A persistent `python3` per `context_id` running Basera's kernel (RFC-0006): results as MIME bundles, output from any process on fd 1 and 2, frames on the kernel's own stdout. Contexts run side by side, at most 16, each with its own directory; they can be listed, restarted and deleted. A timeout interrupts the cell and keeps the context; one that doesn't stop 5 s later is killed, which changes its `generation`. |
| `snapshot_save`, `snapshot_rollback`, `snapshot_list` | In the daemon, or in a cluster the router, as the snapshot routes | Listed where a snapshot store is set up. They never start a suspended agent first; a rollback ends the calls running on the agent. |
| `display_screenshot`, `display_act` | In the sandbox, through its display controller | Only for an agent with `spec.display`, on a runtime with displays (RFC-0010, section 7b). One call at a time per display, 30 s each. Replies are checked and re-encoded by the daemon: an image must be the PNG or JPEG asked for, at most 8 MiB. The daemon also scales and cuts screenshots and maps scaled coordinates (RFC-0011), so every display has that; protocol-2 actions go only to controllers that report protocol 2. `tool_call` journals the action kinds and counts, never typed text or key names. |
| `fs_read`, `fs_write`, `fs_list`, `fs_stat`, `fs_exists`, `fs_remove`, `fs_move` | In the daemon; changes on running gVisor in the sandbox | Checked against the agent's effective policy first. On the host through a `cap-std` handle on the workspace, so `..`, absolute paths and symlinks can't leave it. A running gVisor agent's writes, moves and removals are made by its pid 1 (section 7b), so its file watchers see them. What a change creates is the workspace owner's, 0644 or 0755. |

Beside the tools, a running agent serves exec, attach and file transfer (ADR-045, and
[GUIDE.md](GUIDE.md#working-with-a-running-agent)): `exec` and process logs streamed as NDJSON, `attach` (a terminal over a
WebSocket), `files/raw` (bytes with `Range`, `Content-Range` and `HEAD`, so transfers resume), and
`files/watch` (a directory's changes as NDJSON, section 7b).
WebSocket, or with `pty=false` the program's stdio as binary frames, ADR-069), `ports/{port}/connect` (a TCP tunnel to the
agent's loopback through the ports relay), and `files/raw` (bytes with `Range`, `Content-Range` and `HEAD`, so transfers resume).
Exec and logs go through the same journal and policy as the tools; `files/raw` uses the same
policy check and the same two paths as the `fs_*` tools, streaming an upload either way; a terminal is a program started with a pty (the daemon's on
Light, the sandbox's devpts on gVisor). A platform's own SDK protocol is an adapter over these
and the tools, outside Basera.

Errors use one shape, `{code, message, details}`, and the codes are stable, for example
`policy_denied`, `outside_workspace` (also a symlink that leads out), `agent_suspended` (also a
call a suspend cut short), `not_found` (also a call a delete cut short), `exec_failed`,
`deadline_exceeded`, `too_large`, `single_tenant_runtime`, `runtime_unavailable` and
`unsupported`. A call whose sandbox ran out of memory says `OOMKilled`.
[GUIDE.md](GUIDE.md#protocol-reference) lists them with their statuses.

## 7. The Light sandbox

```mermaid
flowchart LR
    subgraph host["host, as the daemon's uid"]
        D["baserad"]:::cp
    end
    subgraph agent["agent namespaces: user mnt net pid uts ipc"]
        I["basera-exec as pid 1<br/>prepared seccomp + 3 Landlock rulesets"]:::dp
        RL["egress relay<br/>127.0.0.1:3128"]:::dp
        C["forked child<br/>stdio · own process group"]:::dp
        P["the program"]:::star
    end
    D -->|"once per agent<br/>fd 3 InitSpec"| I
    D <-->|"SOCK_SEQPACKET on fd 5<br/>Spawn + stdio fds · Started · Failed · Exited"| I
    I -->|"fork at start"| RL
    I -->|"fork per command"| C
    C -->|"no_new_privs · seccomp<br/>restrict with prepared rulesets · execve"| P

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

**Init** runs once per agent:
1. `unshare` the user, mount, net, pid, uts and ipc namespaces, and map the daemon's uid to 0
   inside.
2. Build a new root on tmpfs: read-only binds of `/usr`, `/bin`, `/sbin`, `/lib*` and `/etc`, a few
   devices, a fresh `/proc` and `/tmp`, the workspace at `/workspace`, and the gateway and ports
   sockets under `/run/basera/`. The daemon's own secret files are covered (ADR-050). Then
   `pivot_root` and bring loopback up.
3. Prepare the policy once: compile the seccomp programs and build one Landlock ruleset per policy
   layer. Paths resolve inside the agent's root, exactly as the program will see them.
4. Stay as pid 1 (a zygote): serve commands, reap orphans, and when the daemon's end of the
   control socket closes, exit, which makes the kernel end every process in the agent.

**Exec**, for each command:
1. The daemon sends `Spawn` with the argv, environment, cwd and three descriptors (stdin, stdout,
   stderr) over the agent's `SOCK_SEQPACKET` control socket.
2. pid 1 forks. The child takes the descriptors as 0, 1 and 2, puts itself in its own process
   group, sets `no_new_privs`, installs the prepared seccomp programs, restricts itself with the
   prepared rulesets, then `execve`s.
3. pid 1 reports `Started` and later `Exited` (an exit code, or 128 + signal number). A child that
   fails before `execve` sends `Failed` with the stage and errno itself; datagrams can't
   interleave. That's how "refused" and "not found" are told apart from "ran and exited non-zero".
4. Timeouts and signals go back as `Signal`, and pid 1 delivers them to the whole process group.

The daemon doesn't fork per command. The child is forked from pid 1, a small single-threaded
process, and the policy work is already done. ADR-025 has the measurements.

| Mechanism | Stops |
|---|---|
| New root on tmpfs | Seeing the host: your home, the daemon's socket and state don't exist inside |
| User namespace | Real root. uid 0 inside is the daemon's own uid outside |
| Landlock, three rulesets | Reading, writing or executing outside the grants, and TCP connects or binds to ungranted ports |
| seccomp denylist | mount, `unshare`/`setns`, ptrace, BPF, keyctl, kexec, modules, perf, userfaultfd and the new mount API |
| Network namespace | Any network except loopback and the relay |
| cgroup v2 leaf, if delegated | CPU, memory (section 7d) and pid exhaustion |
| Process group kill | A timed-out command leaving children behind |

Measured with `basera bench` through the API and journal, `exec` on a running agent takes 1.5 to
1.9 ms p50 and sustains about 3,000 calls/s with 32 callers. [PERFORMANCE.md](PERFORMANCE.md) has
every number and how to reproduce it.

## 7b. The gVisor sandbox

```mermaid
flowchart LR
    D["baserad as root"]:::cp -->|"runsc run · pause<br/>checkpoint · restore"| G["gVisor Sentry<br/>user-space kernel"]:::star
    subgraph sb["sandbox: network none · policy as mounts"]
        Z["basera-exec --sandbox<br/>pid 1"]:::dp
        P["agent programs"]:::dp
        R["egress relay"]:::dp
    end
    G --- sb
    D <-->|"host Unix socket<br/>framed Spawn · Output · Exited · File"| Z
    Z -->|"fork + exec"| P
    Z -->|"fork: a file change<br/>as the agent's user"| FC["file child"]:::dp
    FC -->|"dial back ports.sock<br/>answers · upload bytes"| D
    R -->|"host Unix socket"| GW["egress gateway"]:::cp
    D -->|"suspend"| CK[("checkpoint<br/>processes · memory<br/>procs.json · runtime.json")]:::store
    CK -->|"resume · restore<br/>or boot over files"| G

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

The `gvisor` runtime (RFC-0003, ADR-027) uses the same tools, phases, journal and egress gateway
as Light. The differences:

| | Light | gVisor |
|---|---|---|
| Boundary | Host kernel with namespaces, seccomp, Landlock | gVisor's Sentry, a user-space kernel: a tenant boundary |
| Runs as | Any user (root only with `light.allow_root`) | The daemon as root; inside the sandbox pid 1 is root with only `CAP_SETUID`/`CAP_SETGID`, and agent commands run as uid 1000, which owns the workspace. With `root: true`, commands run as root with a container root's default capabilities, on the agent's own overlay root (ADR-051), and root owns the workspace |
| File policy | Three Landlock rulesets | The effective policy as mounts: ungranted paths absent, `ro` and `noexec` where not granted |
| Commands | pid 1 forks them, stdio passed as descriptors | pid 1 forks them, stdio framed over a host socket |
| Freeze | cgroup freezer, 0.05 ms | `runsc pause`, a few ms |
| Suspend | Processes stop, files kept | Checkpoint: processes and memory kept on disk; background processes followed again after restore |
| Resume | New sandbox, about 5 to 8 ms | Restore, about 36 ms, memory intact |
| Warm pools | No | Yes (section 5b) |
| Accelerators | No | Whole devices by class (RFC-0007), below |
| API file changes | Made by the daemon on the host; the agent's watchers see them | Made by pid 1 inside, since gVisor's inotify lives in its Sentry and never sees a host write |

**Accelerators.** At start the daemon asks each vendor's `Accelerator` driver for the devices the
host gave it (CDI specs, limited to what the pod or config allows) and which runsc drives them
under the host's driver; the `Inventory` keeps the answer. A start that asks for devices reserves
specific ids in it (`spec.resources.accelerators`; none free is `409 accelerators_unavailable`),
and the gVisor runtime applies the driver's CDI edits and proxy flags (`--nvproxy`) to that
sandbox's spec and runsc, on the previous runsc when only it supports the driver. The ids are
released once the sandbox is gone: stop, suspend (files only for now), death or delete. Holds are
kept in `accelerators.json`, so a sandbox a restart couldn't remove keeps its devices.

**Workspace changes from the API** (ADR-064). For an `fs_write`, `fs_move`, `fs_remove` or a
`files/raw` upload to a running agent, the daemon sends `File{id, nonce, change}` on the control
socket. pid 1 forks a child, which dials the agent's ports socket while still root (the socket is
the daemon's) and sends `{id, nonce}`, then takes the agent's user, group, no_new_privs, seccomp
and a 022 umask and makes the change under `/workspace` with `openat2(RESOLVE_BENEATH)`: a
symlink can't lead it out, and a read-only mount refuses it as it would refuse a command. It
answers in JSON lines. A write first answers with the file's length once it is open, takes the
bytes the daemon streams until it half-closes, then answers with the count written; a failure
carries its errno, which the daemon turns into the error a host write would have given. A change
that makes no progress for 30 s (the agent can stop its child) gives up, and a checkpoint waits up
to 5 s for changes in flight. Reads stay on the host, where gVisor's writes have already
landed. A sandbox restored from a checkpoint whose pid 1 predates `File` leaves changes to the
daemon, as does an agent with no sandbox.

**Watches** (ADR-068). `files/watch` on a gVisor agent sends `Watch{id, nonce, path, recursive}`
the same way; its child takes the agent's identity and restrictions, opens the directory beneath
`/workspace` and runs inotify there, so it sees the agent's changes and the API's (made by `File`
in the same kernel). Each directory is opened a component at a time with `O_NOFOLLOW` and watched
through that descriptor (`fchdir` and `.`), never by path; directories that appear are added as
they do, walked with a list rather than a call per level, and kept as their parent and name. The
child writes one JSON line per change on its dial-back connection and holds at most 16384
unsent; past that, a kernel queue overflow, 8192 directories, 256 levels or a path over 4096
bytes, it ends with `overflow`. Once the watched directory is no longer at its path (checked
when the watch is quiet, as its own delete event waits for the descriptors the watch holds), it
reports its removal and ends `stopped`. A checkpoint first tells every watch to end, hangs up and waits (within the 5 s it
gives changes) for each child to close, so no connection is open in the checkpointed sandbox, and
the stream ends `suspended`. On Light the daemon runs the same code on the host (through
`/proc/self/fd`), a thread per watch, ending when the agent's pid 1 does; a host has at most 64,
each an inotify instance of the daemon's user. The daemon caps watches per agent (32) and their
life (1 h).

**Displays** (RFC-0010, ADR-072). An agent with `spec.display` gets the display bundle bound
read-only, with exec allowed, at `/opt/basera/display`. The bundle is found at start under
`gvisor.display` (`current` names its id); without one, the runtime reports `display: false`.
- **Bundle copies.** The daemon copies each bundle it uses into `<state>/display/<id>`, and the
  sandbox binds `<agent dir>/display`, a link to that id. Startup prunes ids no agent links to.
- **Start.** Once a fresh sandbox is up (a warm slot too), the daemon sends pid 1 a `Spawn` with
  `root` set. pid 1 runs `basera-display` chrooted into the bundle, as the agent's user, in a
  user and mount namespace of its own, then applies the usual seccomp filter. The controller runs
  Xtigervnc on `:1`, reachable by the agent's programs through the abstract socket
  `@/tmp/.X11-unix/X1`, with RFB on `127.0.0.1:5901`.
- **Calls.** The daemon writes one JSON line per request to the controller's stdin and reads
  the reply with the same id from its stdout, one call at a time. Lines over the reply cap are
  dropped and fail the call. The daemon checks every reply (sizes, image bytes, error codes) and
  re-encodes it before passing it on. If the controller exits, the next call starts a new one.
- **Checkpoint.** A checkpoint waits up to 5 s for a call in flight, then parks the controller's
  command id, the next request id and its protocol in `parked.json`, stamps the bundle id in
  `runtime.json`, and keeps a hard-linked copy of the bundle beside them, as it keeps pid 1. A
  restore binds that bundle again, from the store or else the checkpoint's copy, so upgrades,
  moves and named snapshots restore over the files X ran from. It routes the controller's
  replies to the daemon again; X and the agent's windows come back in the checkpoint's memory.
- **Live view.** `display/vnc` is the port tunnel to 5901.

## 7c. Images, root agents and sandbox death

```mermaid
flowchart LR
    REG[("registry<br/>allowlisted")]:::star -->|"manifest · layers<br/>digest-checked · size-capped"| IMG["basera-image<br/>confined unpack<br/>adds /etc/hosts · agent user"]:::cp
    IMG -->|"images/digest/rootfs<br/>read-only, shared"| SB["gVisor sandbox<br/>uid 1000, or root"]:::dp
    OV[("overlay dir<br/>per agent · local disk")]:::store -->|"--overlay2=root:dir<br/>or, with root: true, an overlayfs<br/>whose upper layer is in snapshots"| SB
    CG["cgroup leaf<br/>cpu · memory · pids"]:::dp --- SB
    SB -->|"control channel closes"| W["death watcher"]:::cp
    W -->|"sandbox_exited<br/>OOMKilled · exited"| J[("journal")]:::store
    W -->|"restartPolicy<br/>OnDemand · Always · Never"| M["agent manager"]:::cp

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

- **Images** (ADR-034) are pulled for the host's platform, unpacked with every path resolved
  inside the image root, and cached on the node by digest. `imagePullPolicy` (ADR-088) says when a
  fresh start asks the registry: `IfNotPresent` serves the cache, `Always` resolves the tag to
  its platform manifest and pulls only when that moved (a `@sha256:` reference never asks), and
  `Never` serves only the cache. A memory resume keeps the cached image. An image whose
  `/etc/hosts` is missing, empty or names no `localhost` gets the `localhost` lines, its own
  entries kept, and one that lists no uid 1000 gets an `agent`
  user with home `/workspace` (passwd, group, and a locked line in `/etc/shadow` where the image
  has one); a linked file is left alone (ADR-059). An image agent writes outside `/workspace` only
  to its own overlay, and its `/tmp` is memory.
- **Root agents** (ADR-051). The overlay is an overlayfs on the node (`--overlay2=none`) whose
  upper layer sits on the agent's root disk, so its writes are plain files that suspend
  snapshots, named snapshots, moves and forks carry. Its `/` keeps the image's mode, so users
  other than root can walk it, and its `/tmp` is a directory on the root disk, not memory.
- **Limits** (ADR-033): with `gvisor.cgroups`, each sandbox is placed in its own cgroup leaf, so
  CPU, memory and pids bound the Sentry and everything under it (section 7d).
- **Death** (ADR-035): a sandbox whose pid 1 disappears is dropped and the agent marked `Failed`
  with the reason; `restartPolicy` decides whether it starts again on the next call, at once with
  backoff, or only after the agent is updated. A clean daemon stop checkpoints running gVisor
  agents first, so they resume with their memory.

## 7d. Memory enforcement

```mermaid
flowchart LR
    SP["spec.resources.memory<br/>the limit"]:::cp --> LF["cgroup leaf<br/>memory.high = limit<br/>memory.max = limit + max(64 MiB, 25%)<br/>no swap"]:::dp
    LF --> W["basera-memory thread<br/>every 100 ms"]:::cp
    W --> Q{"over memory.high<br/>5 checks in a row<br/>or halfway to memory.max"}:::cp
    Q -->|"no"| W
    Q -->|"yes, gVisor"| RC["pid 1 kills the largest<br/>process in the sandbox"]:::dp
    RC -->|"nothing to kill · no answer<br/>still over after 3 · near memory.max"| KL
    Q -->|"yes, Light"| KL["SIGKILL the largest host process<br/>Sentry or the program"]:::star
    KL --> EX["sandbox exits<br/>OOMKilled"]:::dp
    EX --> J[("journal<br/>sandbox_exited")]:::store
    LF -.->|"never reached"| KO["kernel OOM kill<br/>stops the whole unit"]:::star

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

Under systemd, the unit holding the sandboxes (the daemon's service, or a pod's container scope)
is ended whole when the kernel OOM-kills anything in it: one agent out of memory would take down
the daemon or chunk and every agent on it. So the kernel's limit is only a backstop (ADR-057):

- **Two marks.** `memory.high` is the agent's limit; past it the kernel reclaims and throttles.
  `memory.max` sits a quarter (at least 64 MiB) higher.
- **Basera kills first.** One thread watches every leaf. A leaf that stays over `memory.high`
  for half a second, or gets halfway to `memory.max`, loses its largest process, as the kernel
  would choose. The sandbox's exit reads `OOMKilled`, and a call it cut short says so.
- **Inside gVisor first** (ADR-099). From the host a gVisor sandbox is its Sentry, gofer and
  stub processes, and the largest of them may be the Sentry or a stub the Sentry can't lose: a
  kill there ends the whole sandbox. So pid 1 is asked to kill the largest process inside, never
  its own helpers, and only that process dies; a command killed so says `oom_killed`. One request
  at a time, up to three while each frees something. A sandbox with nothing to kill, no answer,
  or too close to `memory.max`, is killed from outside as before, as is one whose pid 1 is from a
  checkpoint older than the request.
- **gVisor boots at the limit.** The Sentry sizes the memory it shows the workload from
  `memory.max` at boot, so a sandbox boots with `memory.max` held at the limit, raised to the
  backstop once it is up.
- **Room for the node.** A chunk sized from a `capacity_dir` (a pod's limits) keeps
  `[cluster] reserved_memory` (512Mi) back from agents for the daemon and the kernel.
- **Live resize** rewrites both marks on Light; gVisor takes new memory at its next start
  (ADR-046).

## 8. Policy layers

```mermaid
flowchart LR
    PL["platform layer<br/>platform_default()"]:::cp --> X{"intersect<br/>path-beneath"}:::cp
    TL["tenant layer<br/>Policy default"]:::cp --> X
    AL["agent layer<br/>Agent.spec.policy<br/>or AgentClass.spec.policy"]:::cp --> X
    X --> EF["effective policy"]:::cp
    EF -->|"fs_* checks · egress allowlist"| DMN["daemon"]:::cp
    PL -->|"one ruleset each"| LL["kernel Landlock<br/>enforces all three"]:::star
    TL --> LL
    AL --> LL

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

- A layer that leaves `fs` or `net` unset doesn't restrict it. An empty list grants nothing.
- Each layer can only narrow the one before it. Inside the sandbox this isn't Basera's arithmetic:
  each layer is its own Landlock ruleset, and the kernel enforces their intersection.
- File access is `read`, `write` and `execute`, and read never implies execute (ADR-021). Network
  grants are `{proto, port, host}`, where `host` may be `*.example.com` or an IP network.
- A denial Basera observes is journalled as `policy_denied`, naming the layer that refused it.

The platform layer grants read and execute on system directories, read on `/etc` and `/proc`,
read and write on `/dev`, and everything on `/tmp` and `/workspace`. It leaves the network to the
tenant and agent layers. With no network grant anywhere, an agent has no egress.

## 9. Egress

```mermaid
flowchart LR
    P["program<br/>curl · pip · git · node"]:::dp -->|"HTTPS_PROXY"| RL["relay<br/>127.0.0.1:3128 in the netns"]:::dp
    RL -->|"/run/basera/egress.sock<br/>bind-mounted"| GW["gateway in baserad<br/>CONNECT or absolute URL"]:::cp
    GW --> A{"host and port<br/>in the allowlist"}:::cp
    A -->|"no"| D403["403"]:::cp
    A -->|"yes"| RES{"resolve as an<br/>absolute name"}:::cp
    RES -->|"any address internal<br/>loopback · private · link-local<br/>CGNAT · ULA"| D403
    RES -->|"lookup fails"| D502["502<br/>504 on a timeout"]:::cp
    RES -->|"all public"| CON{"connect to a<br/>checked address"}:::cp
    CON -->|"refused · timed out"| D502
    CON -->|"ok"| UP(("upstream")):::star
    GW -.-> J[("journal<br/>net_allowed · net_denied")]:::store

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

- **No route, no root.** The agent's network namespace has no route out, and the daemon needs no
  privileges: there is no veth and no NAT (ADR-023).
- **Proxy variables.** Agents get `HTTP(S)_PROXY`, `ALL_PROXY`, `NO_PROXY` and
  `NODE_USE_ENV_PROXY`, so common tools use the gateway with no configuration.
- **What only the gateway enforces.**
  - Internal addresses are refused even when allowlisted. The gateway connects to the address it
    checked, so a second DNS answer can't swap in another one.
  - Plain HTTP carries one request per connection, so keep-alive can't reach a second host
    unchecked.
- **Statuses tell policy from failure.** Outside the allowlist or pointing inward is `403`; a
  name that doesn't resolve or a connect that fails is `502` (`504` on a timeout), so a flaky
  resolver doesn't read as a policy denial. Every outcome is journalled.
- **Absolute names.** A dotted name is looked up with a trailing dot, so the resolver skips the
  host's search domains (Kubernetes' `ndots:5` would try each first); internal names are refused
  anyway. Addresses are tried IPv4 first.
- **Raw traffic stays in.** UDP, raw sockets and DNS have no way out of the namespace.

## 9b. Preview ports

```mermaid
flowchart LR
    C["caller<br/>Host: docs.preview.example.com"]:::cp --> R{"router or daemon<br/>slug → tenant, agent, port"}:::cp
    R -->|"unknown · unexposed"| N404["404"]:::cp
    R -->|"wake if suspended"| CH["chunk proxy<br/>.../ports/8000/proxy/..."]:::cp
    CH -->|"Connect{id, port}<br/>control socket"| P1["pid 1"]:::dp
    P1 -->|"fork: connect 127.0.0.1:8000<br/>then ::1"| S(("agent's server")):::star
    P1 -->|"dial back /run/basera/ports.sock<br/>{id}, then bytes"| CH
    CH -.-> J[("journal<br/>port_opened · port_closed")]:::store

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

- **The network stays closed.** Nothing listens outside the sandbox and the sandbox gets no
  route in. Each request asks pid 1 for one connection; its child connects to the port inside
  (127.0.0.1, then ::1 when that refuses, where servers bound to `localhost` by Node listen)
  and hands the daemon the stream over the agent's ports socket (Light: bind-mounted next to the
  egress socket; gVisor: a host UDS in the run directory). The socket is recreated on every start
  and restore, so a moved or restored agent is reachable again at once (ADR-048).
- **File changes ride the same socket.** A gVisor agent's pid 1 dials it back to answer a
  workspace change and take an upload's bytes (section 7b).
- **Slugs in the store.** `spec.ports` holds the ports; SQLite and Postgres index them by slug in
  the agent's own write, so a slug names one port per daemon or cluster.
- **One path for every caller.** Slug hosts and the API's `.../ports/{port}/proxy/...` end in
  one proxy: HTTP/1.1, bodies and WebSocket upgrades streamed (through a router too, keeping
  `Content-Length` both ways, since some servers read by it), Basera credentials and
  `X-Basera-*` headers removed, and a request counted as activity until its response ends, so the
  agent isn't parked under it. An upgraded connection counts only while bytes move.

## 10. Journal and store

```mermaid
flowchart LR
    W["writer<br/>API · manager · gateway"]:::cp -->|"one transaction"| R[("resources<br/>current state")]:::store
    W -->|"same transaction"| E[("events<br/>append-only")]:::store
    E -->|"seq is resourceVersion"| R
    E -->|"broadcast"| WA["watchers · manager"]:::cp
    E -->|"basera events NAME"| H["history<br/>per uid, gapless object_seq"]:::star

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

| Table | Holds |
|---|---|
| `resources` | Current state, keyed by `(tenant, api_group, kind, name)`. Platform kinds use tenant `''`. |
| `events` | The journal: a global `seq`, a gapless per-uid `object_seq`, type, principal, time and payload. Triggers reject `UPDATE` and `DELETE`. |

| Event type | Written by | Payload |
|---|---|---|
| `applied`, `status`, `deleted` | API, manager | The full object without its `resourceVersion` |
| `tool_call`, `tool_result` | Tools | Tool, input (file contents redacted to a size), output summary or error |
| `policy_denied` | Tools | Tool, path or program, action, the layer that refused |
| `fs_write`, `fs_remove`, `fs_move` | File tools | Paths and sizes |
| `process_start`, `process_exit` | Process tools | Process id, program, final state and exit code |
| `interpreter_created`, `interpreter_restarted`, `interpreter_deleted` | Interpreter contexts API | Context id, and the directory for a new one |
| `net_allowed`, `net_denied` | Egress gateway | Host, port, reason |
| `lifecycle` | Manager | Phase and reason, for example `Suspended (idle)`, and what a suspend kept (`memory` or `files`) |
| `sandbox_exited`, `restore_failed` | Manager | Why a sandbox died (`OOMKilled`, `exited`), or why a restore fell back to the files |

**Durability and throughput.**
- WAL. On Linux, resource and token writes use group commit (ADR-052): commits run with
  `synchronous=NORMAL`, and each writer waits, after releasing the connection, for one fsync of
  the log that covers its commit, shared with every writer that committed meanwhile. macOS keeps
  `synchronous=FULL` with `fullfsync` (ADR-014).
- Agent journal entries go through group commit: entries that arrive while one batch is being
  written join the next, so concurrent calls share a transaction and an fsync. Each caller still
  waits until its entry is durable, so a `tool_call` is on disk before the tool runs.
- Reads use a pool of read-only connections, which WAL lets proceed while a write is committing.
  A list and its journal head come from one read transaction, so watches stay exact.
- Migrations are embedded SQL tracked in `PRAGMA user_version`, and a database newer than the
  binary refuses to open.

## 11. Daemon startup

```mermaid
flowchart LR
    CFG["config<br/>defaults · TOML · BASERA_ env"]:::cp --> DIR["state dir 0700<br/>umask 077"]:::cp
    DIR --> DB[("open SQLite<br/>run migrations")]:::store
    DB --> RT["build runtimes<br/>probe the host"]:::cp
    RT --> BOOT["bootstrap<br/>a RuntimeClass per runtime + capabilities<br/>AgentClass default for the owner"]:::cp
    BOOT --> REC["recover<br/>Running to Suspended"]:::cp
    REC --> BG["background<br/>idle reaper · event watcher · warm refill<br/>memory watch · snapshot uploads · janitor"]:::cp
    BG --> SOCK["serve 0600 socket<br/>peer uid check"]:::star

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

- **Configuration** is applied in order: defaults, then `/etc/basera/basera.toml` (or `--config`),
  then `BASERA_<SECTION>__<KEY>` variables. Unknown keys are rejected (ADR-016).
- **`basera up`** runs the same daemon in the foreground with per-user defaults: state in
  `~/.basera/state`, socket at `~/.basera/run/basera.sock`, and your user name as the owner tenant.
- **Background housekeeping** (ADR-044): with `[snapshots]`, each suspend is followed by an upload
  of the agent's workspace and checkpoint to the store, and a start whose files are gone fetches
  them first. The janitor runs every `janitor.interval`, removing what belongs to no agent (a warm
  slot's files excepted), stale checkpoints and old images, re-reading the agents before every
  removal.
- **Named snapshots** (ADR-049) use the same store under `named/`. A snapshot holds the start gate
  of its agent, freezes a running Light agent (or checkpoints and restores a gVisor one in place)
  while it packs, then uploads; each snapshot's size and age are kept in `basera.db` as objects of
  an internal kind no API serves. A rollback stops a running agent, installs the snapshot's
  workspace and checkpoint and starts it again; a fork installs them under the new agent's uid and
  leaves it Suspended, so its first call resumes from them.
- **On a host that can't run the Light tier** (macOS, Windows, or Linux without user namespaces),
  the `light` RuntimeClass reports why in `status.capabilities.unavailable`, and agent calls return
  `503 runtime_unavailable` with that reason.

## 12. Host probes

`basera doctor` and `GET /doctor` return the same `HostReport`. Each probe makes the real call and
reports what happened (ADR-011).

| Probe | How |
|---|---|
| landlock | `landlock_create_ruleset(NULL, 0, LANDLOCK_CREATE_RULESET_VERSION)` gives the ABI |
| seccomp | `seccomp(SECCOMP_GET_ACTION_AVAIL, 0, SECCOMP_RET_KILL_PROCESS)` |
| cgroup-v2 | The cgroup2 mount, our cgroup, and whether its directory is writable |
| user-namespaces | Creates a user namespace and writes its uid map in a child. Ubuntu's AppArmor lets `unshare` succeed but fails the map write, so `unshare` alone proves nothing. |
| network-namespaces | `unshare(CLONE_NEWNET)`, inside a mapped user namespace when unprivileged |
| runsc, runsc-checkpoint | `runsc --version`, `runsc help checkpoint` |
| sandbox-root | The pin in `/usr/share/basera/root-id`: what gVisor agents without an image run programs from, stamped on their checkpoints |
| kvm | Opens `/dev/kvm` read-write |
| ebpf | Reads `kernel.unprivileged_bpf_disabled`. Reported only. |

## 13. Trust boundaries

| Boundary | Enforced by |
|---|---|
| Other host users → daemon | The socket is `0600` and refuses peers whose `SO_PEERCRED` uid differs. The state dir is `0700`. |
| Agent → host | The sandbox (section 7). The Light tier shares the host kernel, so it serves only `host.owner_tenant` (ADR-012). |
| Agent → other agents | Separate namespaces, roots and workspaces. Each workspace is visible only in its own agent. |
| Agent → network | The egress gateway (section 9) |
| Agent → node memory | With a memory limit and a delegated cgroup, its leaf's `memory.high`, enforced by Basera before the kernel's backstop, so an agent out of memory doesn't stop the daemon (section 7d) |
| Caller → tenant | Tenant comes from the principal, never from the request body. On the socket, whoever can open it is the host owner (ADR-013). Over TCP, the principal comes from a bearer token, stored only as a SHA-256 (ADR-029). |
| gVisor agent → host files | Pid 1 has only `CAP_SETUID`/`CAP_SETGID`. Commands run as uid 1000, so root-only host files under read-only mounts stay unreadable (ADR-031). |

## 14. Deployment on Kubernetes

```mermaid
flowchart LR
    U["CLI · apps · MCP clients"]:::cp -->|"bearer token<br/>TLS optional"| SVC["Service<br/>api 7878 · metrics 9464"]:::cp
    PROM["Prometheus"]:::star -->|"scrape /metrics"| SVC
    subgraph pod["StatefulSet basera, one pod"]
        D["basera up<br/>baserad"]:::cp
        A["agents<br/>Light or gVisor"]:::dp
    end
    SVC --> D
    D -->|"start · exec · park"| A
    SEC[("Secret<br/>admin token")]:::store -->|"api.admin_token_file"| D
    PVC[("PersistentVolume<br/>store · journal · workspaces · checkpoints")]:::store --- D
    D -->|"OTLP"| OT["collector"]:::star

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

In `mode: single` (the default) the Helm chart (`deploy/helm/basera`, ADR-030) runs one Basera
node per release. All state lives
on the pod's volume, so a restarted pod comes back with its agents, workspaces and journal. The
chart creates the admin token, and the daemon registers it at start. `runtime` picks the image
variant: Light runs as uid 1000, gVisor as root with `runsc`. `mode: cluster` and `mode: pool`
install cluster mode (§15).


## 15. Cluster mode

Routers place agents on chunks and forward their calls; chunks are Basera daemons of a fixed
size, grouped into pools (the tenant boundary); Postgres holds what the cluster knows; object
storage holds suspended agents' snapshots, so they can wake on any chunk of their pool
([RFC-0004](rfcs/0004-cluster-mode.md), ADR-037 to ADR-043). Only routers hold
credentials; a chunk holds its pool's secret.

```mermaid
flowchart LR
    C["client<br/>SDK · MCP · CLI"]:::star
    R["basera router<br/>auth · place by pool · forward<br/>chunk-facing API · presigning"]:::cp
    A["pool org-a · dedicated<br/>chunks hold secret A"]:::dp
    S["pool shared<br/>chunks hold secret S"]:::dp
    P[("Postgres<br/>pools · chunks · agents · tokens")]:::store
    O[("object storage<br/>tenants/… · named/…")]:::store

    C -->|"Basera API"| R
    R -->|"org-a only<br/>presents secret A"| A
    R -->|"shared-tier tenants<br/>presents secret S"| S
    R -->|"1 txn per lifecycle op"| P
    P -->|"NOTIFY evicts cached routes"| R
    A -->|"lease with free warm slots<br/>snapshot records, as its pool"| R
    A -->|"presigned upload"| O

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

| Crate | Role |
|---|---|
| `basera-cluster` | `ClusterStore` and its Postgres implementation (with the lifecycle outbox); `ChunkLease` over `Renew`; `RouterClient`, a chunk's client for the router; leadership |
| `basera-snapshot` | `SnapshotStore` (local, S3-compatible) with presigned URLs; no-follow pack, safe unpack |
| `basera-router` | Pools and their secrets, chunk view, route cache, placement by pool, forwarding, shared kinds, tokens, the chunk-facing API, waking agents on any chunk, the controller, lifecycle events and their delivery, the route feed, the gateway protocol, plugins (OIDC, verify and admission webhooks, `spread`/`pack` placement, `pack` by default for scaled pools), pool scaling (releasing sleeping agents, waiting briefly for room) and its capacity metrics |
| `basera-server` | `ClusterTrust`: the router-named principal on chunks, a dedicated pool's tenant pin, 421 for agents a chunk doesn't hold, fencing; restoring from a presigned URL; taking a named snapshot to one and rolling back from one; listing copies the cluster no longer assigns, dropping or rescuing them; backups of running agents |
| `baserad` | A chunk's lease, snapshot and backup uploads, and the verdicts on its unassigned copies, through its router |

### Placement and calls

```mermaid
flowchart LR
    NEW["create"]:::star --> AD["authenticate<br/>quota · admission hooks"]:::cp
    CALL["call"]:::star --> RC{"route cached"}:::cp
    RC -->|"yes"| FW["forward<br/>no store access"]:::cp
    FW -->|"421: read the<br/>route once more"| RC
    RC -->|"asleep, no chunk"| WK["wake: claim in one CAS<br/>epoch + 1"]:::cp
    AD --> PL["place: tenant's pools · selector<br/>spread or pack<br/>creates: free warm slot first"]:::cp
    WK --> PL
    PL --> PG[("Postgres<br/>conditional reservation")]:::store
    PG -->|"no room: next chunk<br/>or wait for a scaled pool"| PL
    PG -->|"reserved"| CH["chunk admits<br/>claims a slot, boots or restores"]:::dp
    FW --> CH
    OS[("object storage")]:::store -->|"presigned GET<br/>of the snapshot"| CH

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

- **Calls.** A call to a running agent is a token check, a cached route and one forwarded
  request. A stale route is caught by the chunk (`421`), dropped and read again. A call to an
  agent the cluster suspended wakes it on a chunk with room from its snapshot (ADR-038); one
  whose chunk was lost waits for it (below). A read of the agent itself never wakes it: with no
  live route it answers from the store, so a Running agent on a lost chunk reads as last recorded
  until a call or the controller moves it.
- **Placement** (ADR-039, ADR-041, ADR-043). The tenant's pools filter first, always; then the
  label selector; then `spread` (power of two choices) or `pack` (fullest that fits). A create
  that can take a warm slot tries chunks reporting a free one first, keeping that order; the
  counts come with lease renewals, so they are a hint, and a chunk that has run out boots
  instead. A reservation in Postgres confirms room, and the chunk's own admission is the last
  check. Accelerator devices count per class like CPU and memory: chunks report what they offer
  in their lease, a class a chunk doesn't report is none, and no chunk with them free is `409
  accelerators_unavailable` (RFC-0007).
- **Bodies.** Routers refuse a known oversized body (`413 too_large`) before forwarding, except
  `files/raw` and ports, which stream with their `Content-Length`.

### Lost chunks

A chunk renews its lease through a router every 2 s (10 s TTL) and refuses routed calls once it
can't, so it never serves an agent the cluster moved; its sandboxes keep running until shortly
before the cluster could wake them elsewhere (`ttl + lostAfter + moveAfter`, sent with each
lease), when it suspends every agent that might wake elsewhere, starting them again once it
renews. Only one the last renewal said has no durable copy (and that recorded none since) keeps
running: it can't wake elsewhere. The controller declares a chunk lost `--lost-after` past its lease
([RFC-0009](rfcs/0009-lost-chunks.md), ADR-065):

```mermaid
stateDiagram-v2
    Running --> Lost: chunk lost
    Suspended --> Lost: chunk lost, snapshot not current
    Suspended --> Unlinked: chunk lost, snapshot current
    Lost --> Running: chunk renews (earlier phase back)
    Lost --> Unlinked: moveAfter, durable copy
    Lost --> Failed: moveAfter, no copy
    Failed --> Running: chunk renews
    Unlinked --> Adopted: its chunk reports its copy, if not woken
    Unlinked --> Woken: next call, on a chunk with room
```

- **Lost** keeps the agent's chunk and epoch; calls answer `503 agent_lost` with the time. A
  renewal puts every Lost and Failed agent back in its earlier phase in the same transaction.
- **Unlinked** is Suspended with no chunk at epoch + 1: the next call restores its snapshot (or,
  after `--move-after`, its last backup) on a chunk with room. Once woken from a backup, it
  never lands on the chunk it left until that chunk has uploaded its copy, and that chunk is
  never drained meanwhile.
- **Copies.** A chunk reports the full list of copies it is no longer assigned: each is `keep`,
  `drop` (deleted, or moved on) or `rescue` (woken elsewhere from an older copy: uploaded as the
  named snapshot `rescued-<time>`, then dropped). An agent unlinked at `--move-after` that nobody
  woke is adopted instead: moved forward to that chunk with its current spec, its copy kept. A
  drop deletes only a copy whose uid and epoch still match, in one store transaction. Without an
  answer it keeps them; only a list without a copy ends an agent's wait for it.
- **Stale starts** keep an agent on its chunk if it ran at that epoch (`ran_epoch`); otherwise
  they unlink it to its snapshot.
- **Backups.** A running agent whose class (or `[agents] backup_every`) sets `backupEvery` has
  its workspace and root layer scanned that often and uploaded when they changed, without a
  pause, as its durable copy (`snapshot_current` stays false). A backup is a fuzzy copy, read
  file by file while the agent runs; it claims nothing, uploads on permits of its own, and never
  replaces a suspend's snapshot.
