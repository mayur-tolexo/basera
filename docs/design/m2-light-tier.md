# M2 design: the Light tier

The Light tier runs an agent's commands on the host kernel behind namespaces, seccomp, cgroups
and three stacked Landlock rulesets. It is access control for one trusted owner, not a tenant
boundary (RFC-0001 F10). This note fixes the mechanics M2 builds. RFC-0001 remains the design.

## Shape

```mermaid
flowchart LR
    D["baserad<br/>multi-threaded, never sandboxed"]:::cp -->|"spawn + policy on fd 3"| I["basera-exec --init<br/>pid 1 of the agent"]:::dp
    D -->|"spawn per exec + policy on fd 3"| E["basera-exec"]:::dp
    E -->|"setns user mnt net pid<br/>of the init"| NS["agent namespaces<br/>new root, /workspace"]:::dp
    E -->|"no_new_privs, seccomp,<br/>3 x Landlock, execve"| P["agent command"]:::star
    P --- NS

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

### Agent start (`basera-exec --init`)

1. `unshare(CLONE_NEWUSER | CLONE_NEWNS | CLONE_NEWNET | CLONE_NEWPID)`. Write `uid_map` and
   `gid_map` mapping the daemon's uid to 0 inside, with `setgroups` set to `deny`.
2. Fork. The child is pid 1 of the new pid namespace and reaps orphans.
3. **Build a new root on a tmpfs:**
   - read-only bind mounts of `/usr`, `/bin`, `/lib`, `/lib64` and `/etc`;
   - `/dev/null`, `/dev/zero`, `/dev/full`, `/dev/urandom` and `/dev/tty`;
   - a fresh `/proc` and a tmpfs `/tmp`;
   - the agent's workspace at `/workspace`.

   Then `pivot_root`, and detach the old root.
4. The daemon's socket, its state directory and `/home` are not mounted, so they don't exist inside.
   This is the barrier for the control socket. Landlock can't stop `connect()` to a pathname Unix
   socket.
5. The network namespace has only loopback (brought up), with no route out. Egress through the
   gateway comes in M5.
6. If the host delegates a cgroup v2 subtree, the init joins a per-agent leaf with `cpu.max`,
   `memory.max` and `pids.max` set from `spec.resources`.

### Each exec (`basera-exec`)

1. Read the request from fd 3: the policy layers, argv, env, cwd, the init's pid and the cgroup path.
2. Join the cgroup, then `setns` into the init's user, mount, net and pid namespaces. This is why
   the helper must be single-threaded: a multi-threaded process can't join a user namespace.
3. Fork, so the child lands in the pid namespace. The child then:
   - sets `PR_SET_NO_NEW_PRIVS`;
   - installs the seccomp filter;
   - applies three Landlock rulesets (platform, tenant, agent), each with `restrict_self`;
   - closes fd 3 and `execve`s.
4. The parent waits and exits with the child's status. An exec failure is reported on a
   close-on-exec status pipe, so a missing or forbidden program is told apart from a program that
   exited non-zero.

Every exec is an independent process, so concurrent execs need no coordination: they share only
the namespaces.

## Decisions to confirm

| # | Decision | Why | Alternative |
|---|---|---|---|
| D1 | The Light tier **requires** user, mount and net namespaces, and refuses to start otherwise. | Without a mount namespace the control socket is reachable, because Landlock below ABI 6 can't block `connect()` to Unix sockets, and no ABI covers pathname sockets. | Run Landlock-only with weaker isolation. Rejected: a silent downgrade breaks requirement 2 of Landlock usage ("never silently weaker"). |
| D2 | Commands run as **root inside the user namespace** (one uid mapping). Seccomp denies `mount`, `umount2`, `pivot_root`, `unshare`, `setns`, `bpf`, `ptrace`, `keyctl`, `kexec_*`, `init_module` and similar. | Mapping a second uid needs the setuid `newuidmap` helper or privilege, and an unprivileged daemon has neither. Root in a user namespace has no power over host objects. | A non-root uid through `newuidmap` where installed. Later, an opt-in. |
| D3 | Seccomp is a **denylist** (as ADR-010 noted). | Agents run arbitrary toolchains. | An allowlist per AgentClass, later. |
| D4 | No cgroup delegation: refuse an agent with `spec.resources`, and otherwise run without limits only if `light.allow_without_cgroup = true` (default `false`). | A trusted owner's dev box may not delegate cgroups, but the default should not silently lack limits. | Always refuse without cgroups. |
| D5 | `policy_denied` is journalled when Basera observes the denial: `execve` refused by policy (the status pipe reports `EACCES`), and the filesystem tools from M6. A program that gets `EACCES` internally is recorded only as its exit code and stderr. | Basera can't see inside an arbitrary program. Landlock audit records (ABI 7+) go to the kernel audit log, which an unprivileged daemon can't read. | Read audit records when running as root. Later, behind the doctor probe. |
| D6 | New kinds: `AgentClass` (tenant), `RuntimeClass` (platform, status written from the driver's capabilities) and `Policy` (the tenant layer is the tenant's `Policy` named `default`). The platform layer comes from configuration plus fixed denies. The agent layer is `Agent.spec.policy` if set, else `AgentClass.spec.policy`. | Matches RFC-0001's kinds with the least new surface. `Tenant` arrives in M5. | Put the tenant layer in configuration. Rejected: it's per tenant. |
| D7 | Journal entries over 4 KiB (exec output) go to `blobs/<tenant>/<sha256>`, written before the event that references them. Retention deletes events older than `journal.retention` (default 7 days) and then unreferenced blobs. | RFC-0001 "Journal". | — |

## Tests (gated: skip with a reason when the host lacks namespaces)

- Reading `/etc/shadow` and anything outside the granted paths fails.
- Writing `/usr` fails.
- `connect()` to a loopback port that wasn't granted fails (Landlock TCP, ABI ≥ 4).
- An agent-layer grant can't widen the tenant layer: the tenant grants `/workspace` read-only, the
  agent asks for read-write, and the write fails.
- 10 parallel execs on one agent succeed and each sees its own output.
- The daemon's socket and state directory are absent inside the sandbox.
- A Light agent whose tenant isn't `host.owner_tenant` is refused.
- Cold start (create the agent, then the first exec of `true`) is measured, p50 and p95.

These run in the Linux container (privileged, and as a non-root user) and on GitHub's Ubuntu
runner, where unprivileged user namespaces work (M0 doctor output).
