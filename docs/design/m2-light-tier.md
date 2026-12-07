# M2 design: the Light tier

Status: Implemented in 0.1.0 (M2), and kept current with the code.

The Light tier runs an agent's commands on the host kernel behind namespaces, seccomp, cgroups
and three stacked Landlock rulesets. It is access control for one trusted owner, not a tenant
boundary (RFC-0001 F10). This note fixed the mechanics M2 built; it is kept current with the code.
RFC-0001 remains the design.

## Shape

```mermaid
flowchart LR
    D["baserad<br/>multi-threaded, never sandboxed"]:::cp -->|"spawn + init request on fd 3"| I["basera-exec --init<br/>pid 1 of the agent"]:::dp
    D -->|"Spawn + stdio fds<br/>over fd 5"| I
    I -->|"fork per exec"| C["child"]:::dp
    C -->|"no_new_privs, seccomp,<br/>3 x Landlock, execve"| P["agent command"]:::star
    I --- NS["agent namespaces<br/>new root, /workspace"]:::dp

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

### Agent start (`basera-exec --init`)

1. Join the agent's cgroup leaf, if the host delegates one: `cpu.max`, `memory.max` (with
   `memory.swap.max = 0`) and `pids.max` (4096 when limits are set) from `spec.resources`.
2. `unshare(CLONE_NEWUSER | CLONE_NEWNS | CLONE_NEWNET | CLONE_NEWPID | CLONE_NEWUTS |
   CLONE_NEWIPC)`. Write `uid_map` and `gid_map` mapping the daemon's uid to 0 inside, with
   `setgroups` set to `deny`, and set the hostname.
3. Fork. The child is pid 1 of the new pid namespace and reaps orphans.
4. **Build a new root on a tmpfs:**
   - read-only bind mounts of `/usr`, `/bin`, `/sbin`, `/lib`, `/lib64`, `/lib32` and `/etc`;
   - `/dev/null`, `/dev/zero`, `/dev/full`, `/dev/random`, `/dev/urandom` and `/dev/tty`;
   - a fresh `/proc` and a tmpfs `/tmp`;
   - the agent's workspace at `/workspace`, and the egress socket at `/run/basera/egress.sock`.

   Then `pivot_root`, detach the old root, and remount the root read-only.
5. The daemon's socket, its state directory and `/home` are not mounted, so they don't exist inside.
   This is the barrier for the control socket on kernels before Landlock ABI 9, which adds
   `ResolveUnix` for pathname Unix sockets.
6. The network namespace has only loopback. A relay on 127.0.0.1:3128 forwards to the daemon's
   egress gateway through the bind-mounted socket; nothing else leaves.
7. pid 1 builds the seccomp programs and the three Landlock rulesets once, reports its host pid
   on fd 4, and serves commands on fd 5.

### Each exec

1. The daemon sends `Spawn` (argv, env, cwd) on fd 5, with the command's stdin, stdout and
   stderr as three descriptors.
2. pid 1 forks. The child `dup2`s its stdio, calls `setpgid` and `chdir`, then:
   - sets `PR_SET_NO_NEW_PRIVS`;
   - installs the prepared seccomp filter;
   - applies the three prepared Landlock rulesets (platform, tenant, agent), each with
     `restrict_self`;
   - `execve`s.
3. A setup failure comes back on fd 5 as `Failed {stage, errno}`, so a missing or forbidden
   program is told apart from a program that exited non-zero.

Every exec is an independent process, so concurrent execs need no coordination: they share only
the namespaces.

## Decisions to confirm

| # | Decision | Why | Alternative |
|---|---|---|---|
| D1 | The Light tier **requires** user, mount and net namespaces, and refuses to start otherwise. | Without a mount namespace the control socket is reachable, because Landlock before ABI 9 (`ResolveUnix`) can't block `connect()` to pathname Unix sockets. | Run Landlock-only with weaker isolation. Rejected: a silent downgrade breaks requirement 2 of Landlock usage ("never silently weaker"). |
| D2 | Commands run as **root inside the user namespace** (one uid mapping). Seccomp denies `mount`, `umount2`, `pivot_root`, `unshare`, `setns`, `bpf`, `ptrace`, `keyctl`, `kexec_*`, `init_module` and similar. | Mapping a second uid needs the setuid `newuidmap` helper or privilege, and an unprivileged daemon has neither. Root in a user namespace has no power over host objects. | A non-root uid through `newuidmap` where installed. Later, an opt-in. |
| D3 | Seccomp is a **denylist** (as ADR-010 noted). | Agents run arbitrary toolchains. | An allowlist per AgentClass, later. |
| D4 | No cgroup delegation (and no root daemon unless `light.allow_root`): refuse an agent with `spec.resources`, and otherwise run without limits only if `light.allow_without_cgroup = true` (default `false`). | A trusted owner's dev box may not delegate cgroups, but the default should not silently lack limits. | Always refuse without cgroups. |
| D5 | `policy_denied` is journalled when Basera observes the denial: `execve` refused by policy (`Failed` reports `EACCES` or `EPERM`), and the filesystem tools from M6. A program that gets `EACCES` internally is recorded only as its exit code and stderr. | Basera can't see inside an arbitrary program. Landlock audit records (ABI 7+) go to the kernel audit log, which an unprivileged daemon can't read. | Read audit records when running as root. Later, behind the doctor probe. |
| D6 | New kinds: `AgentClass` (tenant), `RuntimeClass` (platform, status written from the driver's capabilities) and `Policy` (the tenant layer is the tenant's `Policy` named `default`). The platform layer comes from configuration plus fixed denies. The agent layer is `Agent.spec.policy` if set, else `AgentClass.spec.policy`. | Matches RFC-0001's kinds with the least new surface. (No `Tenant` kind was built; `Quota` was added later.) | Put the tenant layer in configuration. Rejected: it's per tenant. |
| D7 | Superseded: no blob store or journal retention was built. Exec output is clipped to 4 KiB inside the journal entry. | RFC-0001 "Journal". | — |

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
