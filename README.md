<p align="center">
  <img src="docs/assets/basera-mascot.svg" width="180" alt="Basera mascot: a small bird asleep on a branch under a crescent moon">
</p>

<h1 align="center">Basera</h1>

<p align="center"><em>Where agents rest, and wake on demand.</em></p>

<p align="center">
  <a href="https://github.com/mayur-tolexo/basera/actions/workflows/ci.yml"><img src="https://github.com/mayur-tolexo/basera/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache-2.0"></a>
</p>

Basera runs AI agents in isolated, suspendable sandboxes. An agent is a durable record, not a
process: Basera starts it in a sandbox when there is work and parks it when it goes idle. The next
request wakes it with its files and, on tiers that support it, its memory intact.

*Basera* (बसेरा) is the place birds roost for the night and leave in the morning.

> **Status: early development.** The Light tier runs on Linux today; the API (`basera.dev/v1alpha1`)
> may still change.

## Concepts

| Concept | What it is |
|---|---|
| Agent | A durable agent: identity, workspace, desired state. Addressed by tenant and name. |
| AgentClass | A template: root filesystem, runtime class, resources, default policy. |
| RuntimeClass | A sandbox driver and its settings. Phase 1: **Light** (Landlock, seccomp, namespaces) and **gVisor**. |
| Pool | Warm workers, so a waking agent does not wait for a sandbox to boot. |
| Policy | File and network rules in three layers (platform, tenant, agent). Each layer can only narrow the one before. |
| Journal | An append-only log of every tool call, file write, process, network decision and denial. Audit, watch, replay and fork are built on it. |
| ResourceDefinition, ToolSet | How you extend Basera with new kinds and new MCP tools without changing the core. |

Everything is a resource with `apiVersion`, `kind`, `metadata`, `spec` and `status`, served by one
generic API. The design is in [RFC-0001](docs/rfcs/0001-core-model.md).

## Sandbox tiers

Every tier runs any Linux program, so agents can use whatever language or tool the task needs.

| Tier | Mechanism | Boundary | Status |
|---|---|---|---|
| Light | Landlock + seccomp + cgroups v2 + namespaces, no root | Access control on the host kernel. **Single tenant only.** | Available |
| gVisor | `runsc` user-space kernel | Tenant boundary for untrusted, multi-tenant use | Planned (M6) |
| microVM | Firecracker / Cloud Hypervisor | Strongest isolation, full OS, GPU | Interface only |

## Try it

On Linux (kernel 5.13+ with unprivileged user namespaces; no root needed):

```sh
cargo build --release
export PATH="$PWD/target/release:$PATH"
basera up                      # keep this running; state lives in ~/.basera
```

In another terminal:

```sh
basera exec demo -- sh -c 'echo hello from $(hostname); uname -r'
basera exec demo -- python3 -c 'import sys; print(sys.version)'
basera cp app.c demo:app.c && basera exec demo -- sh -c 'cc -o app app.c && ./app'
basera python demo -c 'x = 41'
basera python demo -c 'x + 1'                       # 42: the interpreter keeps state
basera start demo -- python3 -m http.server 8000    # background process
basera ps demo
basera events demo                                  # everything the agent did
```

The agent `demo` is created on first use from the `default` class. Its files persist in
`/workspace` between calls. It parks itself after 10 idle minutes and wakes on the next call.

### Give Claude Code (or any MCP client) a sandbox

```sh
claude mcp add basera -- basera mcp --agent my-project
```

The agent gets the 14 tools: `exec`, `fs_read`, `fs_write`, `fs_list`, `fs_stat`, `fs_exists`,
`fs_remove`, `fs_move`, `process_start`, `process_get`, `process_list`, `process_logs`,
`process_kill` and `interpreter_run`. Every call runs inside the sandbox and is journalled.

### Let an agent reach the internet, safely

Agents start with no network. Grant hosts in the agent's (or its class's) policy:

```yaml
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata:
  name: researcher
spec:
  class: default
  policy:
    net:
      - {proto: tcp, port: 443, host: pypi.org}
      - {proto: tcp, port: 443, host: "*.pythonhosted.org"}
      - {proto: tcp, port: 443, host: "*.github.com"}
```

```sh
basera apply -f researcher.yaml
basera exec researcher -- pip download requests     # allowed
basera exec researcher -- curl https://example.com  # 403 from the gateway
basera events researcher | grep net_                # every decision, recorded
```

Tools such as curl, pip, npm, git, Python, Go and Node pick up the gateway on their own through
the standard proxy variables. Loopback, private and link-local addresses (including cloud
metadata) are refused even if listed.

### Call it from any language

Each tool is one HTTP endpoint on the daemon's socket:

```sh
curl --unix-socket ~/.basera/run/basera.sock \
  -X POST http://basera/apis/basera.dev/v1alpha1/agents/demo/tools/exec \
  -d '{"program": "node", "args": ["-e", "console.log(6 * 7)"]}'
# {"stdout":"42\n","stderr":"","exit_code":0,"truncated":false}
```

### What the sandbox enforces

| | |
|---|---|
| Files | Only `/workspace` is writable. System directories are read-only, and the rest of the host (your home, the daemon's socket and state) does not exist inside. |
| Policy | Three stacked Landlock rulesets (platform, tenant, agent). A later layer can only narrow an earlier one. |
| Network | A private network namespace. The only way out is the egress gateway, which allows the hosts the policy lists and refuses internal addresses such as cloud metadata. |
| Syscalls | `no_new_privs`, plus a seccomp filter that blocks mount, namespace, ptrace, BPF and kernel-admin calls. |
| Resources | cgroup v2 CPU, memory and pid limits when the host delegates a cgroup. |
| Audit | Every tool call, file write, process and denial goes in the journal (`basera events`). |

Measured in a Linux VM: **7.5 ms** to create a sandbox and run the first command, and **3.1 ms**
per command after that.

### Add your own kind

A `ResourceDefinition` adds a kind with a JSON Schema. It gets validation, storage, a journal and
watch, with no change to Basera:

```yaml
apiVersion: basera.dev/v1alpha1
kind: ResourceDefinition
metadata:
  name: notebooks.example.com
spec:
  group: example.com
  kind: Notebook
  plural: notebooks
  scope: Tenant
  versions:
    - name: v1
      schema:
        type: object
        required: [image]
        properties:
          image: {type: string}
```

### Configuration

Settings come from `/etc/basera/basera.toml` (or `--config`) and from `BASERA_<SECTION>__<KEY>`
variables:

```toml
[daemon]
state_dir = "/var/lib/basera"
socket = "/run/basera/basera.sock"
log_level = "info"      # RUST_LOG overrides per module
log_format = "text"     # or json

[host]
owner_tenant = "me"     # the only tenant allowed on the Light tier
```

## Develop

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
scripts/linux-test.sh      # the same checks plus doctor inside a Linux container (needs Docker)
```

The workspace builds on Linux, macOS and Windows. Sandbox drivers are Linux-only for now; on other
systems they return a clear `Unsupported` error. See [CONTRIBUTING.md](CONTRIBUTING.md).

## Documents

- [RFC-0001: core model](docs/rfcs/0001-core-model.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Phase 1 plan](docs/PLAN.md)
- [Decisions](docs/DECISIONS.md)
- [Tier 0 PoC findings](poc/FINDINGS.md)

## License

Apache-2.0. See [LICENSE](LICENSE).
