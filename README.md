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

> **Status: early development.** Phase 1 targets Linux on a single node. Nothing here is stable
> yet, including the API (`basera.dev/v1alpha1`).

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

| Tier | Mechanism | Boundary | Phase 1 |
|---|---|---|---|
| Light | Landlock + seccomp + cgroups v2 + namespaces, no root | Access control on the host kernel. **Single tenant only.** | Building |
| Tier 0 | Wasmtime + V8 isolates | Strong default deny, limited tool surface ([findings](poc/FINDINGS.md)) | Interface only |
| Tier 1 | gVisor (`runsc`) | Tenant boundary | Building |
| Tier 2 | microVM | Tenant boundary, full OS, GPU | Interface only |

## Try it

```sh
cargo build --release
export BASERA_SOCKET=/tmp/basera/basera.sock
BASERA_DAEMON__SOCKET=$BASERA_SOCKET BASERA_DAEMON__STATE_DIR=/tmp/basera/state \
BASERA_HOST__OWNER_TENANT=me ./target/release/baserad &

./target/release/basera doctor            # what this host supports
./target/release/basera apply -f agent.yaml
./target/release/basera get agents
./target/release/basera events researcher --follow
```

with `agent.yaml`:

```yaml
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata:
  name: researcher
spec:
  class: python-dev
  policy:
    net:
      - {proto: tcp, port: 443, host: api.github.com}
```

```text
$ basera get agents
NAME                             PHASE        GENERATION RESOURCE-VERSION
researcher                       Created      1          1
$ basera events researcher
  SEQ  AT                        TYPE       PRINCIPAL        DETAIL
    1  2026-11-29T10:54:37.395Z  applied    local:501        phase=Created
```

Sandboxes arrive in M2. Today an agent is a validated, journalled record whose lifecycle is enforced.

`basera doctor` reports the kernel, the Landlock ABI, seccomp, cgroup v2 delegation, user and
network namespaces, runsc and checkpoint support, KVM and eBPF. Every answer comes from a real
syscall, not from the kernel version.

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
