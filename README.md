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
cargo run -p basera-cli -- doctor        # what this host supports
cargo run -p baserad -- --config dev.toml
```

`basera doctor` reports the kernel, the Landlock ABI, seccomp, cgroup v2 delegation, user and
network namespaces, runsc and checkpoint support, KVM and eBPF. Every answer comes from a real
syscall, not from the kernel version.

A minimal `dev.toml`:

```toml
[daemon]
state_dir = "/tmp/basera"
socket = "/tmp/basera/basera.sock"
log_level = "debug"

[host]
owner_tenant = "me"
```

Every setting can also be passed as `BASERA_<SECTION>__<KEY>`, for example
`BASERA_DAEMON__LOG_FORMAT=json`.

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
