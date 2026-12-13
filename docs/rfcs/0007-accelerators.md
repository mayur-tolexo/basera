# RFC-0007: Accelerators for agents

| | |
|---|---|
| Status | E1 built (after 0.4.7), experimental until a host with two or more GPUs has run `scripts/gpu-smoke.sh`: F1 to F4, F7, N1, N3 and N4; GPU agents suspend with their files only. F5 and F6 (checkpoint stamps, deprecation, upgrade) are E2 |
| Builds on | RFC-0001 (drivers), RFC-0003 (gVisor tier), RFC-0004 (cluster mode), ADR-053 (checkpoints across runsc upgrades) |

## Summary

An agent can ask for accelerators by class, `spec.resources.accelerators: {"nvidia.com/gpu": 1}`.
A chunk finds the devices its host gave it through a per-vendor driver, says which of them its
runsc can actually drive, and attaches whole devices to agents at sandbox start. The router counts
devices per class without knowing any vendor. NVIDIA on the gVisor tier (nvproxy) is the only
driver in this RFC; the API, the capacity model and the checkpoint stamps are vendor-neutral.

Most of the design is about versions. nvproxy supports an exact list of driver versions per runsc
release, and a GPU memory checkpoint is tied to the driver and the device model. So a chunk checks
compatibility before it offers a device, every checkpoint records what it needs, and a checkpoint
that no longer restores anywhere is marked deprecated and can be upgraded to one that restores its
files.

## Problem

| Today | Effect |
|---|---|
| Sandboxes get no devices beyond `/dev/null` and friends | No CUDA, so no model inference, training or GPU notebooks in an agent |
| `placement.selector: {accel: gpu}` only picks a chunk | Two agents on a GPU chunk can't be told which device is whose, or that none is left |
| runsc's nvproxy supports listed driver versions only: the pinned release lists 39 (`runsc nvproxy list-supported-drivers`, branches 535 to 620, exact point releases) | A host driver one point release off fails at sandbox start, with nothing earlier saying so |
| A memory checkpoint's stamp records runsc and the OCI version | A GPU checkpoint restored under another driver or device model fails, after the restore is tried |

## Goals and non-goals

Goals:

1. **F1.** `spec.resources.accelerators` maps a class (`nvidia.com/gpu`) to a count. An agent gets
   that many whole devices of the class, or does not start: `409 accelerators_unavailable`.
2. **F2.** The router places by free devices per class, on top of CPU and memory, with no vendor
   logic. Chunks label themselves with each class's attributes (model, memory), so the existing
   `placement.selector` picks a model.
3. **F3.** A device is attached to one agent at a time, from sandbox start to stop, and returns to
   the chunk's free set when the agent stops, is suspended or dies.
4. **F4.** A chunk offers a class only if its driver reports the host compatible with a runsc the
   chunk carries. Otherwise it offers none of that class and says why in its status, a metric and
   `basera doctor`. It never uses `--nvproxy-allow-unsupported-driver`.
5. **F5.** A memory checkpoint of an agent with accelerators records each class's driver version,
   device model and the runsc that wrote it. Placement restores it only on a chunk that matches; a
   restore that can't match is refused with the reason before runsc runs.
6. **F6.** A memory checkpoint that no chunk can restore is reported `deprecated` with the reason.
   Its agent resumes from its files (workspace and root overlay), journalled `restore_failed`, as
   ADR-053 does today. `POST .../snapshots/{name}/upgrade` turns a deprecated snapshot into a
   files-only one ahead of that, freeing its memory image.
7. **F7.** `basera doctor --accelerators` answers, before an upgrade, whether a target runsc or a
   target driver version is compatible with every chunk's host, and which chunks it would leave
   without devices.

Non-goals: sharing one device between agents (time-slicing has no memory isolation; MIG is a
follow-up, see Open questions), attaching a device to a running sandbox (gVisor fixes devices at
start), accelerators on the Light tier (it has no ioctl filter, so a device is the host's driver
surface), vendors without a gVisor proxy (AMD, Intel: their drivers return `unsupported` until one
exists), and deciding which devices a chunk owns (that is the host's or the cluster's job: a
Kubernetes device plugin or DRA claim on the chunk's pod, or the daemon's config).

## Proposal

```mermaid
flowchart LR
    API["agent spec<br/>accelerators by class"]:::cp --> R["router<br/>free devices per class"]:::cp
    R --> C["chunk<br/>accelerator drivers"]:::dp
    H[("devices the host gave<br/>the chunk, as CDI specs")]:::store --> C
    C -->|"compatible?<br/>driver in runsc's list"| V["runsc<br/>current or previous"]:::star
    C -->|"start with devices<br/>and --nvproxy"| S["gVisor sandbox"]:::dp
    S -->|"checkpoint stamped<br/>driver, model, runsc"| K[("checkpoint")]:::store

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

### The driver

One Rust trait per vendor, beside `Isolator` (RFC-0001):

| Method | Does | NVIDIA |
|---|---|---|
| `class()` | The class it serves | `nvidia.com/gpu` |
| `discover()` | The devices this chunk may use, each with an id and attributes | Reads the CDI specs (`/etc/cdi`, `/var/run/cdi`) the host or the device plugin wrote, limited to `[accelerators] nvidia.devices` (`all` by default) |
| `compatible(runsc)` | `Ok` or the reason a runsc can't drive these devices | Host driver version (`/sys/module/nvidia/version`) in `runsc nvproxy list-supported-drivers` |
| `attach(devices, spec, args)` | Adds device nodes, mounts and env to the OCI spec and flags to runsc | CDI edits for the chosen devices, `--nvproxy`, `--nvproxy-allowed-driver-capabilities=compute,utility` |
| `stamp()` | What a checkpoint must match | `{driver: "615.71.09", model: "<product name>"}` |

CDI keeps the injection itself vendor-neutral: a CDI spec already lists the device nodes, driver
libraries and env a device needs. What stays vendor-specific is how gVisor is told to proxy the
device (`--nvproxy`, `--tpuproxy`), how the driver version is read, and the compatibility list.

### Compatibility

A chunk carries the runsc it starts with and the one before it (ADR-053). For each class it uses
the newest runsc whose list holds the host's driver. If neither does, it offers none of that class:

| Host driver in | Chunk offers devices | Sandboxes with devices run on |
|---|---|---|
| current runsc's list | yes | current runsc |
| only the previous runsc's list | yes, with a `DriverAging` condition | previous runsc |
| neither | no, `AcceleratorsUnavailable: driver 615.71.11 is not supported by runsc release-20261123.2 or release-20261019` | none |

So a Basera upgrade whose runsc drops a driver still in use keeps those hosts serving for one
release, and says so; the next upgrade needs the driver upgraded first.

### Capacity and placement

A chunk's capacity and reservations gain `devices: {class: count}`; the router treats a missing
class as zero, and filters on it exactly as on CPU and memory. Each device class adds labels
`basera.dev/accelerator.<class>.model` and `.memory` to the chunk, so `placement.selector` picks a
model without new API. A chunk reserves specific device ids per agent and releases them on stop.

Warm slots carry no devices, since gVisor can't add one later: an agent with accelerators always
starts cold. Freeze keeps its devices; suspend releases them.

### Checkpoints, deprecation and upgrade

The checkpoint stamp (`runtime.json`) gains `accelerators: {class: {driver, model}}`. A restore
places on a chunk whose runsc, OCI version and accelerator stamps all match. The router learns
each chunk's stamps from its heartbeat, so this is a filter, not a retry loop.

| Change on the fleet | Memory checkpoints of GPU agents |
|---|---|
| Basera upgrade, same runsc | Restore as before |
| Basera upgrade with a new runsc | Restore on the previous runsc, which the chunk keeps (ADR-053) |
| Driver upgraded on some hosts | Restore on hosts still on the old driver and the same model |
| Driver upgraded on every host with that model | `deprecated`: resume from files, or upgrade the snapshot |

Rolling a driver upgrade safely: `basera doctor --accelerators --driver 615.78.08` first; drain
the host (its agents suspend and restore elsewhere where stamps match); upgrade; the chunk probes
again on start. Named snapshots and suspended agents list `memory: current | deprecated (reason)`
from the chunks the router sees now. `POST .../snapshots/{name}/upgrade` rewrites a snapshot
without its memory image, so the next restore starts its processes fresh over its files, on any
chunk. Converting the memory image itself to another driver is not possible: the device state in
it belongs to that driver.

## Requirements

Non-functional:

| # | Requirement |
|---|---|
| N1 | Isolation: devices reach a sandbox only through gVisor's proxy for that vendor, with only `compute,utility` capabilities; a device is never in two running sandboxes |
| N2 | A start with accelerators adds at most 100 ms to the same start without, beyond what the device itself takes to initialize (estimated; the implementation measures both) |
| N3 | Operability: `basera_accelerators{class,state="free\|used\|unavailable"}`, a chunk condition with the reason, and `basera doctor` show every compatibility problem before an agent hits it |
| N4 | Compatibility: agents without accelerators see no change; older routers and chunks never get accelerator agents (see Compatibility) |

## Alternatives considered

| Option | For | Against | Verdict |
|---|---|---|---|
| **Per-vendor driver in the chunk, CDI for injection, class counts in the router** | Router stays vendor-free; CDI is what device plugins and DRA already write | One trait to own per vendor | Chosen |
| Vendor logic in the router (`gpus: 2`, NVIDIA models) | Simplest for one vendor | The router and API change for each vendor | Rejected |
| A Kubernetes pod per GPU agent, devices from DRA | Cluster allocators own the device | Not Basera's model (RFC-0004): a pod start per agent, no single-host mode | Rejected for Basera; a platform may still run one chunk per GPU |
| `--nvproxy-allow-unsupported-driver` | Works on any driver | The ioctl ABI may differ, which is the isolation boundary | Rejected |
| Keep a runsc per driver version | Every driver works | N runsc builds per release to test and ship | Rejected; current and previous cover a rolling upgrade |

## Compatibility

- **API.** `spec.resources.accelerators` is new and optional. An older daemon rejects it as an
  unknown field rather than starting the agent without devices.
- **Rolling upgrade.** An older chunk reports no `devices`, so a new router never places an
  accelerator agent there. An older router never sees accelerator agents, because the API that
  accepts them is the new one.
- **Checkpoints.** A stamp without `accelerators` belongs to an agent without devices and restores
  as today. A new field in an old daemon's stamp reader is ignored, and that daemon has no
  accelerator agents to restore.

## Open questions

1. **GPU memory checkpoints on the pinned runsc.** Whether upstream nvproxy can checkpoint and
   restore a sandbox holding a GPU, and how long that takes per GB of device memory. A PoC on one
   host settles it before the checkpoint part is built; until then GPU agents suspend files-only.
2. **MIG.** Whether nvproxy drives MIG instances. If it does, each MIG profile becomes its own
   class (`nvidia.com/mig-1g.10gb`), with no change to the router.
3. **Driver capabilities.** Whether `graphics` or `video` are worth allowing per class; the
   default keeps `compute,utility`.

## Appendix: the NVIDIA driver's start sequence

1. `discover()` once at chunk start, and again on SIGHUP: CDI specs for `nvidia.com/gpu`, product
   name and memory from each device's CDI annotations or `nvidia-smi -q -x` if present.
2. `compatible()` against each runsc the chunk carries; the result goes into the chunk's status.
3. For each start: reserve device ids, `attach()` the CDI edits for exactly those ids, add
   `--nvproxy` to that sandbox's runsc arguments, and record the ids with the agent so a daemon
   restart knows which are in use.
