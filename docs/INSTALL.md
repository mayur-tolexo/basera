# Installing Basera

| Platform | Recommended | Sandboxes run in |
|---|---|---|
| Linux, kernel 5.13+ | `scripts/install.sh`: static binaries and a systemd user service | Your kernel, under your user |
| macOS, Windows | The container image | The container runtime's Linux VM |
| Linux server, untrusted agents | Run `baserad` as root with [`runsc`](https://gvisor.dev/docs/user_guide/install/) installed; agents use `runtimeClass: gvisor` (see "gVisor hosts" below) | gVisor's user-space kernel |

```mermaid
flowchart LR
    I["install.sh"]:::cp --> D["download<br/>basera-ARCH-unknown-linux-musl.tar.gz"]:::star
    D --> V{"sha256<br/>matches"}:::cp
    V -->|"no"| X["stop · nothing installed"]:::store
    V -->|"yes"| B["~/.local/bin<br/>basera · baserad · basera-exec"]:::dp
    B --> AA{"AppArmor restricts<br/>user namespaces"}:::cp
    AA -->|"yes"| P["/etc/apparmor.d/basera<br/>via sudo"]:::dp
    AA -->|"no"| S
    P --> S["systemd user service<br/>Delegate=yes"]:::dp
    S --> R["basera up<br/>running · limits enforced"]:::dp

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

## Linux

```sh
curl -fsSL https://raw.githubusercontent.com/mayur-tolexo/basera/main/scripts/install.sh | sh
```

| Option | Effect |
|---|---|
| `--version v0.12.4` | A specific release instead of the latest |
| `--prefix DIR` | Install somewhere other than `~/.local/bin` |
| `--from PATH` | Install from a downloaded tarball or a directory of binaries (offline installs, CI) |
| `--no-service` | Don't install the systemd user service; run `basera up` yourself |
| `--no-apparmor` | Don't install the AppArmor profile |
| `BASERA_DOWNLOAD_BASE=URL` | Download release assets from a mirror |

**What it needs.**
- Unprivileged user and network namespaces, Landlock and seccomp. `basera doctor` checks each one
  by making the real call.
- Debian 12+, Ubuntu 22.04+, Fedora 38+, Arch and Alpine all qualify. RHEL 9 needs
  `user.max_user_namespaces` raised above 0.

**Resource limits.** The service has `Delegate=yes`, so systemd gives it its own cgroup subtree.
Basera then gives each agent a leaf cgroup with `cpu.max`, `memory.max` and `pids.max`.
- Without delegation (for example, `basera up` from a plain shell), agents that request limits are
  refused rather than run unlimited.
- `basera up --allow-without-cgroup` runs agents that ask for no limits.

**Open files.** One daemon serves every agent's sockets, and raises its open-file limit to the
hard limit when it starts. An agent holds at most about 850 descriptors
([ADR-094](DECISIONS.md#adr-094-one-agent-cant-take-the-daemons-file-descriptors-2026-12-30)), so
keep the hard limit (systemd `LimitNOFILE`, a container's `nofile` ulimit) above that times the
agents a node runs.

**Ubuntu 23.10 and later.** AppArmor lets unprivileged programs create user namespaces but strips
their capabilities. The installer adds a profile (`dist/apparmor/basera`) for the three binaries
at their installed paths, granting `userns` and nothing else. If you move the binaries, run the
installer again. The alternative is the system-wide
`sysctl kernel.apparmor_restrict_unprivileged_userns=0`.

To upgrade or remove it, see [Upgrade and uninstall](#upgrade-and-uninstall).

## gVisor hosts

The gVisor tier needs root, because `runsc checkpoint` and `restore` refuse to run rootless.
One command sets it up:

```sh
curl -fsSL https://raw.githubusercontent.com/mayur-tolexo/basera/main/scripts/install.sh | sh -s -- --gvisor
sudo basera exec demo -- uname -a        # 4.19.0-gvisor
```

It installs the binaries to `/usr/local/bin`, then a checksum-verified `runsc`. It runs Basera as
the system service `basera-gvisor` (state in `/var/lib/basera/.basera`, socket `/run/basera/basera.sock`),
with:
- **per-sandbox cgroups** (`Delegate=yes`, `gvisor.cgroups = true`), so each agent's
  `resources` are enforced by the kernel;
- **a 60 s stop timeout.** On stop, running agents are checkpointed with their memory, so
  upgrades and restarts lose nothing.

To do it by hand:
1. Install `runsc` from gVisor's releases.
2. Run `baserad` as root, for example from a system service with `Delegate=yes`.
3. Set `gvisor.cgroups = true`.
4. Point an `AgentClass` at `runtimeClass: gvisor`.

On a root daemon:
- **The Light tier is off** unless `light.allow_root = true`, because Light agents would run as the
  host's root. The default class uses gvisor.
- **The control socket** is root's (`/run/basera/basera.sock`), so the CLI runs as root, or
  another user calls the TCP API (`[api] listen`) with a token.

The installed service runs `basera up`, which takes its settings from `BASERA_<SECTION>__<KEY>`
variables in the unit (for example `Environment=BASERA_GVISOR__PLATFORM=kvm`), not from a file.
The TOML below is for a `baserad` you run by hand:

```toml
[gvisor]
runsc = "/usr/local/bin/runsc"
cgroups = true              # each sandbox gets its own cgroup: resources are enforced
# platform = "kvm"          # where /dev/kvm is available; systrap otherwise
# ignore_cgroups = true     # only where runsc can't manage cgroups at all
```

Without `cgroups = true`, agents' `resources` are not enforced on the gVisor tier: Basera logs a
warning at start, and runsc manages cgroups as it always has.

### GPUs

Experimental, and off unless enabled: GPU isolation has been checked on single-GPU hosts only. A
gVisor host with NVIDIA GPUs hands them to agents that ask (`spec.resources.accelerators`,
[GUIDE](GUIDE.md#run-agents-on-gpus)). Basera finds them in the host's CDI specs and checks the
driver against the runsc it runs:

1. Install an NVIDIA driver that the pinned runsc supports (`runsc nvproxy
   list-supported-drivers` lists them, exact point releases), and the NVIDIA Container Toolkit.
2. Write the CDI spec: `sudo nvidia-ctk cdi generate --output=/etc/cdi/nvidia.yaml`.
3. Set `[accelerators] enabled = true` (below; `BASERA_ACCELERATORS__ENABLED=true` for the
   installed service) and restart the daemon: devices are found at start. `sudo basera doctor --accelerators` lists them
   and says which runsc drives them; `scripts/gpu-smoke.sh` then runs `nvidia-smi` and a CUDA
   check in an agent.

```toml
[accelerators]
enabled = true
cdi_dirs = ["/etc/cdi", "/var/run/cdi"]   # a later directory overrides an earlier one
nvidia.devices = "all"                    # or names, indexes or UUIDs: ["0", "GPU-..."]
```

`all` means every GPU whose node the daemon sees only when it owns the host: a daemon outside
any container and not a cluster chunk (or with `nvidia.whole_host = true`). In a container it
offers only the GPUs `NVIDIA_VISIBLE_DEVICES` names, or those `nvidia.devices` lists, and says
so if neither does. A device is one agent's at a time. A host whose driver no runsc here supports offers no GPUs and
says why in `GET /capacity`, the `gvisor` RuntimeClass's status and the start log.

### OCI images

On the gVisor tier an agent (or its class) can name an image as its root filesystem:

```yaml
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: py}
spec: {runtimeClass: gvisor, image: docker.io/library/python:3.12, resources: {cpu: "1", memory: 2Gi}}
```

- **Pulls.** Basera pulls the image for the host's architecture. Layers download in parallel and
  are checked against their digests. They are unpacked into a cache on local disk, shared
  read-only by every agent using that image. `imagePullPolicy` says when a start asks the
  registry again, as for a pod: `IfNotPresent` (the default for a versioned tag) starts offline
  once pulled, `Always` (the default for `:latest` or no tag) checks the tag on every fresh start
  and fails if the registry can't answer, and `Never` uses only the node's cache.
- **Writes.** Writes outside `/workspace` go to the agent's own overlay on local disk. They are
  kept across suspend and removed with the agent. Commands run as uid 1000, so files only root
  can read in the image stay unreadable.
- **Untrusted input.** Images are treated as untrusted. Every path is resolved inside the image
  root, so symlinks can't reach the host. Downloads stop at the declared size. Unpacked size and
  file count are bounded. Only the registries in `[images] registries` (Helm:
  `images.registries`) are allowed; `"*"` adds any registry at a public address, checked on every
  connection.
- **Private registries.** Platform credentials go in a Docker `config.json` named by
  `[images] credentials_file` (Helm: `images.credentialsSecretName`, a Secret with key
  `config.json`). A tenant brings its own as a `RegistryCredential` named by the agent's
  `spec.imagePullSecret`. A private image cached on the node is served only to callers whose
  credentials still pull it. In a cluster, a tenant's credentials reach only the chunks of pools
  that serve it.
- **Root disks.** A root agent's writes outside its workspace go on a filesystem of their own,
  `[agents] root_disk` (default `10Gi`, `"0"` for no limit) unless the agent sets
  `resources.rootDisk`, so one agent can't fill the node.
- **Disk sizes.** `spec.resources.disk` puts the workspace on its own size-limited filesystem,
  which takes root with `CAP_SYS_ADMIN` and e2fsprogs: gVisor hosts and privileged pods have
  both (the official images ship e2fsprogs); unprivileged Light daemons refuse such agents.
- **Policy.** An image agent needs a policy that allows writing and executing in `/tmp`. Its
  root adds nothing beyond that scratch space, so a tenant that narrowed `/tmp` can't be escaped
  this way.

### Crashes and restarts

| Event | What happens |
|---|---|
| A sandbox dies (crash, OOM kill) | The agent becomes `Failed` with the reason (`sandbox exited: OOMKilled`), journalled as `sandbox_exited`. The class's `restartPolicy` decides what's next: `OnDemand` (default) starts it on the next call, `Always` restarts it at once with backoff (1 s doubling to 5 min), `Never` waits until the agent is updated. |
| The daemon stops cleanly | Running gVisor agents are checkpointed with their memory first, then the journal is flushed. After the restart they resume with processes and memory. |
| The daemon crashes | Agents become `Suspended`; their files are kept and the next call starts them. Processes and memory survive only for agents that already had a checkpoint. |
| A checkpoint won't restore (another `runsc` version after an upgrade, a host with other CPU features) | The agent starts fresh over its files (set a CPU feature baseline, below, so checkpoints move between nodes), journalled as `restore_failed` with the reason and counted in `restore_fallbacks_total`. Its processes and memory are gone. |
| A critical daemon task panics | The daemon exits so systemd or Kubernetes restarts it cleanly. |

`basera doctor` reports whether `runsc` and `runsc checkpoint` are available.
`basera get runtimeclasses gvisor -o yaml` shows the tier's capabilities on this host, or why it
is unavailable.

### Snapshots and disk housekeeping

A single daemon can keep a durable copy of every suspended agent: its workspace, and on gVisor its
processes and memory. If the agent's files are later gone from this node while its record in
`basera.db` survives (the state directory moved to a new host with only `basera.db`, a backup
that keeps the database but not the bulky workspaces, files removed by hand), its next start
brings them back from the copy.

```toml
[snapshots]
kind = "s3"                   # or "local" with dir = "/mnt/backup/basera"
s3_endpoint = "https://s3.us-east-1.amazonaws.com"
s3_bucket = "my-basera-snapshots"
s3_credentials_file = "/etc/basera/s3"   # access_key = ... and secret_key = ... lines
```

- The copy is written after each suspend, in the background; calls never wait for it. Each agent
  has one object, replaced on every suspend, and deleting the agent deletes it.
- If a snapshot exists but can't be read, the start fails with 503 rather than run the agent empty.
- Each copy also carries the agent's record (the Agent, its class and its tenant's default
  policy). If `basera.db` itself is lost, start the daemon with the same `[snapshots]` and bring
  the agents back explicitly:

  ```sh
  basera snapshots restore --all --dry-run   # what would come back
  basera snapshots restore --all             # or name them: researcher acme/notebook
  ```

  They return as Suspended and wake from their snapshots on their next call. An agent, class or
  policy that already exists is skipped and reported, never overwritten. Work since an agent's
  last suspend is not in its snapshot.
- With `secret_key_file` set, every snapshot is encrypted before it leaves the node (ADR-055);
  see [GUIDE.md](GUIDE.md#encrypted-snapshots).
- A cluster chunk doesn't use `[snapshots]` for a store; its router keeps snapshots
  (`cluster.snapshots`). It takes only the keys: Helm `cluster.snapshots.keySecretName`.

The same store holds **named snapshots**, which owners take, roll back to and fork from
([SNAPSHOTS.md](SNAPSHOTS.md) is the guide):

```sh
basera snapshot demo before-upgrade             # files; on gVisor memory and processes too
basera snapshots ls demo
basera rollback demo before-upgrade             # same agent, back to that state
basera fork demo demo-try --snapshot before-upgrade   # a new agent starting from it
```

- A running Light agent is frozen while its files are packed (a few milliseconds for a small
  workspace). A running gVisor agent is checkpointed, packed with its files and restored in place,
  so it pauses for the checkpoint, the packing and the restore (runsc's checkpoint and restore
  measured 33 ms and 38 ms on the bench host, ADR-027; packing adds the time to copy its memory
  image).
- Named snapshots live under `named/<tenant>/<agent uid>/` in the store, apart from suspend
  snapshots, and are kept until deleted or until `spec.snapshots.keep` newer ones exist. Deleting
  an agent forgets its named snapshots; their objects go with the janitor's `prune_snapshots`.
- Without `[snapshots]`, the snapshot, rollback and fork calls answer 501.

The janitor runs every 10 minutes by default. It removes files of agents that no longer exist,
checkpoints running agents no longer need, and least recently used images beyond
`image_cache_max` (10 GiB), never an image an agent or class names or `images.prefetch` lists. With
`prune_snapshots = true` it also deletes snapshots whose agent is gone (local and S3). Set
`dry_run = true` first to see what it would remove; it logs every pass that removed something.
Running and frozen agents' files are never touched. See [REFERENCE.md](REFERENCE.md#configuration)
for every option.

## Remote access

The daemon listens on its private socket. To let other machines, CI or a Kubernetes service reach
it, add a TCP listener and give each caller a token:

```toml
[api]
listen = "0.0.0.0:7878"
tls_cert = "/etc/basera/tls.crt"     # PEM chain; without TLS only loopback is accepted
tls_key  = "/etc/basera/tls.key"     # (or allow_plaintext = true behind a mesh that encrypts)
```

```sh
basera token create ci --tenant acme --ttl 30d      # on the host, as the owner; printed once
export BASERA_URL=https://basera.example.com:7878 BASERA_TOKEN=bsr_...
basera exec demo -- uname -a                        # from anywhere
claude mcp add basera -- basera mcp --agent ci-sandbox
```

| | |
|---|---|
| `basera token create NAME --tenant T [--admin] [--ttl 30d]` | Issue a token |
| `basera token list` | All tokens, without secrets |
| `basera token revoke ID` | Takes effect on the next request |
| `--ca FILE` / `BASERA_CA` | Trust a private CA's root, or a self-signed server certificate. A self-signed certificate must be an end-entity one (`basicConstraints=CA:FALSE`). |

Per-tenant limits, set by a platform admin:

```yaml
apiVersion: basera.dev/v1alpha1
kind: Quota
metadata: {name: default}
spec: {maxAgents: 100, maxRunning: 20}
```

### Shared ports

`basera ports AGENT expose PORT` makes a server inside an agent reachable from outside (see
[the guide](GUIDE.md#share-a-port-from-an-agent)). By path it works
everywhere: `/apis/basera.dev/v1alpha1/agents/AGENT/ports/PORT/proxy/`. For URLs like
`https://docs.preview.example.com`, give the daemon a domain and point a wildcard at it:

```toml
[preview]
domain = "preview.example.com"
```

- **DNS:** a wildcard record, `*.preview.example.com`, to the daemon (or the load balancer in
  front of it).
- **TLS:** a wildcard certificate for `*.preview.example.com` as `api.tls_cert`/`tls_key`, or
  terminate TLS at a proxy or Ingress in front; the daemon routes by the `Host` header either way.
- **Auth:** a slug takes the same bearer tokens as the API, of the agent's tenant; `--public`
  ports take none.

## Container image

```sh
docker run -d --name basera --restart unless-stopped \
  --security-opt seccomp=unconfined --security-opt apparmor=unconfined --security-opt systempaths=unconfined \
  -v basera:/home/basera/.basera ghcr.io/mayur-tolexo/basera
docker exec basera basera exec demo -- python3 -c 'print("hello")'
```

Why each flag is needed, measured by removing them one at a time:

| Flag | Without it |
|---|---|
| `seccomp=unconfined` | Docker's default seccomp profile blocks creating user namespaces |
| `apparmor=unconfined` | Docker's default AppArmor profile blocks the mounts that build the sandbox root |
| `systempaths=unconfined` | Docker masks parts of `/proc`, and the kernel refuses a fresh `/proc` mount inside a user namespace while they're masked |

`--privileged` isn't needed and isn't recommended. The daemon in the container runs as uid 1000
with no added capabilities, and Basera's own sandbox applies inside it.

**Using it from the host.**
- **The CLI:** `docker exec -i basera basera …` (an alias works well).
- **MCP clients:** `docker exec -i basera basera mcp --agent NAME`.
- **Copying files:** `basera cp` reads paths inside the container, so mount a host directory if
  you want to copy from it (`-v "$PWD":/work`).

**What agents can run.** Agents see the image's `/usr` read-only: Python 3 with pip and venv,
Node.js with npm, git, curl, jq and gcc/g++/make. To add tools, build on the image:

```dockerfile
FROM ghcr.io/mayur-tolexo/basera
USER root
RUN apt-get update && apt-get install -y --no-install-recommends golang && rm -rf /var/lib/apt/lists/*
USER basera
```

**Limits in a container.** Give the container its own cgroup namespace (Docker does this by
default with cgroup v2). Limits then work when the container's cgroup is writable by the daemon
user. Otherwise agents run without limits (`--allow-without-cgroup` is the image default).

## Kubernetes

The Helm chart in `deploy/helm/basera` runs one Basera node: a StatefulSet with one pod, a
persistent volume for agents, workspaces and the journal, and a Service for the API and metrics.

```sh
# From a release (OCI chart on ghcr.io), or from a checkout: deploy/helm/basera
helm install basera oci://ghcr.io/mayur-tolexo/charts/basera                       # Light, single tenant
helm install basera oci://ghcr.io/mayur-tolexo/charts/basera --set runtime=gvisor  # gVisor, multi-tenant
kubectl exec basera-0 -- basera exec demo -- uname -a
```

Measured on kind (Kubernetes 1.35, arm64, image already on the node): **5.3 s** from
`helm install` to the first command's output with Light, and **4.2 s** with gVisor. Inside the pod,
`basera bench` gives the same numbers as on a host (see [PERFORMANCE.md](PERFORMANCE.md#on-kubernetes)).

**From your machine.** The chart creates an admin token in a Secret (`basera-admin`). It keeps
that token across upgrades, and the daemon registers it at start.

```sh
kubectl port-forward svc/basera 7878 &
export BASERA_URL=http://localhost:7878
export BASERA_TOKEN=$(kubectl get secret basera-admin -o jsonpath='{.data.token}' | base64 -d)
basera exec demo -- uname -a
basera token create ci --tenant default --ttl 30d       # a narrower token for CI or an app
```

The chart's `janitor` values set disk housekeeping on every daemon pod (see
[Snapshots and disk housekeeping](#snapshots-and-disk-housekeeping)).

Inside the cluster, apps call `http://basera.<namespace>:7878` with a token. Set
`api.tlsSecretName` to a `kubernetes.io/tls` Secret to serve TLS. Without it the API is plaintext,
so keep it behind a mesh that encrypts, or a NetworkPolicy.

**Observability.**
- **Prometheus:** pods carry `prometheus.io/scrape` annotations. With the Prometheus Operator,
  set `metrics.serviceMonitor.enabled=true`.
- **Grafana:** import `dist/grafana/basera-dashboard.json`.
- **Traces:** set `tracing.otlpEndpoint` to your collector.

**Values worth knowing.**

| Value | Default | |
|---|---|---|
| `runtime` | `light` | `light` (single tenant, fastest) or `gvisor` (tenant boundary, suspend keeps memory) |
| `security` | `privileged` | `unconfined`: Light without privileges, on Kubernetes 1.33+ with user namespaces (see below) |
| `tenant` | `default` | The tenant that owns the installation |
| `agents.idleTimeout`, `agents.suspendAfter` | `1m`, `1h` | When idle agents freeze, then suspend |
| `agents.journalSync`, `agents.journalInterval` | `always`, `5ms` | `interval`: calls don't wait for journal fsyncs; a crash loses at most the interval |
| `agents.warmConcurrency` | `0` | Warm sandboxes booted at once while refilling warm pools; `0` is one per CPU |
| `gvisor.cgroups` | `true` | Per-sandbox CPU, memory and pid limits under the pod's cgroup |
| `gvisor.cpuFeatures` | | The CPU feature baseline for nodes whose CPUs differ (see [Upgrade and uninstall](#upgrade-and-uninstall)) |
| `gvisor.minExecVersion` | | The oldest release whose pid 1 a checkpoint may restore with (see [Upgrade and uninstall](#upgrade-and-uninstall)) |
| `persistence.size`, `persistence.storageClassName` | `10Gi`, cluster default | The volume for agents and journals |
| `api.tlsSecretName`, `api.adminTokenSecretName` | | Bring your own TLS certificate or admin token |
| `gateway.enabled`, `gateway.port` | `false`, `44772` | A listener for a trusted gateway ([EXTENDING](EXTENDING.md#behind-a-gateway)) |
| `resources` | | The single daemon's pod; chunks use `chunk.resources` |
| `nodeSelector`, `tolerations`, `affinity` | | Where daemons and chunks run |
| `images.registries` | Basera's list | The registries agents may pull from; naming any replaces the default list, and `"*"` adds any public registry |
| `images.prefetch` | | Images each daemon or chunk pulls at start, so the first agent on one doesn't wait; the janitor never evicts them |
| `chunk.daemonSet` | `false` | One chunk on every node `nodeSelector` admits, instead of `chunk.replicas` |
| `chunk.terminationGracePeriodSeconds` | `45` | Seconds a stopping chunk has, at least 30; 15 go to calls under way, the rest to suspending agents and uploading their snapshots |
| `chunk.rollingUpdate` | `{maxSurge: 0, maxUnavailable: 1}` | How a rollout replaces Deployment chunks: one stops, handing its agents on, before its replacement starts, so no spare node room is needed |
| `chunk.stateDir` | | A node directory for chunks' workspaces and image cache, instead of an `emptyDir`. A Deployment chunk claims a free `slot-N` in it, so chunks on a node reuse their predecessors' directories; a Light chunk's directory is made its user's (1000) by an init container |
| `chunk.resources` | 4 CPU, 16 GiB | Requests equal limits; a chunk offers its limits to agents |
| `cluster.defaultCpu`, `cluster.defaultMemory` | `250m`, `256Mi` | What an agent without `resources` counts as on its chunk |
| `cluster.reservedMemory` | `512Mi` | Kept back from each chunk's memory limit for the daemon and the kernel |
| `cluster.cpuOvercommit` | `"1"` | CPU handed out may exceed a chunk's CPU by this factor; memory never does |
| `cluster.router.lostAfter` | `10` | Seconds after a chunk's lease ends before it is declared lost |
| `cluster.router.moveAfter` | `900` | Seconds an agent waits for its lost chunk before it wakes elsewhere from its last backup or snapshot |
| `cluster.router.rescueRetention` | `604800` | Seconds the `rescued-*` snapshots of returning chunks are kept |
| `cluster.router.releaseSuspendedAfter` | `86400` | Seconds an agent stays suspended on its chunk before its copy there is freed; it then wakes from the snapshot store. `0` keeps every copy |
| `cluster.router.snapshotGcEvery` | `3600` | Seconds between sweeps that delete agent snapshots nothing refers to; `0` turns them off |
| `cluster.router.snapshotGcGrace` | `86400` | Seconds an unreferenced snapshot must be old before a sweep deletes it |
| `cluster.recovery.suspendWhenCutOff` | `true` | Chunks that can't renew suspend their agents shortly before they could be woken elsewhere, and start them again on renewal; see [When a node goes away](#when-a-node-goes-away) |
| `agents.backupEvery` | `15m` | Chunks: back up running agents' changed files this often, without pausing them; `off` for none. A class's `durability.backupEvery` overrides it |
| `cluster.router.drainDelay`, `cluster.router.drainTimeout` | `5`, `35` | A stopping router serves for `drainDelay` after `/readyz` fails, then gives calls in flight `drainTimeout` (keep it above `chunkRetry`); the pod's grace period covers both |
| `cluster.router.chunkRetry` | `30` | Seconds a call waits for its chunk to come back from a restart; keep it above the chunks' restart time |
| `cluster.router.podDisruptionBudget` | `true` | With 2+ replicas, node drains take one router at a time |
| `cluster.router.spreadAcrossNodes`, `cluster.router.topologySpreadConstraints` | `true`, `[]` | Prefer routers on different nodes; your own constraints (e.g. by zone) replace that |
| `cluster.placement` | `{}` | `nodeSelector`, `tolerations`, `affinity` for the routers, the bundled Postgres and the pool-secret job |
| `postgres.nodeSelector`, `postgres.tolerations`, `postgres.affinity` | `cluster.placement`'s; with no affinity in either, prefer nodes without chunks | The bundled Postgres alone; each one set replaces `cluster.placement`'s. With no `affinity` it prefers nodes without chunks, so agents' disk IO doesn't stall its fsyncs and every write waiting on them. The routers don't fsync and keep `cluster.router.spreadAcrossNodes` |
| `cluster.router.resources` | 100m request, 2 CPU limit | Keep a CPU limit: without one, the router's runtime starts a worker per node CPU and idle workers spin under load. Scale with `cluster.router.replicas` |

**pid 1.** Sandboxes leave orphaned processes behind, and only pid 1 reaps them. The chart keeps
the image's entrypoint, tini, as pid 1. A daemon that finds itself pid 1 anyway (a custom
`command:`, `docker run --entrypoint`) forks and stays behind as a minimal init that reaps
orphans and passes stop signals on (ADR-067).

**Why privileged.** Sandboxes create user namespaces, mount a root and mount a fresh `/proc`.
Kubernetes' defaults block all three, exactly as Docker's do (see the container image section).
- **Light:** `security=unconfined` (experimental) grants this without privileges. It sets
  seccomp and AppArmor to `Unconfined`, `procMount: Unmasked`, and `hostUsers: false`, so the pod
  runs in its own user namespace. It needs Kubernetes 1.33 or newer and nodes that support user
  namespaces. It is not verified yet: kind can't start pods with `hostUsers: false`.
- **gVisor:** `runsc` runs as root and always uses a privileged pod.

**One daemon or a cluster.** By default the chart runs one Basera daemon. A cluster
([RFC-0004](rfcs/0004-cluster-mode.md)) is two kinds of install: `mode=cluster`, the control
plane (stateless **routers** and Postgres), and `mode=pool`, one **pool** of **chunks** (Basera
daemons of a fixed size) in its own namespace. Clients use the same Service and API as with one
daemon.

```mermaid
flowchart LR
    C["clients<br/>API · CLI · MCP"]:::star --> SVC["Service :7878"]:::cp
    SVC --> R["routers<br/>Deployment · stateless"]:::cp
    R <-->|"placements · tokens<br/>events · audit"| PG[("Postgres")]:::store
    R -->|"place · forward calls"| CH["chunks<br/>Deployment or DaemonSet<br/>pool namespace"]:::dp
    CH -->|"lease every 2 s<br/>pool secret"| R
    R -->|"presign · record"| S3[("snapshot store<br/>S3 or local")]:::store
    CH -->|"presigned upload<br/>and download"| S3
    R -->|"CloudEvents"| WH["your webhooks<br/>events · audit · scale"]:::star

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

| Object | Mode | What it is |
|---|---|---|
| `<release>-router` Deployment | `cluster` | `cluster.router.replicas` routers (2); they hold the Postgres DSN, the router key and the store's credentials |
| `<release>-postgres` StatefulSet | `cluster`, with `postgres.bundled` | One Postgres for trying it out; production names its own with `postgres.external.dsnSecretName` |
| `<release>-chunk` Deployment or DaemonSet | `pool`, and `cluster`'s quickstart pool | `chunk.replicas` chunks, or one per admitted node with `chunk.daemonSet`; each holds only its pool's secret |
| `<release>-chunk` NetworkPolicy | wherever chunks run | Only routers reach the chunks' API (from `pool.routerNamespace` on a pool install) |
| `<release>-metrics` Service | `cluster` | The routers' capacity metrics, apart from the API Service |

`<release>` is the release name, with `-basera` appended unless it already contains `basera`.

**The bundled Postgres needs a storage class.** It claims a `postgres.storage` (10Gi)
ReadWriteOnce volume from `postgres.storageClassName`, or the cluster's default class when that is
empty; the chart installs no provisioner. Without one the claim stays `Pending`, Postgres never
starts, and the routers log `waiting for the cluster store`. kind and most managed clusters have a
default class; a bare cluster needs a provisioner first, such as
[local-path-provisioner](https://github.com/rancher/local-path-provisioner). A node-local volume
ties Postgres to one node with no copy, which is fine for trying it out but not for production.

```sh
# Trying it out: the control plane, a bundled Postgres and a quickstart shared pool, in one go.
helm install basera oci://ghcr.io/mayur-tolexo/charts/basera -n basera --create-namespace \
  --set mode=cluster --set postgres.bundled=true
# Production: your Postgres, in a Secret with key "dsn":
kubectl create secret generic basera-store -n basera \
  --from-literal=dsn='postgres://user:pass@db:5432/basera?sslmode=require'
helm install basera oci://ghcr.io/mayur-tolexo/charts/basera -n basera \
  --set mode=cluster --set postgres.external.dsnSecretName=basera-store
# Snapshots in S3-compatible object storage (credentials go to routers only):
kubectl create secret generic basera-s3 -n basera \
  --from-literal=credentials=$'access_key = AKIA...\nsecret_key = ...'
helm upgrade basera oci://ghcr.io/mayur-tolexo/charts/basera -n basera --reuse-values \
  --set cluster.snapshots.kind=s3 --set cluster.snapshots.s3.endpoint=https://s3.us-east-1.amazonaws.com \
  --set cluster.snapshots.s3.bucket=my-basera-snapshots --set cluster.snapshots.s3.credentialsSecretName=basera-s3
# Parts of uploads cut off by a killed node are deleted after a day:
aws s3api put-bucket-lifecycle-configuration --bucket my-basera-snapshots --lifecycle-configuration \
  '{"Rules":[{"ID":"abort-parts","Status":"Enabled","Filter":{},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":1}}]}'
# Another S3-compatible store (Ceph RGW, for one) takes the same rule at its own endpoint:
#   add --endpoint-url https://s3.example.internal to the command above.
```

The rule touches only uploads never finished, never a stored snapshot, so it is safe on a bucket
other data shares, unless something else keeps a multipart upload open longer than a day. A store without `AbortIncompleteMultipartUpload` needs its incomplete uploads
cleaned up another way. Check the rule took with
`aws s3api get-bucket-lifecycle-configuration --bucket my-basera-snapshots`.

A pool dedicated to one tenant, in that tenant's namespace:

```sh
# Its secret, derived from the router key; the chunks never see the key itself.
kubectl exec -n basera deploy/basera-router -- \
  basera pool-secret --cluster-secret-file /etc/basera/router-key/key org-a > org-a.secret
kubectl create namespace org-a
kubectl create secret generic basera-pool -n org-a --from-file=secret=org-a.secret
# The routers must know the pool: add "dedicated:org-a:org-a" to cluster.pools, or
#   curl -X PUT $BASERA_URL/cluster/v1/pools/org-a -H "authorization: Bearer $ADMIN" \
#        -d '{"tenancy": "dedicated", "tenant": "org-a"}'
helm install org-a oci://ghcr.io/mayur-tolexo/charts/basera -n org-a \
  --set mode=pool --set pool.name=org-a --set pool.tenant=org-a --set pool.secretName=basera-pool \
  --set pool.routerUrl=http://basera.basera.svc:7878 --set pool.routerNamespace=basera \
  --set pool.quota.requests\.cpu=32 --set pool.quota.requests\.memory=128Gi
```

- **Pools are the tenant boundary.** A tenant's agents run only on its dedicated pool if it has
  one, else on a shared pool its tier allows (`shared:<id>:<tier>,...`; a shared pool without
  tiers takes everyone; `PUT /cluster/v1/tenants/<id> {"tier": ...}` sets a tenant's tier), else
  creates are refused with 403 `no_capacity_assigned`. A full dedicated pool answers 507; it
  never spills into a shared one. Moves and restores stay in the pool.
- **Credentials.** Only routers hold the Postgres DSN, the object-storage credentials and the
  router key (`<release>-router-key`). A chunk holds its pool's secret: it leases and records
  snapshots through the routers as its pool, and moves snapshots through URLs presigned for one
  key. A dedicated pool's chunks refuse every other tenant (403 `tenant_not_in_pool`), and a
  NetworkPolicy lets only routers reach them.
- **Agents never see Basera's files.** `/etc/basera` and every secret file named in the config are
  hidden inside sandboxes, and the chart mounts Secrets `0440`. Keep other secrets out of `/usr`,
  `/bin`, `/lib*` and `/etc` of the chunk image, which agents without an image see read-only
  (ADR-050).
- **Resources the scheduler sees.** A chunk is a pod whose requests equal its limits
  (`chunk.resources`, 4 CPU and 16 GiB by default). It offers exactly that to agents and refuses
  a start that doesn't fit (507 `insufficient_capacity`). More capacity is
  `kubectl scale deploy/<release>-basera-chunk -n <pool namespace> --replicas=N` (`<release>-chunk`
  when the release name contains `basera`); the cluster autoscaler
  adds nodes for pending chunks. With `chunk.daemonSet=true` every node the chunks'
  `nodeSelector` admits runs one chunk, so labelling a node adds capacity. `pool.quota` caps what a tenant's namespace may hold.
- **Per-agent limits.** Every agent counts against its chunk: its `resources`, or
  `cluster.defaultCpu`/`defaultMemory`, out of the chunk's limits less `cluster.reservedMemory`
  (512Mi) for the daemon and the kernel. Limits are also enforced inside the chunk on the gVisor
  runtime (`gvisor.cgroups`, on by default); a gVisor agent sees its memory limit as its machine's
  memory, and a root agent's `/tmp` is on its root disk. Memory is held at `memory.high`, and an agent that
  stays over it loses its largest process (a gVisor agent its whole sandbox) to Basera rather
  than to the kernel: a kernel OOM kill anywhere in a systemd unit (the pod's container under
  the systemd cgroup driver) makes systemd stop the whole unit, every agent on the chunk with it. A Light chunk enforces them only where its pod
  delegates a cgroup to Basera; without one it refuses agents that set `resources`, so on Light
  leave them unset and size agents with the defaults.
- **Placement.** A router places a new agent on a chunk of the tenant's pool with room (power of
  two choices), confirmed by one Postgres transaction, and the chunk's own admission is the final
  check. Every later call goes straight to that chunk; tool calls never touch Postgres.
- **Failure.** A chunk renews its lease through a router every 2 s. While its lease holds, a
  call its chunk refuses (it is restarting) is tried again for up to `cluster.router.chunkRetry`
  (30 s). One that misses its lease for 10 s gets no new agents, and calls to its agents fail at
  once with 503 `chunk_unavailable`; reading such an agent answers from Postgres, marked with a
  `ChunkReachable` condition. A chunk
  that can't renew stops serving routed calls itself, so it never serves an agent the cluster
  moved. 10 s later the controller (one router at a time, elected through Postgres) declares the
  chunk lost, and a day later forgets it, so a node that is gone for good no longer holds its
  pool (a chunk that comes back registers again). It also settles agents whose start never
  finished (a router died mid-way).
- **Snapshots** (`cluster.snapshots`). After every suspend, a chunk packs the agent's workspace
  and checkpoint (never following a symlink), asks a router for an upload URL, uploads, and asks
  it to record the snapshot. The router records it only for the agent's current uid and epoch,
  and deletes snapshots that no longer count. A suspend never waits for the upload; a move waits
  for it rather than restore an older snapshot. A chunk that stops cleanly (a rollout, a drain)
  tells the cluster it is stopping, so nothing new is placed on it, suspends every agent and
  waits for the uploads, renewing its lease throughout. A Deployment chunk hands each agent on as
  its snapshot is recorded: its next call wakes it on another chunk at once, and until then calls
  answer a retryable 503. `chunk.terminationGracePeriodSeconds` (45) bounds the stop; size it for
  the chunk's agents' disks over the snapshot store's bandwidth, since an agent whose upload
  doesn't finish moves only once the chunk is lost, from an older copy (the chunk logs which, and
  counts them as `basera_snapshot_uploads_total{outcome="unfinished_at_stop"}`). An upload that
  sends nothing for 60 s fails and is retried. Routers older than this release don't hand agents
  on, so while they run a stopping chunk's agents move as from a lost chunk. With `cluster.snapshots.keySecretName`
  (a Secret with key `key`), chunks encrypt every snapshot they upload. Set it only once the
  routers, then every pool, run a release that reads encrypted snapshots, and use the same Secret
  for every pool a tenant can reach.
- **Named snapshots, rollback and fork** (ADR-049) go through routers too. A router records the
  snapshot's name in Postgres before anything is uploaded (a second snapshot of the agent while
  one is uploading is 409), hands the agent's chunk a URL presigned for exactly that snapshot,
  and records it only if the agent is still at the same uid and epoch. Rollback hands the chunk a
  download URL; a fork is placed on any chunk with room like a new agent, created asleep, given
  the snapshot and woken. Like any new agent, a fork has no durable copy until it first
  suspends. Deleting an agent deletes its named snapshots.
- **What survives a lost chunk.** Agents suspended with a current snapshot wake on another
  chunk at their next call. The rest wait for the chunk (`Lost`), then wake from their last
  backup: see [When a node goes away](#when-a-node-goes-away).
- **Moving.** Resuming an agent whose chunk is full or gone moves it to a chunk with room, using
  its snapshot. A class with `wakeOnCall: false` keeps its lost agents asleep until resumed.
- **State.** Workspaces live on the chunk's disk (`chunk.stateDir` for a node directory, else an
  `emptyDir`); snapshots are what outlives the chunk. A Deployment chunk takes the first free
  `slot-N` under `chunk.stateDir` (a file lock held for its life), preferring the one it held
  before, so a restarted chunk keeps its agents. A slot another chunk left is cleared except
  its image cache, so a node never holds more directories than chunks it ran at once. Directories from chunks before slots are removed once their daemon no
  longer answers and they have been idle for 10 minutes. With `chunk.daemonSet` and
  `chunk.stateDir`, a chunk is named after its release and node: one that restarts within
  `cluster.router.lostAfter` (raise it above a restart, which takes tens of seconds) keeps its
  agents and their files; one back within `cluster.router.moveAfter` gets them back too.
- **Shared kinds and tokens.** AgentClasses, policies and quotas are stored once and pushed to
  the chunks whose pool holds their tenant, including chunks that join later. Tokens live in
  Postgres, so every router accepts them; `basera token create` works through the router.

- **Lifecycle events** (`cluster.events.webhooks`). Every lifecycle change (created, starting,
  running, paused, suspended, failed, lost, moved, deleted) is written in the same transaction as the
  change, then POSTed to each webhook as a batch of CloudEvents
  (`application/cloudevents-batch+json`) in order, at least once; drop duplicates by event `id`.
  With `cluster.events.secretName` each request is signed the Standard Webhooks way
  (`webhook-id`, `webhook-timestamp`, `webhook-signature`). A webhook that is down delays only
  itself: its cursor stays until it accepts. Tenants read their own as
  `GET /cluster/v1/events?after=<id>` (`&watch=true` streams NDJSON); `410 resync` means events
  after that id are no longer kept (7 days).
- **Audit trail** (`cluster.audit`). Chunks ship every agent's journal to the routers, which keep
  it in Postgres: `GET /cluster/v1/audit?after=<cursor>` reads it as CloudEvents (NDJSON with
  `&watch=true`), and with `cluster.events.audit` it also goes to the event webhooks, signed the
  same way; drop duplicates by event `id`. An entry a router has acknowledged survives its chunk.
  Kept as long as lifecycle events. `cluster.clusterName` names the cluster in each event's
  `source`. See [Send the audit trail to your system](GUIDE.md#send-the-audit-trail-to-your-system).
- **Route feed.** `GET /cluster/v1/routes[?since=<version>]` (platform admin) streams where
  running agents are: a `sync` line, then `upsert` and `delete` lines. A `sync` can come again
  mid-stream (a chunk came back at a new address): replace the whole table. Each route carries the
  headers its chunk expects, so an edge (an Envoy filter, a custom proxy) can send calls for
  running agents straight to their chunk and everything else to a router. The secret in those
  headers is forwarding-only: chunks accept it, routers don't take it as a chunk's credential.
  An edge that follows the feed can still act as any tenant toward those chunks: trust it as you
  trust a router.
- **Gateway protocol** (`gateway.enabled`). Routers serve the sandbox-daemon tool protocol on
  `gateway.port` for agents of `gateway.tenant`, named in `gateway.agentHeader`, with the same
  routing and waking as API calls; that tenant needs a pool and the AgentClasses its agents
  use. Like a daemon's gateway listener it checks no credentials.

- **Shared ports** (`preview.domain`). Routers serve shared ports at `<slug>.<domain>` on the
  API port, waking agents and following them across chunks; slugs are
  unique across the cluster. Point a wildcard DNS record for `*.<domain>` at the API Service, or
  set `preview.ingress.enabled` for an Ingress with host `*.<domain>` (`className`,
  `annotations`, and `tlsSecretName` for a wildcard certificate). A single-node install serves
  them the same way. Route-feed lines list each running agent's ports with the chunk path to send
  them to, so an edge can route slug hosts directly; it must then authenticate non-public ports
  itself.

- **Plugins** (`cluster.plugins`, a TOML file). `[placement] strategy` is `pack` (fill chunks
  one at a time) or `spread`; unset, scaled pools pack and others spread. Agents and classes can set
  `placement.selector` to land only on chunks with those labels. `[[auth.oidc]]` accepts JWTs
  from your identity provider (`issuer`, `audience`, `jwks_url`, `tenant_claim`, and
  `admin_claim`/`admin_value` for platform admins); `[[auth.webhook]]` asks your service to
  verify other tokens. `[[admission.webhook]]` lets billing or policy refuse creates and starts.
  Each webhook needs `url`, `timeout`, `fail_mode` (`open` or `closed`) and `cache_ttl`.
  Tenant Quotas (`maxAgents`, `maxRunning`) hold across the whole cluster.

- **Pool sizing.** `cluster.quickstartPool.scaling` (or `pool.scaling` on a pool install plus an
  entry in the control plane's `cluster.poolScaling`) keeps `headroom` empty chunks warm between
  `min` and `max`: creates land on a warm chunk instead of waiting for a pod, and surplus chunks
  are removed. Empty chunks go first; with `cluster.snapshots` set, so can chunks whose agents
  are all suspended with a current snapshot (they wake on another chunk at their next call).
  Running and frozen (idle under `suspendAfter`) agents keep their chunk. A create or wake that
  finds no room while the pool is below `max` waits up to `cluster.router.capacityWait` (20 s)
  for the next chunk before answering 507. With Kubernetes scaling, a chunk whose pod no node has
  taken for 30 minutes (unschedulable, outside a rollout) is given up, and for an hour the pool
  asks for no more than it could place, so a Pending chunk doesn't stall later rollouts. A pool
  below its `min` keeps its chunks. The routers list the pool namespace's pods for this; give a
  pool a namespace of its own if other pods there mustn't be read. Without scaling, scale the chunk
  Deployment yourself or with an HPA or KEDA on the routers' metrics
  (`basera_cluster_free_memory_bytes{pool=...}` and friends, on `metrics.port`).

- **A GPU pool.** Install GPU chunks as a pool of their own, on the GPU nodes, so other chunks
  stay as they are. Kubernetes gives each chunk pod its GPUs, with the NVIDIA device plugin or a
  DRA claim, and the NVIDIA Container Toolkit puts the driver files in the pod; the chunk reads
  the host's CDI specs and hands the GPUs out, one agent each:

  ```sh
  helm install gpu deploy/helm/basera -n gpu-pool --create-namespace \
    --set mode=pool --set runtime=gvisor --set pool.name=gpu --set pool.secretName=basera-pool \
    --set pool.routerUrl=http://basera.basera.svc:7878 --set pool.routerNamespace=basera \
    --set accelerators.enabled=true --set-json 'accelerators.resources={"nvidia.com/gpu": 4}' \
    --set-json 'nodeSelector={"nvidia.com/gpu.present": "true"}' \
    --set-json 'tolerations=[{"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"}]'
  ```

  A privileged pod sees every GPU on its node, so a chunk hands out only the GPUs something names
  as its own, and offers none (saying why) otherwise; two chunks on a node never share a GPU:

  | How the pod gets GPUs | What names them | Set |
  |---|---|---|
  | Device plugin, `deviceListStrategy: envvar` (its default) | `NVIDIA_VISIBLE_DEVICES` | `accelerators.resources` |
  | Device plugin, `volume-mounts` | `/var/run/nvidia-container-devices` | `accelerators.resources` |
  | Device plugin, `cdi-annotations` or `cdi-cri` alone | nothing the chunk can read | add `envvar` to the plugin's strategies |
  | DRA claim | only what the driver sets: if it sets no `NVIDIA_VISIBLE_DEVICES` naming the devices, use one of the others | `accelerators.claims` |
  | No plugin: one chunk per node owns all its GPUs (the node's container runtime is NVIDIA's) | the node | `chunk.daemonSet=true`, `accelerators.nvidia.wholeNode=true` |

  `accelerators.nvidia.devices` as a list narrows what a chunk's allocation names; without one
  it names the GPUs outright, the same ones on every chunk, so the chart allows that only with
  one chunk per node (`chunk.daemonSet`).
  The routers place an agent asking for GPUs only on a chunk with that many free, and older
  chunks, which report none, never get one. `Quota.spec.maxAccelerators` caps the devices of
  each class a tenant's agents hold at once.

### When a node goes away

What happens to a chunk's agents when its node reboots, its network drops, or it is gone for
good ([RFC-0009](rfcs/0009-lost-chunks.md)), with the chart's timings:

| After the chunk's last lease renewal | What happens |
|---|---|
| 6 s | The chunk stops serving routed calls (`503 lease_lost`); its sandboxes keep running |
| 10 s | Routers place nothing new there; calls answer `503 chunk_unavailable` |
| 20 s (`lostAfter`) | The chunk is lost. Agents suspended with a current snapshot wake elsewhere at their next call; every other agent is `Lost` and answers `503 agent_lost` |
| chunk back before `moveAfter` | Each agent continues where it was. If only the network dropped, its processes are still running |
| 15 min (`moveAfter`) | A Lost agent with a backup (`agents.backupEvery`) or an older snapshot wakes elsewhere from it at its next call; its journal says `restored_from_backup` and how old the copy was. One with neither becomes `Failed` (`409 agent_failed`) |
| about 14 min 45 s, still cut off | The chunk suspends every agent that might wake elsewhere, before any could (files kept, and memory on gVisor; a GPU agent keeps only its files, so its processes are lost and its jobs start over). Agents the cluster last said have no backup or snapshot can't move, so they keep running. Once it renews again it starts those it suspended that are still its own |
| chunk back after that | Failed agents, and moved agents nobody woke (if it still holds their copy), are its own again. Each agent that did wake elsewhere gets the chunk's newer copy as its named snapshot `rescued-<time>` (kept 7 days) before the chunk deletes it |

What to do:

- **A node reboots or is drained.** Nothing, if its chunk comes back with its disk
  (`chunk.daemonSet` with `chunk.stateDir`) within `moveAfter`. Raise `moveAfter` above your
  longest maintenance window.
- **A rollout or a drain of Deployment chunks.** Nothing, if `chunk.terminationGracePeriodSeconds`
  covers uploading the chunk's agents: each wakes on another chunk as its snapshot is recorded.
- **A node is gone for good.** Its agents with a copy wake elsewhere after `moveAfter`. To move
  them sooner, lower `cluster.router.moveAfter`; to give up on a Failed agent, delete it.
- **A chunk came back after its agents moved.** Compare the agent with its `rescued-*` snapshot
  (`basera snapshots ls AGENT`), and roll back to it (`basera rollback AGENT rescued-…`) or fork
  it to keep both.
- **Watch** `basera_cluster_agents_lost` on routers and `basera_backup_age_seconds` on chunks
  ([OBSERVABILITY](OBSERVABILITY.md#alerts-worth-having)).

A chunk returning under the same id with an empty disk can't bring its agents back: they answer
`404` until deleted. A cut-off chunk suspends every agent that might wake elsewhere shortly
before any could, so they don't run twice (`cluster.recovery.suspendWhenCutOff`, on by default). A
chunk can't tell a partition from all routers being down, so the cost is that a control-plane
outage of about `moveAfter` suspends agents on every chunk; they start again as soon as the
routers are back. With it off, a partitioned chunk's agents keep running, and may run in two
places once moved.

A backup is a fuzzy copy: files are read one after another while the agent runs, so a database
file and its write-ahead log, or a git repository's objects and refs, may disagree in it.
Databases usually recover as from a crash; suspend the agent when you need a consistent copy.

**Upgrading routers** from a release before this: while old and new routers run side by side,
an old router answers 500 for an agent of a lost chunk. Let the router rollout finish (the chart
replaces them one at a time) before upgrading chunks, and not while a chunk is down.

Outside Kubernetes, run `basera router --store-dsn-file … --cluster-secret-file … --pool …` and,
on each machine, `baserad` with `[cluster] router`, `pool` and `secret_file` (the output of
`basera pool-secret`); `deploy/compose/cluster.yaml` is a working example on one machine.

## Upgrade and uninstall

Upgrading keeps every agent: workspaces, journals and snapshots stay where they are, and a clean
stop suspends running agents first (on gVisor with their memory), so they resume on their next
call. A memory checkpoint restores only under the `runsc` that wrote it, so each release pins one
(`GVISOR_RELEASE`), stamps checkpoints with it, and a release that changes it keeps the one before
(`GVISOR_PREVIOUS`, under `/usr/local/lib/basera/runsc/`): suspended agents restore with it, with
their memory, and stay on it until they next start without a checkpoint. Each checkpoint also
keeps the sandbox's pid 1 binary and stamps its release and SHA-256, so a new `basera-exec`
never stands in for it, and a suspended agent keeps its pid 1 until it next starts fresh. To
retire older ones (after a fix to pid 1, say), set `[gvisor] min_exec_version`
(`gvisor.minExecVersion` in the chart): checkpoints from an older release, or that don't say,
come back from their files, journalled as `restore_failed` with the reason. The image also
pins its Debian base and packages, which agents without an image run their programs from
(`basera doctor` shows the pin as `sandbox-root`). Each checkpoint records the pin, or for an
agent on another image that image's digest, and restores only over the same files: after a
release that moves the pin (it says so; releases move it at least every 30 days, for security
updates), or a tag that moved, those agents come back from their files, journalled as
`restore_failed` with the reason. On a host installed with the script nothing pins the host's
files, so a package upgrade there can cost suspended agents without an image their processes. A
checkpoint whose `runsc` is no longer kept (an agent suspended across two such releases) resumes
from its files without its processes, journalled as `restore_failed`. On a host installed with
the script, the installer replaces `/usr/local/bin/runsc`; to keep restoring older checkpoints
with their memory, keep the old binary and list it in `[gvisor] runsc_previous`
(`BASERA_GVISOR__RUNSC_PREVIOUS` in the unit).

```mermaid
flowchart LR
    U["helm upgrade<br/>or install.sh and a restart"]:::cp --> S["clean stop<br/>every agent suspended"]:::cp
    S --> K[("files, and on gVisor a checkpoint<br/>stamped with its runsc")]:::store
    K --> N["new release starts"]:::cp
    N --> C["the agent's next call"]:::star
    C --> Q{"its runsc kept and<br/>CPU features present"}:::cp
    Q -->|"yes"| M["resumes with<br/>processes and memory"]:::dp
    Q -->|"no"| F["starts fresh over its files<br/>restore_failed"]:::dp

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

A checkpoint also records the CPU features its sandbox used, and restores only on a host that has
them all. Where nodes' CPUs differ (x86_64), give every node the same baseline: run
`runsc cpu-features` on each, keep the features all of them list, and set that as
`gvisor.cpuFeatures` (chart) or `[gvisor] cpu_features`. A node that lacks one logs a warning at
start. Agents started before the change keep their host's features until they next start fresh.

One-time losses of memory, each agent coming back from its files once:

| Upgrading from | Agents | Why |
|---|---|---|
| 0.3.18 or earlier, on Kubernetes | Every gVisor agent with a checkpoint | Those checkpoints don't restore after the pod restarts (an upgrade, an eviction) |
| 0.4.0 or earlier | Root agents suspended by it | Their `/tmp` moved from memory to their root disk |

Later releases keep memory across pod restarts.

A gVisor agent restored from a checkpoint taken before 0.5.1 keeps its memory but still runs the
old pid 1, so `files/watch` and pipe attach answer `501`. To move such agents to the new pid 1, set
`gvisor.minExecVersion: "0.5.1"` (`[gvisor] min_exec_version`). They then restore from their
files once, losing their memory.

From 0.11.2 a gVisor agent's run directory (`/run/basera`) is read-only. An agent restored from a
checkpoint taken before 0.11.2 keeps it writable, as the checkpoint had it, until it next starts
fresh: a restore must mount what the checkpoint had. To move such agents over now, set
`gvisor.minExecVersion: "0.11.2"`; they restore from their files once, losing their memory.

A checkpoint taken by 0.11.2 or later doesn't restore on an earlier release. Rolling back, or
resuming such an agent on a chunk still on an earlier release while a cluster upgrades, brings it
back from its files.

CI runs `scripts/k8s-upgrade.sh`. It upgrades a kind install from the previous release and from
the last release of the previous minor (or `FROM=<version>`), and checks that suspended gVisor
agents keep their files and memory, or come back from their files where the table says so. It
covers agents on the host's directories, on an image, and root.

Uninstalling removes Basera; the last command of each block also deletes the agents.

### Linux (the install script)

Upgrade: run the installer again, then restart the daemon.

```sh
curl -fsSL https://raw.githubusercontent.com/mayur-tolexo/basera/main/scripts/install.sh | sh
systemctl --user restart basera        # or stop `basera up` and start it again
basera --version
```

Uninstall:

```sh
systemctl --user disable --now basera
rm -f ~/.config/systemd/user/basera.service ~/.local/bin/basera ~/.local/bin/baserad ~/.local/bin/basera-exec
systemctl --user daemon-reload
sudo apparmor_parser -R /etc/apparmor.d/basera 2>/dev/null; sudo rm -f /etc/apparmor.d/basera
loginctl disable-linger "$(id -un)"    # only if nothing else of yours needs to run while logged out
rm -rf ~/.basera                       # agents, workspaces, journals and snapshots
```

### gVisor hosts

Upgrade:

```sh
curl -fsSL https://raw.githubusercontent.com/mayur-tolexo/basera/main/scripts/install.sh | sh -s -- --gvisor
sudo systemctl restart basera-gvisor
```

Uninstall. Stop the service first: stopping suspends the agents and unmounts root agents'
filesystems before anything is deleted.

```sh
sudo systemctl disable --now basera-gvisor
sudo rm -f /etc/systemd/system/basera-gvisor.service && sudo systemctl daemon-reload
sudo rm -f /usr/local/bin/basera /usr/local/bin/baserad /usr/local/bin/basera-exec
sudo rm -f /usr/local/bin/runsc        # only if nothing else on the host uses gVisor
sudo rm -rf /var/lib/basera            # agents, workspaces, checkpoints, images and journals
```

### Container image

Upgrade: pull the image and recreate the container on the same volume. `docker stop` gives the
daemon time to suspend its agents.

```sh
docker pull ghcr.io/mayur-tolexo/basera            # or a pinned release, ghcr.io/mayur-tolexo/basera:0.12.4
docker stop -t 30 basera && docker rm basera
docker run -d --name basera --restart unless-stopped \
  --security-opt seccomp=unconfined --security-opt apparmor=unconfined --security-opt systempaths=unconfined \
  -v basera:/home/basera/.basera ghcr.io/mayur-tolexo/basera
docker exec basera basera --version
```

Uninstall:

```sh
docker rm -f basera
docker rmi ghcr.io/mayur-tolexo/basera
claude mcp remove basera               # if you added it to Claude Code
docker volume rm basera                # agents, workspaces, journals and snapshots
```

### Kubernetes

Upgrade, keeping your values (agents are suspended and woken as their pods are replaced):

```sh
helm upgrade basera oci://ghcr.io/mayur-tolexo/charts/basera -n basera --reuse-values   # add --version 0.12.4 to pin
```

#### Restarting a cluster without failing calls

Routers and chunks can be upgraded, rescheduled or deleted one at a time while clients keep
calling:

- **Run two or more routers** (`cluster.router.replicas`, 2 by default). They spread across nodes
  where they can, a PodDisruptionBudget lets node drains take one at a time, and a rollout starts
  a new router before stopping an old one. With one router, its restart is an outage.
- **A router stopping** (SIGTERM) fails `/readyz` at once and keeps serving for
  `cluster.router.drainDelay` (5 s) while the Service stops sending to it, answering with
  `Connection: close` so kept-alive clients reconnect to another router, then stops accepting
  and gives calls in flight `cluster.router.drainTimeout` (35 s, above `chunkRetry`, so a call
  waiting out a chunk restart while both roll isn't cut). Event, audit and route-feed
  watches end cleanly so their clients resume on another router from their cursor; exec
  streams, terminals and port WebSockets still open at the timeout are closed. Clients should
  reconnect those.
- **A chunk restarting** keeps its agents when it comes back under the same name with its state
  (`chunk.daemonSet` with `chunk.stateDir`, inside `cluster.router.lostAfter`). It stops taking
  calls first and lets those under way finish (5 s) before suspending its agents, and routers
  hold its agents' calls until it is back, up to `cluster.router.chunkRetry` (30 s), or until
  its lease ends if it is gone for good. The trade-off: a longer window holds calls longer
  (past a client's own timeout, they fail there instead), a shorter one fails them sooner. A
  Light chunk is back in seconds; a gVisor chunk first checkpoints its running agents (up to
  20 s). Raise `chunkRetry` and `lostAfter` together if your chunks take longer (many agents, a
  slow image pull). A DaemonSet rollout replaces one chunk at a time.
- **Postgres restarting** doesn't stop calls to running agents: routers keep the routes they
  know and the tokens they verified, and reread routes once the store is back. Creates,
  deletes and wakes wait for it (`503 store_unavailable`).
- **Check it.** `basera_cluster_chunk_retries_total{outcome="gave_up"}` should stay flat through
  a rollout. `scripts/k8s-ha.sh` (and `RUNTIME=gvisor`) deletes a router pod and a chunk pod on a
  three-node kind cluster under load (new connections, kept-alive connections and exec streams)
  and fails on any failed call.

```sh
helm upgrade basera deploy/helm/basera -n basera --reuse-values \
  --set cluster.router.chunkRetry=60 --set cluster.router.lostAfter=60   # slow-restarting chunks
kubectl rollout restart deploy/basera-router -n basera                  # routers, one by one
kubectl rollout restart ds/basera-chunk -n basera                       # chunks, one node at a time
```

Uninstall. Helm removes the chart's objects, including the Secrets it created (the admin token,
the router key, the bundled Postgres's password), but keeps the StatefulSets' volumes: the single
daemon's state and the bundled Postgres's data. Delete those yourself when you no longer need them.

```sh
helm uninstall basera -n basera
kubectl get pvc -n basera                              # data-basera-0, data-basera-postgres-0, ...
kubectl delete pvc -n basera data-basera-0             # the single daemon's agents
kubectl delete pvc -n basera data-basera-postgres-0    # the cluster's records (bundled Postgres)
helm uninstall org-a -n org-a                          # each pool installed as its own release
kubectl delete namespace basera                        # if it held nothing else
```

Also left behind, by design, because Basera didn't create them:
- **Snapshots in object storage** (`tenants/` and `named/` in your bucket): delete them with your
  storage's tools.
- **Chunk state on nodes** when `chunk.stateDir` points at a host path: remove that directory on
  each node.
- **Secrets you created** (for example `basera-store`, `basera-s3`, registry credentials).

## Release artifacts

Each release (`.github/workflows/release.yml`, triggered by a `v*` tag) publishes:

| Artifact | Contents |
|---|---|
| `basera-x86_64-unknown-linux-musl.tar.gz`, `basera-aarch64-unknown-linux-musl.tar.gz` | Static binaries, `LICENSE`, `README.md`, the systemd units (user and gVisor) and the AppArmor profile |
| `*.tar.gz.sha256` | Checksums, verified by `install.sh` |
| `install.sh` | The installer: installs the latest release, or `--version` to pin one |
| `ghcr.io/mayur-tolexo/basera:VERSION` and `:latest` | The multi-arch image (amd64, arm64), Light tier |
| `ghcr.io/mayur-tolexo/basera:VERSION-gvisor` and `:gvisor` | The same with `runsc`, for the gVisor tier |
| `ghcr.io/mayur-tolexo/basera:dev-SHA` and `:dev` (`-gvisor` too) | A branch, from a manual `release` run with `push_dev` (`gh workflow run release.yml --ref <branch> -f push_dev=true`) |
| `oci://ghcr.io/mayur-tolexo/charts/basera` (`VERSION`) and `basera-VERSION.tgz` | The Helm chart |
| `basera-dashboard.json` | The Grafana dashboard |
| `SHA256SUMS` | Checksums of every release asset |

Before publishing, each architecture's tarball is installed on a stock Ubuntu 24.04 runner with
AppArmor's restriction on, and `scripts/e2e.sh` runs against it.
