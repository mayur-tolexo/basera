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
| `--version v0.2.0` | A specific release instead of the latest |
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

**Ubuntu 23.10 and later.** AppArmor lets unprivileged programs create user namespaces but strips
their capabilities. The installer adds a profile (`dist/apparmor/basera`) for the three binaries
at their installed paths, granting `userns` and nothing else. If you move the binaries, run the
installer again. The alternative is the system-wide
`sysctl kernel.apparmor_restrict_unprivileged_userns=0`.

**Uninstall.**

```sh
systemctl --user disable --now basera
rm ~/.config/systemd/user/basera.service ~/.local/bin/basera ~/.local/bin/baserad ~/.local/bin/basera-exec
sudo rm -f /etc/apparmor.d/basera && sudo apparmor_parser -R basera 2>/dev/null
rm -rf ~/.basera            # agents, workspaces and journals
```

## gVisor hosts

The gVisor tier needs root, because `runsc checkpoint` and `restore` refuse to run rootless.
One command sets it up:

```sh
curl -fsSL https://raw.githubusercontent.com/mayur-tolexo/basera/main/scripts/install.sh | sh -s -- --gvisor
sudo basera exec demo -- uname -a        # 4.19.0-gvisor
```

It installs the binaries to `/usr/local/bin`, then a checksum-verified `runsc`. It runs Basera as
the system service `basera-gvisor` (state in `/var/lib/basera`, socket `/run/basera/basera.sock`),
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
- **The control socket** is root's (`/run/basera/basera.sock`), so the CLI runs as root until
  multi-tenant authentication arrives.

```toml
[gvisor]
runsc = "/usr/local/bin/runsc"
cgroups = true              # each sandbox gets its own cgroup: resources are enforced
# platform = "kvm"          # where /dev/kvm is available; systrap otherwise
# ignore_cgroups = true     # only where runsc can't manage cgroups at all
```

Without `cgroups = true`, agents' `resources` are not enforced on the gVisor tier: Basera logs a
warning at start, and runsc manages cgroups as it always has.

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
  read-only by every agent using that image. A reference pulled once starts offline afterwards.
- **Writes.** Writes outside `/workspace` go to the agent's own overlay on local disk. They are
  kept across suspend and removed with the agent. Commands run as uid 1000, so files only root
  can read in the image stay unreadable.
- **Untrusted input.** Images are treated as untrusted. Every path is resolved inside the image
  root, so symlinks can't reach the host. Downloads stop at the declared size. Unpacked size and
  file count are bounded. Only the registries in `[images] registries` are allowed.
- **Policy.** An image agent needs a policy that allows writing and executing in `/tmp`. Its
  root adds nothing beyond that scratch space, so a tenant that narrowed `/tmp` can't be escaped
  this way.

### Crashes and restarts

| Event | What happens |
|---|---|
| A sandbox dies (crash, OOM kill) | The agent becomes `Failed` with the reason (`sandbox exited: OOMKilled`), journalled as `sandbox_exited`. The class's `restartPolicy` decides what's next: `OnDemand` (default) starts it on the next call, `Always` restarts it at once with backoff (1 s doubling to 5 min), `Never` waits until the agent is updated. |
| The daemon stops cleanly | Running gVisor agents are checkpointed with their memory first, then the journal is flushed. After the restart they resume with processes and memory. |
| The daemon crashes | Agents become `Suspended`; their files are kept and the next call starts them. Processes and memory survive only for agents that already had a checkpoint. |
| A critical daemon task panics | The daemon exits so systemd or Kubernetes restarts it cleanly. |

`basera doctor` reports whether `runsc` and `runsc checkpoint` are available.
`basera get runtimeclasses gvisor -o yaml` shows the tier's capabilities on this host, or why it
is unavailable.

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
| `--ca FILE` / `BASERA_CA` | Trust a private CA or a self-signed certificate. It must be an end-entity certificate (`basicConstraints=CA:FALSE`), not a CA. |

Per-tenant limits, set by a platform admin:

```yaml
apiVersion: basera.dev/v1alpha1
kind: Quota
metadata: {name: default}
spec: {maxAgents: 100, maxRunning: 20}
```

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
| `gvisor.cgroups` | `true` | Per-sandbox CPU, memory and pid limits under the pod's cgroup |
| `persistence.size`, `persistence.storageClassName` | `10Gi`, cluster default | The volume for agents and journals |
| `api.tlsSecretName`, `api.adminTokenSecretName` | | Bring your own TLS certificate or admin token |
| `resources`, `nodeSelector`, `tolerations`, `affinity` | | Usual pod placement and sizing |

**Why privileged.** Sandboxes create user namespaces, mount a root and mount a fresh `/proc`.
Kubernetes' defaults block all three, exactly as Docker's do (see the container image section).
- **Light:** `security=unconfined` (experimental) grants this without privileges. It sets
  seccomp and AppArmor to `Unconfined`, `procMount: Unmasked`, and `hostUsers: false`, so the pod
  runs in its own user namespace. It needs Kubernetes 1.33 or newer and nodes that support user
  namespaces. It is not verified yet: kind can't start pods with `hostUsers: false`.
- **gVisor:** `runsc` runs as root and always uses a privileged pod.

**What it is and isn't.** One pod is one Basera node, with the capacity and density in
[PERFORMANCE.md](PERFORMANCE.md). Running more agents means more releases, one per node or per
team. A router that spreads agents across many nodes, with shared storage for resources and
checkpoints, is milestone M8b in the [plan](PLAN.md).

## Release artifacts

Each release (`.github/workflows/release.yml`, triggered by a `v*` tag) publishes:

| Artifact | Contents |
|---|---|
| `basera-x86_64-unknown-linux-musl.tar.gz`, `basera-aarch64-unknown-linux-musl.tar.gz` | Static binaries, `LICENSE`, `README.md`, the systemd unit and the AppArmor profile |
| `*.tar.gz.sha256` | Checksums, verified by `install.sh` |
| `install.sh` | The installer, pinned to the release |
| `ghcr.io/mayur-tolexo/basera:VERSION` and `:latest` | The multi-arch image (amd64, arm64), Light tier |
| `ghcr.io/mayur-tolexo/basera:VERSION-gvisor` and `:gvisor` | The same with `runsc`, for the gVisor tier |
| `oci://ghcr.io/mayur-tolexo/charts/basera` (`VERSION`) and `basera-VERSION.tgz` | The Helm chart |
| `basera-dashboard.json` | The Grafana dashboard |
| `SHA256SUMS` | Checksums of every release asset |

Before publishing, each architecture's tarball is installed on a stock Ubuntu 24.04 runner with
AppArmor's restriction on, and `scripts/e2e.sh` runs against it.
