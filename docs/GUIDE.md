# Guide

Task-by-task walkthroughs. Every field and option is listed exactly in
[REFERENCE.md](REFERENCE.md); the reasons behind them are in [DECISIONS.md](DECISIONS.md).

## Configure an agent: environment, images, disk, resizing, memory and warm pools

An agent's spec is the YAML that describes it. You write it to a file and send it with
`basera apply -f FILE`; running `apply` again with a changed file updates the agent. The examples
below use a class named `default`. A class is a shared template that agents name with `class:`.

Basera has two runtimes, the sandboxes agents run in. **Light** runs commands directly on the host
inside kernel sandboxing; **gVisor** runs them under gVisor, a user-space kernel, and is the one
that can use container images. Where the two behave differently, this guide says so.

### Environment variables

Set variables for every command the agent runs with `spec.env`:

```yaml
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: build}
spec:
  class: default
  env:
    - {name: API_TOKEN, value: "s3cret"}
    - {name: MODE, value: production}
```

```sh
basera apply -f build.yaml
basera exec build -- sh -c 'echo $MODE'      # production
```

- **Order.** The class's `env` comes first and the agent's own after it, so the agent wins where
  both set a name. Basera adds its proxy variables last when the agent's outbound traffic goes
  through its gateway, and those can't be overridden.
- **Names** must be valid shell variable names (`A-Z`, `a-z`, `0-9`, `_`, not starting with a
  digit) and appear once.
- **Changes** reach new commands as soon as you apply them. A process that is already running
  keeps the environment it started with.
- **Values are hidden.** They are never written to the agent's journal (its record of events,
  shown by `basera events`) or sent to watchers. Only a platform admin sees them when reading the
  agent; everyone else gets the names alone, and `basera status` prints names with
  `(values hidden)`.
- **Leaving a value out keeps it.** Applying an entry with a name but no value keeps the value
  already stored, so a tool that reads the agent and writes it back can't erase a secret it never
  saw. A new variable without a value is refused.
- Values are stored as plain text in the daemon's database (`basera.db`, or Postgres in a
  cluster). Protect those files like any other secret store.

### Private images

On gVisor an agent can run inside a container image. A public image needs nothing extra. For a
private one, store the login as a `RegistryCredential` in your tenant (your account's namespace)
and name it from the agent with `spec.imagePullSecret`:

```yaml
apiVersion: basera.dev/v1alpha1
kind: RegistryCredential
metadata: {name: private}
spec: {registry: registry.example.com, username: ci, password: "<token>"}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: build}
spec:
  class: py                      # an AgentClass with runtimeClass: gvisor
  image: registry.example.com/team/builder:1.4
  imagePullSecret: private
```

```sh
basera apply -f build.yaml
basera exec build -- python --version
```

- The credential's `registry` must be the image's registry, and its password is hidden the same
  way as env values.
- **Credentials for the whole daemon.** An operator can give the daemon its own logins in a Docker
  `config.json` (the file `docker login` writes), used for every agent without an
  `imagePullSecret`:

  ```toml
  [images]
  registries = ["docker.io", "registry.example.com"]
  credentials_file = "/etc/basera/registries/config.json"
  ```

  With Helm, put the file in a Secret under the key `config.json` and set
  `images.credentialsSecretName`.
- **The allowlist comes first.** A registry missing from `[images] registries` is refused even with
  a valid login.
- **Any public registry.** `"*"` in `[images] registries` admits every other registry too, as
  long as it is reachable only at public addresses. Basera checks every connection of such a
  pull, redirects included, and refuses loopback, private, link-local (cloud metadata) and other
  internal addresses, and plain HTTP. Registries you list are trusted as they are, so an internal
  registry is still allowed by naming it.
- **Cached images stay private.** Once pulled, an image is cached on the host. Another caller is
  served from that cache only after their own credentials fetch the same image.
- **A tag pushed again.** `spec.imagePullPolicy` works as for a pod. `Always` (the default for
  `:latest` or no tag) checks the tag on every fresh start and pulls only if it moved; the start
  fails if the registry can't answer. `IfNotPresent` (the default for other tags) keeps using
  the cached copy, and `Never` uses only the cache. Pin a digest (`@sha256:`) to never ask. Set
  it on the agent or its class; a resume from memory keeps the image it ran on.
- **What Basera adds to an image.** Images leave some files to the runtime, as Docker does.
  Docker images ship `/etc/hosts` empty: where it is missing or names no `localhost`, Basera
  adds the `localhost` lines and keeps the image's own entries, so `localhost` resolves. Agents without
  root run as uid 1000; where the image names no user with that id, Basera adds `agent` (home
  `/workspace`) to `/etc/passwd` and `/etc/group`, with a locked `/etc/shadow` line, so `whoami`
  works and root can `su agent`. A file that is a symbolic link is left alone.

### Disk size

By default an agent's workspace (`/workspace`) shares the host's disk. To cap it, give it a size:

```yaml
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: build}
spec:
  class: default
  resources: {disk: 10Gi}
```

- **When it fills,** writes fail with "No space left on device" (`ENOSPC`), on either runtime. The
  agent keeps running; deleting files frees the space again.
- **How it works.** The workspace becomes a file on the host holding its own filesystem of that
  size, mounted in place of the directory. The file only takes the space actually written. Files
  already in the workspace move into it the first time the agent starts.
- **Flushes are cheap.** The filesystem mounts without write barriers, so `sync` and `fsync` don't
  force a disk cache flush through two filesystems. A power loss can lose recent writes; an agent
  whose host is lost comes back from its last snapshot either way.
- **Host requirements.** Mounting needs the daemon to run as root with `CAP_SYS_ADMIN`, plus the
  `mkfs.ext4`, `resize2fs`, `mount` and `losetup` tools (the e2fsprogs and util-linux packages).
  gVisor hosts and privileged Kubernetes pods have the permissions, and the official images ship
  the tools; a Light daemon needs `light.allow_root`. Anywhere else an agent asking for a disk is
  refused when it starts, rather than run without a limit.
- **Growing and shrinking.** Raise `disk` and apply: the filesystem grows in place, without
  stopping the agent. Giving a running agent its first disk waits for the next start. A smaller
  size can't be applied: the agent keeps its disk while running and is refused at its next start,
  so recreate the agent to shrink it.

### Resizing a running agent

Change `spec.resources` and apply again; the agent keeps running:

```sh
basera apply -f build.yaml          # resources: {cpu: "2", memory: 4Gi}
basera status build
```

```text
Resources:     cpu=2 memory=4Gi
Applied:       cpu=2 memory=1Gi (memory at the next start)
```

- **CPU** changes at once on both runtimes. On Light this needs `cgroups = true` under `[light]`,
  which gives each sandbox its own cgroup (the kernel's per-process resource limit); without it,
  Light applies no limits and a resize shows as waiting.
- **Memory** changes at once on Light (with cgroups on). Under gVisor the sandbox fixes how much memory it shows the
  program when it boots, so the new size waits for the next start (after a suspend and resume, or
  a restart). A suspended agent's memory comes back with it, so a size smaller than what it held
  waits again, for a start without that memory (a restart, or a resume once it uses less).
- `Applied` is what the agent has now; anything in brackets is waiting for the next start. The
  same is in `status.resources.applied` and `status.resources.pending` when you read the agent
  over the API.
- **No room on the host.** The host sets aside the new size before applying it. If it doesn't
  have room, the agent keeps its old size and the new one shows as waiting for the next start.

### Memory, and running out of it

`resources.memory` is a hard limit (on Light, with `cgroups = true`), enforced by Basera rather
than the kernel:

| | |
|---|---|
| The sandbox cgroup's `memory.high` | The limit |
| Its `memory.max`, a backstop | The limit plus a quarter, at least 64 MiB |
| When Basera kills the sandbox's largest process | Over `memory.high` for half a second, or halfway to `memory.max` |

- **Why Basera kills first.** Under systemd, a kernel OOM kill stops the whole unit it happens in
  (`OOMPolicy`): the daemon's service, or a chunk's container, with every agent in it. Basera
  checks every 100 ms, so it acts well before the kernel would.
- **What a caller sees.** On Light the largest process is usually the program, which ends with
  exit code 137 while the agent lives on. Under gVisor it is the sandbox: the call answers
  `500 sandbox_error` with a message ending `out of memory (OOMKilled)`, the agent's status says
  `sandbox exited: OOMKilled`, and its next call starts it again on the same files. Agents beside
  it keep running.
- **Under gVisor** programs see the limit as the machine's memory (`free`, `/proc/meminfo`), so
  runtimes that size themselves from it fit.
- **`/tmp`** is in memory, and counts toward the limit, except in a root agent, where it is on the
  agent's root disk ([below](#let-agents-install-packages)). On gVisor it holds at most half the
  memory limit the agent last started fresh with: past that a write fails with `No space left on
  device`. A resume keeps that size until the next fresh start, as a memory change does. Put large
  scratch files in `/workspace`.
- **`/dev/shm`** on gVisor is in memory too, and holds a quarter of the memory limit, at least
  64 MiB, so shared memory for data loaders and browsers fits. Without a limit it holds 64 MiB. A
  resume keeps the size it had.
- **In a cluster** a chunk counts its pod's memory less `[cluster] reserved_memory` (512Mi; Helm
  `cluster.reservedMemory`), kept for the daemon and the kernel, so agents at their limits can't
  fill the pod.

### Start agents from a warm pool

A class with `warmPool` keeps that many sandboxes booted: on a single daemon, or in total across
a cluster's chunks. Creating an agent of the class claims one instead of booting:

```yaml
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: builder}
spec:
  runtimeClass: gvisor
  root: true
  warmPool: 4
  resources: {memory: 2Gi, rootDisk: 20Gi}
```

- **Who gets a slot.** An agent whose `policy`, `image`, `root`, `imagePullPolicy` and each
  `resources` field are unset or equal to its class's own. One that differs, or names an
  `imagePullSecret`, boots its own sandbox, and one created asleep (a fork or a restore) comes
  back from its snapshot. Root classes and disks are ready in the slot.
- **Slots don't compete.** An unclaimed slot runs at the lowest CPU priority (cgroup
  `cpu.weight` 1) and is raised to normal when an agent claims it, so refills don't slow the
  agents just created.
- **Hostnames are fixed for life.** An agent's hostname is its name, shortened to the id's last
  12 digits when the name is an id; one claimed from a warm pool gets a random id the same way.
  A suspend, a restore or a move keeps it; a fork gets its own.
- Slots refill `[agents] warm_concurrency` at a time (default one per CPU), once claims pause.
  [EXTENDING.md](EXTENDING.md#extension-points) (`warmPool`) has the rest.
- **In a cluster, the routers split the pool.** Each chunk keeps a share, spread over the chunks
  that can hold the class. Creates go to a chunk with a free slot first, so the total is what
  counts. A cluster that set `warmPool` per chunk with an earlier release sets the total now.
- **Pools nobody uses can stop.** With `warmIdleAfter: 2h`, once no slot of the class is claimed,
  and no create misses one, for 2 hours, the class keeps no slots. The next create of the class
  boots its own sandbox, and the pool refills behind it.
  - In a cluster this is decided across all chunks; restarts don't bring an idle pool back.
  - Editing the class starts a new window, so its pool refills.
  - Unset, a pool is always kept.

#### Warm slots from a saved state

With `warmFrom`, a class's slots are restored from a named snapshot instead of booted: its files
and, on gVisor, its memory and processes, so with a display its open windows and logged-in
sessions too. An agent of the class created with the same `from` starts from a slot, at
warm-slot speed rather than a restore's:

```yaml
kind: AgentClass
metadata: {name: desk}
spec:
  runtimeClass: gvisor
  warmPool: 4
  warmFrom: {agent: setup, snapshot: logged-in}   # a snapshot, never the agent as it is
  display: {}
---
kind: Agent
metadata: {name: task-17}
spec: {class: desk, state: Running, from: {agent: setup, snapshot: logged-in}}
```

- **Only that state.** An agent of the class without that `from` boots fresh and never takes such
  a slot. One that asks for it when no slot is free is forked from the same snapshot.
- **A new save replaces the slots.** Saving the snapshot again (delete it and save it under the
  same name) retires the slots restored from the old one before any is handed out. If the
  snapshot is gone, no slots are restored until it is back, and the
  `basera_warm_source_errors_total` metric counts the attempts.
- **Who can use it.** `warmFrom` names an agent in the class's own tenant, and a sealed snapshot
  opens only as its source. Copies share the saved session's cookies and tokens (see
  [SNAPSHOTS.md](SNAPSHOTS.md#many-copies-at-once)).
- In a cluster, a chunk gets the snapshot through its routers, as forks do.

### Env values in snapshots

A daemon with `[snapshots]` set keeps a copy of each suspended agent in a snapshot store (a
directory or an S3 bucket), together with the agent's spec, so `basera snapshots restore` can
rebuild agents after the daemon loses its database. Env values are secrets, so they are never
written to the store in readable form:

- **With a key,** they are encrypted. Make a key once and keep it safe, outside the store:

  ```sh
  openssl rand -base64 32 > /etc/basera/snapshot-key
  chmod 600 /etc/basera/snapshot-key
  ```

  ```toml
  [snapshots]
  kind = "local"
  dir = "/mnt/backup/basera"
  secret_key_file = "/etc/basera/snapshot-key"
  ```

  A daemon restoring from the store needs the same key to get the values back.
- **Without a key,** only the variable names are kept. The agent is restored without the values,
  and restore says so for each one:

  ```text
  restored       me/build
  warning        me/build: env values not stored; re-apply them
  ```

  Apply the agent's spec again, values included, before using it.
- `RegistryCredential`s are not in snapshots: after a restore, apply them again.

### Encrypted snapshots

With `secret_key_file` set, every snapshot is encrypted before it is written to the store:
suspend copies, named snapshots and a cluster chunk's uploads, memory checkpoints included
(ADR-055). A snapshot opens only with a key it was written for, only as the agent it belongs to
(or a fork of it), and only whole: a changed, truncated or copied snapshot fails with
`bad_snapshot` before the agent's files are touched.

- **Rotating the key** takes two rollouts, so no daemon meets a snapshot under a key it lacks:
  first add the new key to `previous_key_files` everywhere; then make it `secret_key_file` and
  move the old one to `previous_key_files`, until every snapshot written with it is gone or
  rewritten.
- **In a cluster**, upgrade the routers, then every pool, before setting a key; use the same key
  for every pool a tenant can reach, since a fork may land in any of them.
- **Old snapshots** in the clear still restore. `require_encryption = true` refuses them.
- **Losing the key** loses every snapshot written with it; keep a copy outside the store.

If a disk-sized agent's workspace is restored from its snapshot while an old disk image is still
on the host, the old image is thrown away and a fresh one of `spec.resources.disk` holds the
restored files.

### In a cluster

A cluster spreads agents over chunks, the pods that run them, behind routers that send each call
to the right chunk.

- **Env values and credentials** travel with the agent. A tenant's `RegistryCredential` is sent
  only to chunks in pools (groups of chunks) that serve that tenant, so no chunk holds another
  tenant's logins.
- **Resizing** takes the extra CPU and memory on the agent's current chunk when it has room. When
  it doesn't and a snapshot store is configured, Basera suspends the agent, gives it the new size
  and wakes it on a chunk that has room, from the snapshot the suspend took; `basera status`
  then names the new chunk. Without a snapshot store the resize is refused and nothing changes.
- **Disk** counts toward a chunk's room. Agents' disks are sparse: they take space only as files
  are written. So placement checks two things on the chunk's state-dir disk:
  - its free space above a floor must hold the running agents' checkpoints (their memory) and
    the new agent's own;
  - the workspace and root disk sizes of its agents, running or suspended there, must stay
    within the disk's size times an overcommit factor.
- **Disk settings** live in `[cluster.disk]` (Helm `cluster.disk`):
  - `floor`: always kept free: 50Gi in the chart, 2Gi on a single daemon;
  - `floor_percent`: the floor is at least this share of the disk: 15 in the chart, 0 on a single daemon;
  - `overcommit`: 3;
  - `reserve_checkpoints`: true.
- **A full disk** refuses a start or restore with `507 insufficient_storage` when the room left
  above the floor is less than the agent's memory, on a single daemon too. A router then tries
  another chunk, or waits for a scaled pool to grow. A chunk older than this reports no disk and
  is placed on as before.

### Errors

| Status | Code | Means |
|---|---|---|
| 422 | `validation_failed` | A bad env name or duplicate, a new variable without a value, a missing `RegistryCredential` or one for a different registry, or (at start) a disk smaller than the current one |
| 422 | `disk_unsupported` | The agent asks for a disk and this daemon can't mount one |
| 403 | `registry_not_allowed` | The image's registry isn't in `[images] registries`, or `*` admitted it but it resolves to an internal address |
| 502 | `image_pull_failed` | The registry refused the pull (often a wrong login) or the image doesn't exist |
| 507 | `insufficient_capacity` | Cluster: the chunk has no room for the new size and there is no snapshot store to move with, or no chunk has room |
| 507 | `insufficient_storage` | The node's disk has less room above its floor than the agent's memory, which its checkpoint may take |
| 202 | `resize_pending` | Cluster: the agent was suspended with its new size, but its snapshot wasn't stored within 60 s; it wakes on a chunk with room at its next call |

## Let agents install packages

Agents often need a tool the sandbox doesn't have. With `root: true` an agent's commands run as
root inside its sandbox, on a root filesystem of its own: `apt-get install`, `pip install` and
`npm install -g` work, and what they install stays with the agent across idle suspends, wakes on
another node, snapshots, rollbacks and forks. It needs the gVisor runtime.

```yaml
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: builder}
spec:
  runtimeClass: gvisor
  root: true                         # every agent of this class; an agent can set it too
  image: docker.io/library/ubuntu:24.04   # optional: without it the daemon's root image is used
  policy:
    net:
      - {preset: ubuntu}             # apt
      - {preset: pypi}               # pip
```

```sh
basera apply -f builder.yaml
basera new dev --class builder
basera exec dev -- sh -c 'apt-get update && apt-get install -y jq'
basera exec dev -- jq --version      # still there after the agent sleeps and wakes
basera snapshot dev with-jq          # and in every fork of this snapshot
basera fork dev dev-2 --snapshot with-jq
```

- **Root inside, not outside.** gVisor is the kernel root talks to; root in the sandbox can change
  only the sandbox's own files. The node's directories are not mounted into a root agent at all:
  its `/usr` and `/etc` come from its image.
- **Without an image** a root agent starts from `[agents] root_image`, by default the official
  Basera image of the daemon's release, which has `python3`, `node`, `gcc` and the rest of what
  agents without root see.
- **Installs need egress.** No grant means no network. `preset` names a set of hosts: `pypi`,
  `npm`, `yarn`, `debian`, `ubuntu`, `alpine`, `crates`, `go`, `github`, and `internet` (any host
  on ports 80 and 443). A preset is like listing its hosts yourself, so a tenant policy still
  narrows it. Private, loopback and link-local addresses (cloud metadata) stay unreachable
  whatever the policy says. A changed `net` (the agent's, its class's or the tenant's policy)
  applies to a running agent's next connection; changed file rules wait for its next start.

  Your own registry or mirror is a rule like any other, `{port: 443, host: artifactory.example.com}`
  (`host` may be `*.example.com`; leave it out for any host on that port, or set `"*"` with no
  port for every host on every port, internal addresses still refused), or a preset of your own
  that agents and tenants name like the built-in ones.

  A `host` may also be an IP address or network:
  - `1.1.1.0/24` or `2606:4700::/32` covers every address in it. Bits past the length are
    ignored, so `1.1.1.7/24` is `1.1.1.0/24`.
  - `1.1.1.1` covers that address in any spelling (`::ffff:1.1.1.1` too).
  - Transparent egress decides by the destination address too, so it covers a connection
    there through any name. The proxy decides by the host the client asked for.
  - It doesn't make the agent's resolver answer names; grant a name for that. The resolver
    never answers an address asked as a name.
  - `::/0` covers IPv4 addresses too, since they compare as `::ffff:a.b.c.d`.
  - A host written like an address that doesn't parse is refused when the policy is written:
    `1.1.1.0/33`, `010.0.0.1`, `[2001:db8::1]` or a zone such as `%eth0`.
    In a preset it is logged at start and matches nothing.

  An operator's preset:

  ```toml
  [policy.presets]
  artifacts = ["artifactory.example.com:443", "*.jfrog.io:443"]   # "*:8443" is any host on 8443
  ```
- **What persists.** Everything the agent writes outside `/workspace`, `/tmp` included, lives in
  its own layer next to the shared image, as plain files on the node. A build that unpacks into
  `/tmp` spends disk, not memory. Snapshots carry the layer with the workspace, so its size counts
  toward the snapshot. The root directory keeps the image's mode, so other users (`postgres`,
  `_apt`, `agent`) can run programs too.
- **Whose `/workspace`.** A root agent's `/workspace` is root's; without root it is uid 1000's.
  Either way it is mode 0755, so the agent's service users (`postgres`, `www-data`) can enter it.
- **How much.** That layer is on a filesystem of its own, `spec.resources.rootDisk` in size, or
  the daemon's `[agents] root_disk` (10Gi) when the agent doesn't say: past it, writes fail with
  "no space left on device", so an agent can't fill the node's disk. It is mounted `nosuid` and
  `nodev` on the node. A larger size takes effect at the next start; it never shrinks, and a layer
  from before, or a restored one bigger than the size, gets room for itself. `root_disk = "0"`
  lifts the limit for agents that don't set one.
- **Without root** (the default), agents run as an unprivileged user (on gVisor uid 1000, named
  `agent` unless the image has its own; see [Private images](#private-images)). Their own
  installs go in `/workspace` (`pip install --user`, a virtualenv, `npm install`).

| Error | Meaning |
|---|---|
| 422 `validation_failed` | `root` on a runtime that can't run images (Light) |
| 503 `no_root_image` | A root agent without an image on a daemon with an empty `root_image` |
| 422 `disk_unsupported` | A root disk on a daemon that can't mount one (it needs root with `CAP_SYS_ADMIN` and e2fsprogs) |
| 403 from the proxy | The registry's hosts aren't granted (add a preset), or the name resolves to an internal address |
| 502 or 504 from the proxy | The host is granted but its name didn't resolve, or it couldn't be reached: retry, or check DNS |

Every program reaches the network through the agent's egress gateway, an HTTP proxy that Basera
sets in the agent's `HTTP(S)_PROXY`. It decides each connection in this order, and journals each
decision as `net_allowed` or `net_denied`:

```mermaid
flowchart LR
    P["pip · apt · npm · curl<br/>in the agent"]:::dp -->|"CONNECT host:443<br/>or http:// URL"| A{"host and port<br/>granted"}:::cp
    A -->|"no"| D1["403"]:::store
    A -->|"yes"| R{"name resolves"}:::cp
    R -->|"no"| D2["502"]:::store
    R -->|"to an internal address<br/>loopback · private · metadata"| D1
    R -->|"to a public address"| C{"connects within 10 s"}:::cp
    C -->|"refused · timed out"| D3["502 · 504"]:::store
    C -->|"yes"| UP(("the host<br/>at the checked address")):::star

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

A 403 is policy and won't change on retry; a 502 or 504 is the network and may. A refusal reads
`403 Blocked by egress policy`, which pip and npm print, with the host and the reason in the body
and `X-Basera-Egress: denied`.

**Clients that don't use a proxy** (`psql`, `mysql`, `redis-cli`, `ssh`, `git@host:`, anything over
UDP) get out on gVisor with `egress: transparent` on the AgentClass ([RFC-0017](rfcs/0017-transparent-egress.md)).
The agent then has a network of its own whose every TCP connection and UDP datagram the host sends
to the same gateway, so the same grants decide it, with no client configuration:

```yaml
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: dev}
spec: {runtimeClass: gvisor, egress: transparent}
```

- **Names come from the gateway.** The agent's resolver is the gateway: a name no grant covers
  doesn't resolve, one that resolves to an internal address is refused, and a connection is
  checked against the name it was resolved from. A client that skips that resolver is named by
  its TLS SNI or HTTP `Host`, but only if the gateway's own lookup of that name gives the address
  it dialled; otherwise only a grant for the bare address lets it through.
- **The protocol counts.** `{proto: udp, port: 53, host: 1.1.1.1}` lets DNS reach that server; a
  TCP grant doesn't cover UDP.
- **A denied connection is reset** after it opens, not refused outright; a denied UDP datagram
  is answered with a port unreachable, so the client fails at once.
- **`ping` works** to any host a grant reaches, and to the gateway (`10.64.0.1`). The gateway
  sends the echo from the chunk and hands the reply back; other ICMP never leaves.
- The proxy variables stay set, so proxy-aware clients still go through the gateway the old way.
- **Limits.** An agent holds at most 256 egress connections and 256 UDP flows at once; past
  that, new ones are refused ([ADR-094](DECISIONS.md#adr-094-one-agent-cant-take-the-daemons-file-descriptors-2026-12-30)).

### Send traffic through an upstream proxy

Some traffic must leave through a proxy: a corporate forward proxy, or a gateway that audits
calls or adds credentials. The operator names the upstreams; an AgentClass or Agent routes hosts
to one. An agent's own routes replace its class's.

```toml
[egress.upstreams.proxy]
address = "proxy.example:3000"   # an HTTP proxy that accepts CONNECT
agent_header = "x-agent"         # optional: the calling agent's name
tenant_header = "x-tenant"       # optional: its tenant
```

```yaml
spec:
  policy:
    net: [{proto: tcp, port: 443, host: api.example.com}]
  egressRoutes: [{hosts: [api.example.com], via: proxy}]
```

- **Policy first.** A route only redirects a connection the policy allows. Internal hosts stay
  refused.
- **TCP, both egress modes.** The upstream gets `CONNECT host:port`, or plain HTTP in absolute
  form. UDP isn't routed.
- **Identity the agent can't fake.** The gateway adds the headers and drops any the agent sent
  under the same names. A warm slot is named after the agent that claimed it.
- **The upstream resolves.** A routed host the daemon can't resolve is still sent; one that
  resolves to an internal address is refused.
- **Fails closed.** An unknown, refusing or unreachable upstream fails the connection. It never
  goes out directly.
- A spec change applies to the next connection.
- Upstream names are lowercase letters, digits and `_`. In Helm: `egress.upstreams`. From the
  environment: `BASERA_EGRESS__UPSTREAMS__<NAME>__ADDRESS`, `__AGENT_HEADER` and
  `__TENANT_HEADER`.

See [ADR-093](DECISIONS.md#adr-093-egress-routes-through-an-upstream-proxy-2026-12-30).

### Run Docker inside an agent

A root agent whose image runs `dockerd` can run containers, and `docker compose` works. Such images
usually run the daemon without iptables (`"iptables": false`), where a bridge network gives
containers no way out, and so without a default bridge (`"bridge": "none"`). Build steps default
to the bridge and then fail with `network bridge not found`. Build on the host network:

```sh
docker build --network=host -t app .
```

In Compose, per service:

```yaml
services:
  app:
    build: {context: ., network: host}
```

Checked with a daemon configured with `"iptables": false`, `"bridge": "none"` and the `vfs`
storage driver.

## Run agents on GPUs

An agent can ask for whole devices by class, such as NVIDIA GPUs, and run CUDA inside its
gVisor sandbox. The device is its alone from the moment its sandbox starts until it stops
([RFC-0007](rfcs/0007-accelerators.md)). This is **experimental** and off unless the operator
enables it: it has been checked on single-GPU hosts only. It needs a gVisor host or chunk that
was given GPUs; [INSTALL.md](INSTALL.md#gpus) sets one up, and `basera doctor --accelerators`
says whether a host is ready.

### Ask for a GPU

```yaml
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: train}
spec:
  class: py                      # an AgentClass with runtimeClass: gvisor
  image: docker.io/pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime
  resources:
    memory: 16Gi
    accelerators: {"nvidia.com/gpu": 1}
```

```sh
basera apply -f train.yaml
basera exec train -- nvidia-smi -L                         # GPU 0: NVIDIA ... (UUID: GPU-...)
basera exec train -- python -c 'import torch; print(torch.cuda.get_device_name(0))'
basera get agents train -o yaml                            # status.accelerators: {nvidia.com/gpu: ["0"]}
```

- **Whole devices.** The count is how many devices the agent gets, never a share of one. A class
  can set `resources.accelerators` for all its agents; an agent's own map replaces the class's.
- **Only what the driver needs.** The device reaches the sandbox only through gVisor's proxy
  for that vendor (nvproxy), with the `compute` and `utility` driver capabilities: CUDA and
  `nvidia-smi`, no graphics or video. The host's driver files are mounted read-only; sockets
  of host daemons (persistence, MPS, fabric manager) and CDI hooks never reach the sandbox.
- **Quotas.** A tenant's `Quota` can cap the devices its agents hold at once:
  `maxAccelerators: {"nvidia.com/gpu": 4}`.
- **gVisor only.** An agent of a Light class that asks for a device is refused.

### Choose a model

In a cluster, the router places an agent that asks for devices only on a chunk with that many
free, as it does with CPU and memory. Each chunk labels itself with its devices' model and
memory, so a selector picks a model:

```yaml
spec:
  resources:
    accelerators: {"nvidia.com/gpu": 1}
  placement:
    selector: {"basera.dev/accelerator.nvidia.com/gpu.model": "NVIDIA-H100-80GB-HBM3"}
```

The model is the product name with spaces as dashes; `.memory` is the device memory, like
`81559Mi`. `basera doctor --accelerators` on a host, or its daemon's `GET /capacity`, shows both.

### Starting, freezing and suspending

| What happens | An agent with devices |
|---|---|
| Created | Always boots its own sandbox: a warm slot can't be given a device once it has started, so classes with devices keep no warm pool |
| Idle | Frozen in place, keeping its devices and memory |
| Suspended (idle too long, by its owner, or a node draining) | Keeps its **files only**, and its devices go back to the node. GPU memory isn't checkpointed yet, so its processes stop; the journal's `lifecycle` entry says `kept: files` with a note saying why |
| Resumed | Starts cold over its files and takes free devices again, maybe not the same ones |
| Its sandbox dies, or it is deleted | Its devices go back at once |

A memory snapshot taken while an agent had no devices doesn't restore onto devices: such an
agent starts over its files, journalled `restore_failed`.

### Errors

| Answer | Why |
|---|---|
| `409 accelerators_unavailable` | No node can give the agent its devices now. The message says why: the class doesn't exist here, all its devices are in use, the host's driver isn't one this runsc supports, or the runtime can't attach devices. A create is refused rather than leaving an agent that can't start; a resume or call answers the same until devices are free |
| `422 invalid` | A class that isn't `<domain>/<name>`, or a count of 0 |

### Driver and runsc compatibility

gVisor's nvproxy supports an exact list of NVIDIA driver versions per runsc release. A node
checks its host driver against the runsc it starts sandboxes with, and against the previous
one it keeps for older checkpoints:

| The host driver is in | The node |
|---|---|
| the current runsc's list | offers its GPUs |
| only the previous runsc's list | offers them on the previous runsc, with the condition `DriverAging`: the next Basera upgrade may drop that runsc, so upgrade the driver first |
| neither | offers none, with the condition `AcceleratorsUnavailable` and the exact reason |

The condition is in `GET /capacity`, the `gvisor` RuntimeClass's status, the daemon's start log
and `basera_accelerators{state="unavailable"}`. Ask before you change either side:

```sh
basera doctor --accelerators                                # this host: devices, driver, each runsc
basera doctor --accelerators --driver 550.163.01            # before a driver upgrade
basera doctor --accelerators --runsc /opt/runsc-next/runsc  # before a Basera upgrade
```

It exits 1 when devices would be left with no runsc to drive them. To upgrade a host's driver,
check the target with `--driver`, drain the node (its agents suspend with their files and resume
elsewhere), upgrade, and restart the daemon: devices are found again at start.

## Working with a running agent

Once an agent is running you can do these things with it besides calling its tools:

- **Run a command and watch its output as it is written** (like `kubectl exec`).
- **Open a terminal** in it, with your keys going to the program (like `kubectl attach`).
- **Pipe bytes through a program**: your stdin, stdout and stderr as its own, binary-safe.
- **Reach a port inside it** from your machine (like `kubectl port-forward`).
- **See and drive its display**: screenshots, mouse and keyboard, and a live view over VNC.
- **Follow the logs** of a program running in the background.
- **Move files in and out**, and pick up a large transfer where it stopped (like `kubectl cp`).
- **Watch its files** for changes as they happen.

Each section shows the `basera` command, where there is one, and then the raw HTTP call. The
protocol is specified exactly in the [reference](#protocol-reference) at the end. If your platform
already has its own sandbox SDK or API, [protocol adapters](#protocol-adapters) show how to serve
it on top of these calls.

The HTTP examples talk to a daemon started with `basera up`:

```sh
S=~/.basera/run/basera.sock
A=http://basera/apis/basera.dev/v1alpha1/agents
basera exec demo -- true          # creates agent "demo" if it doesn't exist
```

To reach a remote daemon or a cluster router instead, use `curl https://HOST:7878/apis/...` with
`-H "Authorization: Bearer $BASERA_TOKEN"` in place of `--unix-socket $S`. The CLI does the same
with `--url` and `--token` (or `BASERA_URL` and `BASERA_TOKEN`).

Two terms come up below:

- **NDJSON** (newline-delimited JSON): one JSON object per line. Streamed answers use it, so a
  client can act on each line as it arrives.
- **base64**: program output can be any bytes, so streams carry it base64-encoded. `aGkK` is
  `hi` followed by a newline.

### Run a command and stream its output

```sh
basera exec demo -- sh -c 'for i in 1 2 3; do echo $i; sleep 1; done'
```

The numbers appear one per second, and `basera` exits with the command's exit code. Ctrl-C stops
the command in the agent too.

The same over HTTP. `-N` stops curl from buffering:

```sh
curl -sN --unix-socket $S -X POST $A/demo/exec \
  -d '{"program": "sh", "args": ["-c", "for i in 1 2 3; do echo $i; sleep 1; done"]}'
```

```
{"stdout":"MQo="}
{"stdout":"Mgo="}
{"stdout":"Mwo="}
{"exit":0}
```

The last line is always `{"exit": CODE}`, or `{"error": {...}}` when the command could not run
to the end (it was not found, or ran past its `timeout_ms`). A non-zero exit code is a result,
not an error. A reader that falls behind slows the command, as a pipe would; `timeout_ms` still
ends it on time. A command its sandbox killed for memory, with the sandbox running on (gVisor),
ends `{"exit": 137, "oom_killed": true}`; the `exec` tool, `process_get`, `process_list`, a
process's logs and the `process_exit` event carry `oom_killed` the same way.

If the client disconnects, the command is killed. Send `"detach": true` to let it run to the end
anyway; its output is then thrown away. For a program you want to keep running and check on
later, start a background process instead ([below](#follow-a-background-process)).

The `exec` tool (`POST $A/demo/tools/exec`) runs the same command but answers once, when it ends,
with all the output in one JSON object. Use whichever fits.

### Open a terminal

```sh
basera shell demo                  # a shell
basera shell demo -- python3       # any program
```

The local terminal switches to raw mode, so Ctrl-C, Ctrl-Z, arrow keys and tab completion go to
the program in the agent. Resizing your window resizes the remote terminal. `basera shell` exits
with the program's exit code. Piped input works too:

```sh
printf 'echo hi\nexit 3\n' | basera shell demo; echo $?      # hi, then 3
```

`basera exec` takes Docker's flags for the same terminal, with `-e` and `-w` as usual:

```sh
basera exec -it demo -- bash               # same as basera shell demo -- bash
basera exec -it -e DEBUG=1 demo -- python3
basera exec -t demo -- top -b -n 1         # a terminal for output only; your keyboard isn't sent
```

`-i` without `-t` gives the command your stdin with no terminal in between
([below](#pipe-bytes-through-a-program)). `--timeout` applies only without `-i` and `-t`.

A terminal is a **WebSocket**: one HTTP request that both sides then keep open and use to send
messages, called frames, in either direction. Keystrokes and output travel as binary frames;
control messages (resize, signal, exit) as small JSON text frames. The exact frames are in the
[reference](#get-attach).

[`examples/terminal/attach.py`](../examples/terminal/attach.py) is a complete terminal client in
about 150 lines of standard-library Python, including the WebSocket framing:

```sh
python3 examples/terminal/attach.py demo
printf 'echo hi\nexit 3\n' | python3 examples/terminal/attach.py demo; echo $?
```

If the connection drops, the program keeps running for five minutes (thirty with
`persistent=true`). A client that reconnects with the session id from the first frame
(`?session=ID`) gets the last 256 KiB of output replayed and carries on, taking the session over
if the old connection still looks open. `basera shell` does not reconnect by itself.

An open terminal counts as activity, so the agent is not frozen while it is open, even when
nobody types.

### Pipe bytes through a program

```sh
basera exec -i demo -- sh -c 'cat > data.tar' < data.tar          # any size, byte for byte
basera exec -i demo -- tar czf - src > src.tgz                    # and back out
printf 'hello' | basera exec -i demo -- wc -c                    # 5: end of input arrives
```

Without a terminal nothing is translated: your stdin reaches the program as it is, its stdout
and stderr come back apart, and `basera` exits with its exit code (128 + the signal if it was
killed). Tools that speak a protocol over stdio, such as `rsync` and `scp`, can run over it.
Nothing piles up anywhere: if your side stops reading, the program blocks at its next write,
as it would writing to a slow pipe.

Over the API this is the `attach` WebSocket with `pty=false` and a `command`. Your input goes as
binary frames and `{"type": "eof"}` ends it; output comes back as binary frames whose first byte
says which stream (1 stdout, 2 stderr), and `{"type": "exit", ...}` comes last. There is no
session to come back to: a client that disconnects kills the program. The frames are in the
[reference](#get-attachptyfalse).

### Forward a port

```sh
basera port-forward demo 8000              # localhost:8000 reaches port 8000 inside demo
basera port-forward demo 15432:5432        # a database inside, on local port 15432
```

Each local connection becomes a TCP connection to the port on the agent's own loopback
(127.0.0.1, then ::1), so a server that only listens on `localhost` is reached too. The port
needn't be exposed with `basera ports`: like exec, this is your own access, while exposed ports
are for sharing a URL. Only the agent's loopback is reachable this way, never the host's or
another agent's. Tools that forward over their own connection, such as `ssh -L`, can use it too.

Over the API it is `GET ports/{port}/connect`, a WebSocket whose binary frames carry the
connection's bytes both ways; `{"type": "eof"}` from either side is a half-close. Nothing
listening is `502 port_closed` before the upgrade.
[Reference](#get-portsportconnect).

Bytes on an open pipe attach or port tunnel keep the agent from going idle, as on a terminal; one
open but silent doesn't. A frozen agent thaws when the client sends anything (bytes, a signal,
`eof`), and a suspend ends the stream with close code 1001 and the reason `agent suspended`. An agent has
at most 64 of them open at once (`agents.max_streams`); one more is `429 too_many_streams`.

### See and drive its display

An agent created with `spec.display` has an X display its programs draw on (RFC-0010). It runs
inside the agent's sandbox, from a read-only bundle Basera ships, so any image works. Its
programs get `DISPLAY=:1`; an image, class or agent can still set its own.

```yaml
spec:
  class: default
  display: {width: 1280, height: 720}   # 320x200 to 3840x2160; {} is 1280x720
  resources: {memory: 2Gi}              # at least 512Mi with a display
```

- **Runtime.** gVisor only, on a host with the display bundle (`gvisor.display`). Light refuses
  `spec.display` with `422`.
- **Changes.** A change to `display` applies at the next fresh start. A suspended agent's
  checkpoint keeps the display it was taken with.
- **Warm pools.** A class with a display boots its warm slots with the display up. An agent
  takes a slot only if its `display` is unset or equal to the class's.
- **Suspend.** Suspend, resume, forks, named snapshots and moves keep the screen and its windows.

```sh
basera display desk                                  # 1280x720 ready, 0 restarts
basera display desk screenshot -o screen.png
basera display desk act '[{"type":"click","x":200,"y":120},{"type":"type","text":"hello"},
                          {"type":"key","keys":"Return"},{"type":"screenshot"}]' -o after.png
```

Over the API:

```sh
curl --unix-socket $S $A/desk/display
# {"enabled":true,"ready":true,"width":1280,"height":720,"restarts":0,"protocol":1}
curl --unix-socket $S "$A/desk/display/screenshot?format=jpeg&quality=70" -o screen.jpg
curl --unix-socket $S $A/desk/display/actions \
  -d '{"actions":[{"type":"click","x":200,"y":120},{"type":"type","text":"hello"}]}'
# {"results":[{"x":200,"y":120},{"x":200,"y":120}]}
```

Actions run in order and stop at the first that fails. Every result is the pointer's position
after its action. A failed action's index is `failed_at`, and its reason is `error`. The
[reference](#post-displayactions) lists the actions. Agents get the same as the tools
`display_screenshot` (an image, over MCP too) and `display_act`.

For a live view, `GET display/vnc` is a WebSocket carrying RFB (VNC), so noVNC can connect to
it with your token. Only a view's input counts as activity: a view left open lets the agent go
idle, and closes after 30 minutes without input (`agents.display_view_idle`, close code 4000). An
agent has at most 2 views open (`agents.display_views`). The viewer's clipboard and resizes never
reach the agent.

### Find things on its display

Rather than guess coordinates, an agent can ask what is on the screen (RFC-0015). The display
bundle carries an accessibility bus and OCR. Both run in the agent's sandbox, on its CPU.

```sh
basera display desk find --role button --visible      # role, name, box and node id
basera display desk text --find "Pay now"             # where OCR reads that text
basera display desk marks -o marked.png               # numbered boxes on what to act on
basera display desk act '[{"type":"click","mark":3}]'
basera display desk act '[{"type":"a11y_invoke","node":":1.2|/org/a11y/atspi/accessible/87"}]'
```

- **Accessibility tree.** GTK and Qt programs publish theirs. Start Chromium or Chrome with
  `--force-renderer-accessibility` and `ACCESSIBILITY_ENABLED=1`. A browser builds its tree on
  first use, so the first read of a new page may be short.
- **OCR** reads anything drawn, accessible or not. Each call reports its `cpu_ms`. An agent may
  spend `agents.display_ocr_cpu` (15 s) of CPU on it in any minute; past that, calls answer
  `429 ocr_budget_exceeded` with `retry_after_s`.
- **Marks.** `display/marks` draws a numbered box on each control the tree lists and each line
  of text no control covers, and returns the list. `{"type": "click", "mark": N}` then clicks the
  centre of mark N, as it was on the display.
- **Untrusted.** Names and text come from the agent's programs. The journal keeps how many
  nodes or words a call found, never what they say.

Agents get the same as the tools `display_find`, `display_read_text` and `display_screenshot`
with `marks`. Displays started before 0.7.0 answer `409 display_outdated`.

### Hand the display to a person

For a login, a CAPTCHA or an approval the agent can't do, it hands its display to a person
(RFC-0016). The handoff answers a link to a page with the agent's screen and a Done button. The
agent sends the link however it reaches people, then waits.

```sh
basera tool desk display_handoff '{"message": "solve the CAPTCHA", "timeout_s": 3600}'
# {"holder": "human", "message": "solve the CAPTCHA", "until": "...", "link": "https://.../handoffs/..."}
basera tool desk display_wait_control '{}'   # returns on Done, a cancel or the timeout
basera display desk wait --timeout 1h        # the same from a shell: "agent (done)"
```

- **The link** needs no API token: its secret is the credential. It uses the URL the handoff
  call came in on (`X-Forwarded-Host` and `-Proto` behind a proxy), so a daemon reached only over
  its socket needs its network listener for the page to open. It opens for one person at a
  time (a second gets `409 handoff_in_use`), and it stops working when the handoff ends. Treat
  it like a password. The page sends no referrer and isn't cached.
- **The end.** A handoff ends by `done` (the person pressed Done), `cancelled` (an owner set
  another holder) or `timeout` (`timeout_s`, 1800 s by default, up to a day). Control and the
  wait answer `end`.
- **Waiting** (`GET display/control/wait?timeout_s=N`, up to 300 s, or the tool) neither wakes
  the agent nor keeps it awake. Ask again to wait longer.
- **Suspend.** The agent may go idle and suspend while it waits. The handoff is kept, and opening
  the link wakes the agent once the secret checks out. On a cluster, an agent moved to another
  chunk while asleep loses its handoff, and the link answers `404`.
- **Notify.** Each change is journalled as `display_control`, with who made it, how long the last
  holder held the display and how a handoff ended. The journal never carries the link. A
  notifier that hears of a handoff reads the link from `GET display/control` with an owner's
  token.

| Holder (`GET`/`POST display/control`) | The agent's input actions | A live view's input |
|---|---|---|
| `agent` (the default, and after a restart) | run | dropped: the view is view only |
| `shared` | run | reaches the display |
| `human` | `409 human_in_control`, with the message | dropped, except on the handoff's page |

An owner can take the display for a person at any time with `POST display/control {"holder":
"human"}`, which answers a link the same way. Screenshots, waits, the cursor and windows work
for the agent whoever holds it. Before 0.8.0 `shared` was the default.

The journal records each call's action kinds and counts, never typed text or key names. To keep
the screens too, record the agent (below).

**For computer-use models** (RFC-0011):

- **Scale.** `scale_to=xga` (1024×768), `wxga` (1280×800) or a longest edge in pixels fits the
  screenshot inside that box. Models read coordinates best off images this size. The
  `Basera-Display-Scale` header (or `scale` in JSON) is display pixels per image pixel. Send
  actions with `"scale_to"` and `"coordinate_space": "scaled"` to click in the image's pixels;
  results come back in them too.
- **Zoom.** `region=x,y,width,height` returns that part of the display.
- **Settle, then look.** `wait_stable` waits until the screen stops changing (`stable: false` at
  its timeout is not a failure), and `screenshot` can come anywhere in a list, each image in its
  own result.
- **Skip unchanged screens.** Every screenshot's `ETag` (or `token`) names the screen. Send it
  back as `If-None-Match` (or `if_changed_since`): a screen that hasn't changed is `304` with no
  image, and one that has carries `Basera-Display-Changed: x,y,width,height`. `crop=changed`
  returns only that area.
- **Where a cropped image is.** An image that isn't the whole screen (`region` or
  `crop=changed`) carries `Basera-Display-Region: x,y,width,height` (or `region` in JSON): the
  area of the display it shows, in display pixels.
- **Keys and windows.** `key_down` and `key_up` hold keys across actions, and every held key is
  released when the call ends. `GET display/windows` (or the `windows` action) lists the
  top-level windows. Titles are the agent's programs' text.

```sh
basera display desk screenshot -o s.png --scale-to xga
curl --unix-socket $S $A/desk/display/actions -d '{"scale_to":"xga","coordinate_space":"scaled",
  "actions":[{"type":"click","x":512,"y":288},{"type":"wait_stable"},{"type":"screenshot"}]}'
```

A display started before 0.7.0 answers the new actions with `409 display_outdated` until the
agent starts fresh. Scaling and regions work on every display, and a conditional screenshot it
can't test comes back whole.

### Record what it did on its display

`spec.recording` on an Agent or its AgentClass keeps every display call (`display/actions` or
the `display_act` tool) as a **step**: when it ran and for how long, who made it, its action
kinds and counts, the characters it typed (never the text), and two frames. **Before** is the
screen the caller last saw, its last screenshot or the previous step's after frame. **After** is
the screen once the call returned.

```yaml
spec:
  recording:
    display: true
    frameSize: 640        # a frame's longest edge, 160 to 1280
    retainDays: 30        # 1 to 365
```

```sh
curl --unix-socket $S "$A/desk/recording?limit=100"        # steps, oldest first; then ?after=<continue>
curl --unix-socket $S $A/desk/recording/frames/<id> -o f.jpg
curl --unix-socket $S $A/desk/recording/export -o desk.tar  # steps.jsonl and frames/<id>.jpg
```

- **Free on the step.** No frame is taken before a call replies. Without a final screenshot the
  daemon takes one after replying, and only a step that comes right behind waits for it.
- **Applies to the next call.** Turning it on or off needs no restart.
- **Frames expire.** Each is deleted after `retainDays`, and the steps that name it leave the
  recording (the journal keeps their counts). The
  recording outlives the agent until then: read a deleted agent's with `?uid=`. A rollback
  restores the agent, not its recording.
- **Metered.** `GET .../stats` reports `recording_bytes`.

Frames show the screen, so they can show what was typed on it. Recording is off unless asked
for.

**In a cluster** recordings outlive their chunk. Chunks upload each frame to the snapshot store
(`recordings/<expiry day>/<tenant>/<uid>/`) and ship each step in the journal; routers serve the
recording from both, so it reads the same after the agent moves, sleeps or is deleted. A frame not
uploaded yet comes from the chunk that holds the agent. The controller deletes expired days, and a
bucket lifecycle rule on `recordings/` can do it too. It needs the routers' audit trail
(`--audit`, chart `cluster.audit`) and a snapshot store: without them `spec.recording` is refused with
`422 recording_unavailable`.

### Drive its browser through DevTools

For web tasks, a page's elements are steadier to work with than its pixels. Start the agent's
browser with remote debugging on its loopback (`--remote-debugging-port=9222`), and its DevTools
are at `agents/{name}/devtools/`, with your token:

```js
const browser = await chromium.connectOverCDP(
  "https://basera.example/apis/basera.dev/v1alpha1/agents/desk/devtools",
  { headers: { Authorization: `Bearer ${token}` } });
```

- The `/json` answers point their WebSocket URLs back through the API, as you reached it
  (`X-Forwarded-Host` and `X-Forwarded-Proto` from a proxy in front are honoured).
- A request with an `Origin` header is refused (`403 origin_refused`): a web page can't drive the
  browser with your credentials. Clients such as Playwright and Puppeteer send none.
- The port needn't be in `spec.ports`, and it can't be public there: a preview URL never reaches
  it. The daemon's `agents.devtools_port` (9222) says which port it is.
- Connections are journalled as `port_opened` and `port_closed`, and screenshots and
  `display/actions` keep working on the same desktop.

### Follow a background process

```sh
p=$(basera start demo -- sh -c 'echo first; sleep 2; echo last')
basera logs -f demo "$p"           # first, then last two seconds later; ends with the process
```

Ctrl-C stops following; the process keeps running. `basera kill demo "$p"` stops it.

Over HTTP, start the process with the `process_start` tool and read its output with
`processes/logs`:

```sh
p=$(curl -s --unix-socket $S -X POST $A/demo/tools/process_start \
  -d '{"program": "sh", "args": ["-c", "echo first; sleep 2; echo last"]}' \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["process_id"])')
curl -sN --unix-socket $S -X POST $A/demo/processes/logs -d "{\"process_id\": \"$p\", \"follow\": true}"
```

```
{"stdout":"Zmlyc3QK"}
{"stdout":"bGFzdAo="}
{"cursor":11,"state":"exited","exit":0}
```

Without `"follow": true` the answer stops at the output there is now, and its last line says
whether the process is still `running`. Its `cursor` is how many bytes of output the process has
written so far; pass it as `since` next time to get only what is new. Basera keeps the last 4 MiB
of each process's output; when older output had to be dropped, a `{"dropped": true}` line says
so.

### Start a command with the agent

`spec.command` is a program and its arguments that the agent starts by itself, such as a server
it should always have:

```yaml
spec:
  class: default
  command: [python3, -m, http.server, "8080"]
```

- **A background process.** It runs like one started with `basera start`: with the agent's env,
  in `/workspace`, listed in `basera ps` with its logs. Unlike other background processes it has
  no 24h limit.
- **Not activity.** Like a container's main process, it doesn't keep the agent awake. Calls and
  port traffic that reach it do, as do other background processes.
- **Marked.** `process_list` and `process_get` show it with `command: true`; other processes
  have `command: false`. A restore from memory (a resume, a fork, a `warmFrom` slot) keeps the
  source's marks, so the mark is on the command the sandbox was started with. Processes parked
  by an older version carry no mark: on their first restore, the one whose program and
  arguments equal the agent's `command` is marked.
- **Checked at create.** A command with an empty program, or longer than a command may be, is
  refused.
- **Fresh starts only.** It starts each time the agent boots fresh: when created, after a crash,
  on a resume or rollback without memory, and on Light, which suspends without memory. A resume,
  fork or warm slot from memory keeps the one it had, so it never runs twice.
- **Once.** It is not restarted when it exits; its exit code and output stay in the list. A
  command that can't start leaves the agent running, with a `command_failed` event saying why.
- **Changes.** A change to `command` applies at the next fresh start.

### Run Python like a notebook

`interpreter_run` keeps a Python session per `context_id`. Each call is a cell:

```sh
basera python demo -c 'import pandas as pd; df = pd.DataFrame({"a": [1, 2]}); df'
```

| Input | Meaning |
|---|---|
| `code` | The cell |
| `context_id` | The session; defaults to `default` |
| `timeout_ms` | Interrupt the cell after this long (default and most: 300000). The session keeps its variables; if the cell doesn't stop 5 s later the session is killed and its `generation` changes |
| `envs` | `{NAME: value}` for this cell and the processes it starts, at most 64; the journal records the names only |

The answer has `stdout` and `stderr` (from the cell and anything it runs, such as
`os.system`), `results`, `error` (`name`, `value`, `traceback` lines), `end_reason`
(`completed`, `error` or `timeout`), `generation`, `execution_count` and `truncated` (output past
1 MiB is dropped). Each result is `{"data": {mime: value}, "main": bool}`: `main` is the cell's
last expression; other results come from `display()` and from matplotlib figures, which arrive as
`image/png` in base64. `text/plain` is always there.

To see output while a cell runs, `POST interpreter/run` takes the same body and answers NDJSON:

| Line | Meaning |
|---|---|
| `{"stream": "stdout"\|"stderr", "text": T}` | Output, as it happens |
| `{"result": {mime: value}, "main": bool}` | A value the cell showed |
| `{"error": {"name", "value", "traceback"}}` | The exception the cell raised |
| `{"keepalive": true}` | After 30 s with nothing to send, so proxies keep the stream open |
| `{"end": REASON, "generation", "execution_count", "truncated"}` | The last line; or `{"error": {"code", "message"}}` if the call itself failed |

The tool waits for a context that is running another cell; the streamed call doesn't, and
answers `{"error": {"code": "context_busy"}}` at once. Contexts of one agent run side by side.

**Contexts.** A context is made on its first cell, in `/workspace`, or ahead of time with its own
directory. An agent has at most 16; one more is `429 too_many_contexts`.

```sh
curl -s --unix-socket $S -X POST $A/demo/interpreters -d '{"context_id": "nb", "cwd": "notebooks"}'
curl -s --unix-socket $S $A/demo/interpreters
# {"items":[{"context_id":"nb","busy":false,"cwd":"/workspace/notebooks","memory_bytes":null,"generation":"1764950400000.0"}]}
curl -s --unix-socket $S -X POST $A/demo/interpreters/nb/restart   # a fresh session, same directory
curl -s --unix-socket $S -X DELETE $A/demo/interpreters/nb         # gone; `default` is restarted instead
```

`memory_bytes` is the session's resident memory after its last cell. `generation` changes
whenever a session loses its variables: a restart, a kill after a timeout, or the agent
restarting. It stays the same across a suspend and resume, which keep the session (gVisor).
Creating, restarting and deleting are journalled as `interpreter_created`,
`interpreter_restarted` and `interpreter_deleted`.

### Upload and download files

For small text files the file tools are simplest: `basera cp app.py demo:app.py`, or the
`fs_write` and `fs_read` tools. For large or binary files, and transfers you may need to resume,
use `files/raw`, which moves the bytes as a plain HTTP body. Paths are relative to the agent's
`/workspace`, and nothing can leave it. Files and directories a write creates belong to the
workspace's owner, with modes 0644 and 0755; ones that exist keep their owner and mode, so an
agent's repository stays its own.

On a running gVisor agent, writes, uploads, moves and removals are made inside the sandbox, as
the user the agent runs as, so file watchers there see them: Vite and webpack reload, `nodemon`,
`uvicorn --reload`, `jest --watch` and `tsc -w` pick up an edit made through the API. A path the
sandbox mounts read-only refuses the write as it would refuse a command. Reads, and every call on
Light, go straight to the workspace on the host. A change that makes no progress for 30 s
(something in the agent stopped it) fails with `504 deadline_exceeded`, and a suspend waits up to
5 s for one in flight before it cuts it, keeping what arrived.

```sh
# Upload: the body becomes the file. Parent directories are created.
curl -s --unix-socket $S -T model.bin "$A/demo/files/raw?path=models/model.bin"
# {"path":"models/model.bin","size":734003200}

# Download
curl -s --unix-socket $S -o model.bin "$A/demo/files/raw?path=models/model.bin"
```

**Resuming a download.** Downloads honour the HTTP `Range` header, so curl's `-C -` continues an
interrupted download from where the local copy ends:

```sh
curl -s --unix-socket $S -C - -o model.bin "$A/demo/files/raw?path=models/model.bin"
```

If the file may have changed in between, compare its `Last-Modified` (from `curl -I`) with the
one you saw when you started.

**Resuming an upload.** Send the file in pieces, each with a `Content-Range: bytes START-END/TOTAL`
header (END is the last byte of the piece, counting from 0). After an interruption, ask how much
arrived with a `HEAD` request and send the rest:

```sh
f=model.bin; total=$(wc -c < $f)
u="$A/demo/files/raw?path=models/model.bin"
# First piece: 64 MiB. A piece that starts at 0 replaces any older file at the path.
head -c 67108864 $f | curl -s --unix-socket $S -X PUT --data-binary @- \
  -H "Content-Range: bytes 0-67108863/$total" "$u"
# ...the connection drops somewhere later. How much arrived?
have=$(curl -sI --unix-socket $S "$u" | awk 'tolower($1) == "content-length:" {print $2 + 0}')
# Send everything from there.
tail -c +$((have + 1)) $f | curl -s --unix-socket $S -X PUT --data-binary @- \
  -H "Content-Range: bytes $have-$((total - 1))/$total" "$u"
```

The rules, so nothing is ever silently corrupted:

- A piece may not start past the end of what has arrived (`409 offset_mismatch`), and resuming a
  file that doesn't exist is `404`.
- A body shorter or longer than its range is refused with `400`. Whatever bytes did arrive are
  kept, so `HEAD` tells you where to continue.
- The piece that ends at TOTAL also cuts off anything an older, longer file left beyond it.
- Until the last piece arrives, the partial file is visible to programs in the agent at its
  path. If that matters, upload to a temporary name and rename it with the `fs_move` tool.
- One request carries at most 4 GiB. Bigger files go up in pieces.

### Watch files for changes

`files/watch` streams what changes under a directory of the workspace, one JSON line per change,
so a client can mirror the agent's files or react to a build's output without polling:

```sh
curl -sN --unix-socket $S -X POST "$A/demo/files/watch" -d '{"path": "src", "recursive": true}'
# {"type":"create","path":"src/app.py","is_dir":false}
# {"type":"write","path":"src/app.py","is_dir":false}
# {"type":"rename","path":"src/app.py","is_dir":false}
# {"type":"create","path":"src/main.py","is_dir":false}
# ...
# {"type":"end","reason":"timeout"}
```

A watch sees every change, whoever makes it: the agent's programs, the file tools and
`files/raw`. On gVisor it runs inside the sandbox as the agent's user, where the API's changes are
made too; on Light the daemon watches the workspace on the host's kernel, which the agent shares.
A rename is the old name going (`rename`) and the new one arriving (`create`). Repeated writes to
a file come as one while the first waits to be sent. With `recursive`, directories made later are
watched as they appear, and what was put in one before its watch began is reported as created.
Symlinks are never followed: a link is a name, and a watch whose path leads out of `/workspace`
is refused.

The stream ends with `{"type": "end", "reason"}`: `timeout` (the call's `timeout_ms`, at most an
hour by default), `suspended` (also when a snapshot with memory checkpoints a running agent),
`stopped` (deleted, its sandbox died, or the watched directory itself was removed or moved away,
which comes as a `remove` of it first), or `overflow`, when changes were lost: the client fell
behind, the tree has over 8192 directories or is more than 256 deep, or a path is longer than
4096 bytes. Rescan and watch again. A watch doesn't keep its agent awake, and a call on a
suspended agent wakes it, as any call does. An agent has at most 32 open at once, and a Light
host 64 across its agents, since each is an inotify instance of the daemon's user.

### Suspend, resume and idle agents

- An exec in progress counts as activity, so an idle timer doesn't freeze or suspend the agent
  under it. A terminal counts only while bytes move through it; typing into one whose agent froze
  thaws it. A followed log does not count.
- An agent frozen or suspended because it was idle wakes up on any of these calls, as it does on
  a tool call.
- An agent its owner suspended (`spec.state: Suspended`) or froze (`spec.state: Frozen`)
  refuses them with `409 agent_suspended` until it is set back to `Running`. A frozen agent keeps
  its memory and thaws at once; after `suspendAfter`, or sooner when a start on its node needs
  the room, it is suspended.
- Freezing ends the agent's open attaches and tunnels with `agent frozen by its owner`. If a call
  is still running, the agent is suspended instead, so the call ends as it would on a suspend.
- Frozen is best effort. A start that needs room suspends the node's longest-frozen agent, of any
  tenant, whether its owner froze it or it froze when idle, and waits for that agent's memory
  checkpoint, which takes longer the more memory it holds.
- A call cut short because its agent was suspended answers `409 agent_suspended`; one cut short
  because the agent was deleted answers `404 not_found`.
- On gVisor, which keeps memory, a background process lives on through a suspend and a named
  snapshot: after the agent wakes it has the same `process_id`, its log continues from the same
  cursor (the last 256 KiB are kept), and `process_kill` still reaches it. A fork from a snapshot
  starts with those processes too. On Light, suspending stops the agent's programs and background
  processes end as `killed`. Either way an exec still running ends, and so does a terminal, which
  can't be reattached afterwards.
- A suspend, a delete or a named snapshot of a running agent ends its pipe attaches and port
  tunnels first: a pipe attach's program is killed (`{"type": "exit", "signal": "KILL"}`) and
  both close with code 1001 and the reason (`agent suspended`, `agent deleted`, `agent
  checkpointed for a snapshot`). Their connections lead out of the sandbox, which no checkpoint
  can keep. The client reconnects; the call wakes the agent again.
- Files stay, including a partly uploaded one, so an upload can be resumed after the agent
  wakes.

On gVisor:

```mermaid
flowchart LR
    RU["Running<br/>execs · terminals<br/>background processes"]:::dp -->|"idle, or<br/>spec.state Suspended"| CK["checkpoint<br/>memory and processes"]:::cp
    CK -.->|"end"| X["execs · terminals"]:::store
    CK --> ST[("files · checkpoint<br/>each process with<br/>its last 256 KiB of log")]:::store
    ST -->|"next call, or<br/>spec.state Running"| RS["restore"]:::cp
    ST -->|"fork of a snapshot<br/>set Running: starts at once"| FK["the fork"]:::cp
    RS --> RA["re-attach processes<br/>same process_id and cursor"]:::star
    FK --> RA
    RA --> RU

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

The phases an agent goes through, and when, are in
[ARCHITECTURE.md](ARCHITECTURE.md#5-agent-lifecycle).

### Through a cluster router

In cluster mode the same paths work at a router's address, with a token. The router finds the
chunk (the pod) that holds the agent, wakes the agent if it is asleep, and passes the request on.
Streams pass through as they are written, `Range` and `Content-Range` pass through unchanged,
bodies keep their `Content-Length` both ways, and a terminal's, pipe attach's or port tunnel's
WebSocket is connected straight through to the chunk. A router that stops closes the ones still
open when its drain time is up. A body over 1 MiB on any call but `files/raw` and a port is refused by the
router with `413 too_large` before it is sent on.

While a chunk restarts (an upgrade, a rescheduled pod), its agents' calls wait for it, up to
`cluster.router.chunkRetry` (30 s), instead of failing; only a call nothing of which reached the
chunk is sent again. Reading the agent itself doesn't wait: it answers from the cluster's record,
marked with a `ChunkReachable` condition ([REFERENCE](REFERENCE.md#router-flags)).

Listing agents asks each chunk that holds running ones how they are. An agent whose sandbox exited
lists as `Failed`, with the chunk's message in `status.reason` and `status.message`, until it
restarts (on its next call, under the default `OnDemand` restart policy). A chunk that doesn't
answer within 2 s leaves its agents as the cluster recorded them.

If an agent has just moved to another chunk, a terminal can fail once while the router updates
its route: the router can't replay a WebSocket upgrade the way it retries other calls.
Reconnecting works. Terminal sessions live on the chunk, so reattaching through any router
reaches the same session.

### Protocol reference

All routes are under `/apis/basera.dev/v1alpha1/agents/{name}/` and need the same
authentication as the rest of the API: none on the local socket, `Authorization: Bearer TOKEN`
over TCP. A gateway listener (EXTENDING, "Behind a gateway") serves only tool calls, not these.

An error that happens before a stream starts is an ordinary JSON answer with an HTTP status:
`{"code": "...", "message": "...", "details": [...]}`. Branch on `code`. Codes used here:

| Status | `code` | When |
|---|---|---|
| 400 | `invalid_request` | The body is not JSON, or a header is malformed |
| 400 | `io_error` | The file operation failed in the workspace; the message says why |
| 403 | `outside_workspace`, `policy_denied` | The path (or a symlink on it) leads out of `/workspace`, or the agent's policy forbids it |
| 404 | `not_found` | No such agent, process or file, or the agent was deleted while the call ran |
| 409 | `agent_suspended`, `agent_failed` | The agent is suspended by its owner (or was suspended while the call ran), or its sandbox died and won't restart |
| 503 | `agent_lost` | Cluster: the agent's chunk can't be reached; retry later ([REFERENCE](REFERENCE.md#when-a-chunk-is-lost)) |
| 409 | `display_not_enabled` | A display call on an agent without `spec.display` |
| 409 | `offset_mismatch` | An upload piece starts past what has arrived |
| 409 | `conflict` | An interpreter context of that name exists |
| 413 | `too_large` | A request body over 1 MiB (`files/raw` and ports stream instead), or a raw file upload over 4 GiB |
| 416 | `range_not_satisfiable` | A download range starts past the end of the file |
| 422 | `validation_failed` | An unknown or mistyped field, a path that is not a regular file, `stdin` over 512 KiB, or program, args and env over 192 KiB |
| 429 | `too_many_contexts` | The agent has 16 interpreter contexts |
| 429 | `too_many_watches` | The agent has as many open watches as it may (32 by default), or a Light host has (64) |
| 429 | `too_many_streams` | The agent has `agents.max_streams` (64) pipe attaches and port tunnels open |
| 422 | `invalid_action` | A display action that doesn't parse or breaks a limit; `index` names it |
| 502 | `port_closed` | A port tunnel: nothing listens on the port in the agent |
| 502 | `display_error` | The display answered with something that isn't a valid reply, or an X error |
| 503 | `display_not_ready` | The display is starting or restarting X; retry |
| 500 | `sandbox_error` | The sandbox stopped under the call; the message ends `out of memory (OOMKilled)` when memory was why |
| 501 | `unsupported` | The agent's runtime has no terminals, pipe attach, port tunnels or displays |
| 504 | `deadline_exceeded` | A file change on a gVisor agent made no progress for 30 s |
| 504 | `display_timeout` | Display actions ran past 30 s; `results` holds those that ran |

#### `POST exec`

Request body:

| Field | Type | Meaning |
|---|---|---|
| `program` | string, required | The program to run, found on `PATH` |
| `args` | array of strings | Its arguments |
| `env` | array of `"KEY=VALUE"` | Added to the agent's environment. With that environment, `program` and `args`, at most 192 KiB; pass more as `stdin` or a file |
| `cwd` | string | Working directory, relative to `/workspace` |
| `stdin` | string | Fed to the program's input, which is then closed; at most 512 KiB |
| `timeout_ms` | integer | Kill it after this long; default 300000 (5 minutes) |
| `detach` | boolean | Keep running if the client disconnects; default false |

Answer: `200`, `Content-Type: application/x-ndjson`, one event per line:

| Event | Meaning |
|---|---|
| `{"stdout": BASE64}`, `{"stderr": BASE64}` | Output, in the order it was written |
| `{"exit": CODE}` | The last line: the program ended with CODE, with `"oom_killed": true` when its sandbox killed it for memory |
| `{"error": {"code", "message"}}` | The last line: it could not run to the end. `exec_failed` (not found or not executable), `deadline_exceeded` (`timeout_ms` passed), `policy_denied`, `validation_failed` (`stdin` or the command over its limit), `agent_suspended` or `not_found` (the agent was suspended or deleted while it ran), `sandbox_error` (the sandbox stopped, out of memory for one), `unsupported` (no exec on this runtime) |

#### `POST files/watch`

Request body:

| Field | Type | Meaning |
|---|---|---|
| `path` | string | The directory to watch, relative to `/workspace` (or absolute under it); the workspace when absent |
| `recursive` | boolean | Watch everything under it, directories made later included; default false |
| `timeout_ms` | integer | End after this long; 0 or absent is the daemon's longest (`[agents] watch_timeout`, 1 h), which also caps it |

Errors before the stream starts: `404 not_found` (no such path), `400 invalid_request` (not a
directory), `400 outside_workspace` (the path, or a symlink on it, leads out of `/workspace`),
`403 policy_denied`, `429 too_many_watches`.

Answer: `200`, `Content-Type: application/x-ndjson`, one event per line, each as it happens:

| Event | Meaning |
|---|---|
| `{"type": "create" \| "write" \| "remove" \| "rename" \| "chmod", "path": PATH, "is_dir": BOOL}` | PATH, relative to `/workspace`, was made, written, removed, renamed away from (its new name comes as `create`), or had its mode, owner or times changed |
| `{"type": "end", "reason": "timeout" \| "suspended" \| "stopped" \| "overflow"}` | The last line. `overflow`: changes were lost, so rescan. `stopped` after a `remove` of the watched directory: it went |

A client that disconnects ends the watch.

#### `GET attach`

A WebSocket upgrade (`101 Switching Protocols`). Query parameters, all optional:

| Parameter | Meaning |
|---|---|
| `command` | The program; when absent, `/bin/bash` or `/usr/bin/bash` if the image has one, else `/bin/sh` |
| `arg` | An argument; repeat it for several (`arg=-c&arg=echo%20hi`) |
| `env` | `KEY=VALUE` added to the environment; may repeat |
| `cwd` | Working directory, relative to `/workspace` |
| `cols`, `rows` | Initial size; default 80 × 24, each kept between 1 and 1000 |
| `session` | Reattach to this session instead of starting a program; an unknown one answers 404 before the upgrade |
| `persistent` | `true` keeps a session without a client for 30 minutes instead of 5 |

The variable `TERM=xterm-256color` is set unless `env` sets another.

Frames:

| Direction | Frame | Meaning |
|---|---|---|
| server → client | text `{"type": "session", "id": ID}` | Always first: the id to reattach with |
| server → client | binary | Terminal output |
| server → client | text `{"type": "exit", "code": CODE}` | The program ended; the server then closes |
| server → client | text `{"error": {"code", "message"}}` | It could not start (`not_found` for a missing program); the server then closes |
| client → server | binary | Keystrokes, as bytes |
| client → server | text `{"type": "resize", "cols": C, "rows": R}` | The window changed size |
| client → server | text `{"type": "signal", "name": "INT"\|"TERM"\|"KILL"\|"HUP"\|"QUIT"}` | `INT` and `QUIT` are typed as Ctrl-C and Ctrl-\\, so they reach the command in the foreground; `TERM`, `KILL` and `HUP` go to the program's process group |
| client → server | text `{"type": "input", "data": TEXT}` | Keystrokes as text, for clients that can't send binary frames |

After the client disconnects, the session waits 5 minutes for a reattach (30 with
`persistent=true`), then hangs up the terminal. A reattach replays the last 256 KiB of output
first, and closes any client still attached: the session has one client, the latest. If the
program ended while no client was attached, a reattach within 5 minutes gets the replay and then
the `exit` frame.

#### `GET attach?pty=false`

Pipe mode of the same WebSocket: the program's standard streams as bytes, no terminal. The
program is started before the upgrade, so a missing one is `404 not_found`, a refused one `403
policy_denied`, and a bad query `400 invalid_request`, as plain answers.

| Parameter | Meaning |
|---|---|
| `pty` | `false` |
| `command` | The program, required |
| `arg` | An argument; may repeat |
| `env` | `KEY=VALUE` added to the agent's environment; may repeat |
| `cwd` | Working directory, relative to `/workspace` |

`cols`, `rows`, `session` and `persistent` are refused: there is no terminal and no session. The
program runs as `exec` runs it: the same user, environment and policy.

| Direction | Frame | Meaning |
|---|---|---|
| client → server | binary | Bytes for the program's stdin |
| client → server | text `{"type": "eof"}` | End of input: the program reads end of file |
| client → server | text `{"type": "signal", "name": "INT"\|"TERM"\|"KILL"\|"HUP"\|"QUIT"}` | Sent to the program's process group; other names are ignored |
| server → client | binary, first byte 1 or 2 | Output: the rest of the frame is what the program wrote to stdout (1) or stderr (2) |
| server → client | text `{"type": "exit", "code": CODE}` or `{"type": "exit", "signal": NAME}` | The last frame: how it ended (`NAME` like `KILL`); then a normal close |

Messages may be up to 64 KiB; a bigger one ends the stream. A client must keep reading while it
writes: the server stops taking input while the program doesn't read it, and stops reading the
program while the client doesn't read. A client that disconnects kills the program. A suspend,
delete or snapshot kills it too and closes with 1001 and the reason, within about a second even
for a client that stopped reading.

#### `GET ports/{port}/connect`

A WebSocket carrying one TCP connection to `127.0.0.1:{port}` inside the agent (`::1` when
nothing answers there). The port needn't be in `spec.ports`.

| Direction | Frame | Meaning |
|---|---|---|
| both | binary | The connection's bytes, nothing else |
| client → server | text `{"type": "eof"}` | No more bytes from the client: the connection's write half is shut, so the server inside reads end of file and may still answer |
| server → client | text `{"type": "eof"}` | No more bytes from the server inside: it closed its side; the client may still send |
| server → client | close 1000 | Both sides have sent `eof`, and everything the client sent reached the agent's side |
| server → client | close 1011 with a reason | The connection broke, or the agent's side took no more of what the client sent |
| server → client | close 1001 with a reason | The agent is being suspended, deleted or snapshotted |

A WebSocket close from either side ends both directions at once.

`502 port_closed` before the upgrade when nothing listens. Messages may be up to 64 KiB; a
bigger one ends the tunnel.

#### `GET display`

`{"enabled", "ready", "width", "height", "restarts", "error"?, "protocol", "features"?}`. An agent
without a display answers `enabled: false`. `features` lists `a11y` and `ocr` when its bundle
carries them. `restarts` counts how often X was restarted since the display
started.

#### `GET display/screenshot`

The image itself, as `image/png` (the default) or `image/jpeg`. Query:

| Option | Meaning |
|---|---|
| `format=png\|jpeg`, `quality=1..100` | The encoding; `quality` applies to JPEG |
| `scale_to=xga\|wxga\|N` | Fit inside 1024×768, 1280×800 or a longest edge of N pixels (64–3840), never enlarging; `Basera-Display-Scale` says by how much |
| `region=x,y,width,height` | Only that rectangle, in display pixels; one outside the display is `422 out_of_bounds` |
| `if_changed_since=TOKEN` | Or `If-None-Match`: `304` when the screen is still the one the token names; a change no larger than 4x64 pixels, a blinking caret, doesn't count. Otherwise the image, with `Basera-Display-Changed: x,y,width,height` in its pixels |
| `crop=changed` | With a token: only the area that changed |

An image that isn't the whole screen carries `Basera-Display-Region: x,y,width,height`, the area
of the display it shows, in display pixels.

Every image has an `ETag`, its token: 16 URL-safe characters (`A-Z`, `a-z`, `0-9`, `-`, `_`).
A token from an earlier controller or another agent gets the whole screen.

#### `GET display/windows`

`{"windows": [{"id", "title", "x", "y", "width", "height", "focused"}, ...]}`, top of the stack
first. Titles are set by the agent's programs.

#### `POST display/actions`

Request body: `{"actions": [...], "scale_to"?, "coordinate_space"?}`, run in order, stopping at
the first that fails. Answer: `{"results": [{"x", "y", ...}, ...], "failed_at"?, "error"?:
{"code", "message"}, "image"?}`. `image` is the last screenshot's.

| `type` | Fields | Does |
|---|---|---|
| `move` | `x, y` | Moves the pointer |
| `click` | `x?, y?, button?` (`left`, `middle`, `right`), `count?` (1–3) | Moves if given, then clicks and focuses the window under the pointer |
| `mouse_down`, `mouse_up` | `button?` | Holds or releases a button |
| `drag` | `path: [[x, y], ...]` (2–64 points), `button?` | Presses at the first point and releases at the last |
| `scroll` | `x?, y?, dx, dy` | Wheel steps; positive `dy` scrolls down, positive `dx` right |
| `type` | `text` | Types the text |
| `key` | `keys`, like `ctrl+shift+t` or `Return` | Presses the chord, then releases it in reverse |
| `key_down`, `key_up` | `keys` | Holds a chord's keys, or releases them; held keys are released when the call ends |
| `wait` | `ms` | Sleeps |
| `wait_stable` | `quiet_ms?` (300), `timeout_ms?` (3000) | Waits until the screen hasn't changed for `quiet_ms`: `stable` and `waited_ms` in its result. A change no larger than 4x64 pixels, a blinking caret, doesn't count |
| `cursor` | | Reports the pointer |
| `windows` | | The top-level windows, in its result's `windows` |
| `screenshot` | `format?, quality?` | The image, base64, in its result's `image` |
| `click` | `mark` | Clicks the centre of a mark from the last `display/marks`; `409 no_marks` before one |
| `a11y_invoke` | `node`, `action?` | Runs a node's action, its first by default: presses a button, follows a link |
| `a11y_focus` | `node` | Gives a node keyboard focus |

Coordinates are display pixels, or with `"coordinate_space": "scaled"` the pixels of screenshots
scaled by `scale_to`; a point outside them is `422 out_of_bounds` with its `index`.
`key_down`, `key_up`, `wait_stable`, `windows` and a screenshot before the last action need a
display started by 0.7.0 or later; an older one answers `409 display_outdated`. A list that breaks a limit is `422 invalid_action` with the
action's `index`, before anything runs. Past the call's 30 s deadline the answer is `504
display_timeout` with `results` and `failed_at`; no input lands after it.

#### `devtools/{path}`

Any method, WebSocket upgrades included, relayed to `path` on `agents.devtools_port` (9222) on
the agent's loopback with `Host: localhost:9222`. `403 origin_refused` for a request with an
`Origin`, and `409 human_in_control` while a person holds the display. In `/json` answers, `webSocketDebuggerUrl` points back at `devtools/` as the caller
reached it, and `devtoolsFrontendUrl` is dropped.

#### `GET display/a11y`

`{"nodes": [{"id", "depth", "role", "name"?, "description"?, "states"?, "rect"?, "actions"?,
"app"?}, ...], "truncated"?, "walked", "ms"}`, in tree order. Query: `role` (any case),
`name` (contained, any case), `interactive`, `visible` and `max` (1–2000). `rect` is in display
pixels and unset off screen. A display without the bus answers `409
display_feature_unavailable`.

#### `GET display/text`

`{"matches": [{"text", "rect", "confidence", "line"?}, ...], "cpu_ms", "ms"}`. Without `find`,
each word, with `line` shared by the words of one line; with `find=TEXT`, each place the text
is, on one line. `region=x,y,width,height` reads only that rectangle. `429
ocr_budget_exceeded` past the agent's OCR budget.

#### `GET display/marks`

A screenshot as JSON, `{"format", "width", "height", "data", "token", "scale"?, "region"?,
"marks": [{"id", "rect", "source" (`a11y` or `ocr`), "role"?, "label", "node"?}, ...]}`, with
each mark drawn on the image. `rect` is in the image's pixels. Query: `from=all|a11y|ocr` and the screenshot's
`format`, `quality`, `scale_to` and `region`. With `from=all`, a source the display lacks is
skipped.

#### `GET display/vnc`

A WebSocket of RFB 3.8 bytes in binary frames, to the display's VNC server on the agent's
loopback. It answers the `binary` subprotocol noVNC asks for. `409 display_not_enabled` or `503
display_not_ready` before the upgrade, and `429 too_many_views` past `agents.display_views`.
Otherwise it behaves as a [port tunnel](#get-portsportconnect), except that the daemon reads what
the viewer sends: key and pointer events reach the display unless the agent holds it, clipboard
text and desktop resizes never do, and a message no RFB client sends closes the view with `1003`.
After `agents.display_view_idle` without input it closes with `4000`.

#### `GET`, `POST display/control`

`GET` answers `{"holder", "by"?, "since"?, "message"?, "until"?, "link"?, "end"?}`. `POST
{"holder": "agent" | "shared" | "human", "message"?, "timeout_s"?}` gives the display to the
holder: `timeout_s` (10 to 86400, 1800 by default) is only for `human`, and `message` is at most
500 characters. A handoff to `human` answers `link` while it is open, and `end` (`done`,
`cancelled` or `timeout`) once the agent holds the display again. While `human` holds it,
display calls with input actions answer `409 human_in_control`.

#### `GET display/control/wait`

`?timeout_s=N` (1 to 300, 300 by default) answers the control as soon as the holder isn't
`human`, or as it is after `N` seconds. It doesn't start, wake or keep awake the agent.

#### `/handoffs/{tenant}/{agent}/{secret}`

A handoff's link, outside `/apis`, with no API token. `GET` is the page; `GET .../info` answers
`{"agent", "holder", "message"?, "until"?}`; `GET .../vnc` is the page's live view, with input,
for one person at a time (`409 handoff_in_use`); `POST .../done` hands the display back. A
wrong secret, or a handoff that ended, is `404 handoff_over`, and a suspended agent wakes only
for the right secret.

#### `GET recording`

The display steps of an agent with `spec.recording`, oldest first:
`{"items": [{"seq", "principal", "at", "duration_ms", "via", "actions", "typed_chars",
"key_presses", "ok", "failed_at"?, "error"?, "before"?, "after"?}, ...], "continue"?}`. `via` is
`api` or `tool`; `before` and `after` are `{"id", "at", "width", "height"}`. Query: `after` (a
`continue`), `limit` (1–1000, 100 by default), `uid` for a deleted agent. Steps whose frames
expired are left out. Reading a recording never starts the agent.

#### `GET recording/frames/{id}`

One frame, `image/jpeg`. `404` once it expired; `400` for an id that isn't one.

#### `GET recording/export`

A tar of `steps.jsonl` (the steps, one per line) and `frames/<id>.jpg`, streamed.

#### `POST processes/logs`

Request body: `{"process_id": ID, "follow": BOOL, "since": CURSOR}`. Only `process_id` is
required; `since` is 0 (everything still kept) by default.

Answer: NDJSON. `{"stdout": BASE64}` and `{"stderr": BASE64}` lines, possibly a
`{"dropped": true}` line first, and a last line `{"cursor": N, "state": STATE, "exit": CODE}`.
STATE is `running`, `exited`, `killed` or `failed`; `exit` is present once the process has
ended. Without `follow`, the answer ends at the output there is now. With it, it ends when the
process does.

#### `GET`, `HEAD`, `PUT files/raw?path=PATH`

`path` is relative to `/workspace` (or absolute under it). An optional `cwd` makes a relative
`path` relative to that directory instead.

| Request | Answer |
|---|---|
| `GET` | `200` with the bytes, `Content-Length`, `Last-Modified`, `Accept-Ranges: bytes` |
| `GET` with `Range: bytes=A-B`, `bytes=A-` or `bytes=-N` | `206` with that span and `Content-Range: bytes A-B/SIZE`; `416` with `Content-Range: bytes */SIZE` if it starts past the end. Several ranges, or a malformed header, get the whole file |
| `HEAD` | `200` with `Content-Length` (the size), `Last-Modified`, no body |
| `PUT` | The body replaces the file; `200 {"path", "size"}` |
| `PUT` with `Content-Range: bytes START-END/TOTAL` (TOTAL may be `*`) | The body is written at START; `200 {"path", "size"}` with the size now on disk. Errors as listed under [uploads](#upload-and-download-files) |

#### Limits

| Limit | Value |
|---|---|
| A request body, except `files/raw` and ports | 1 MiB |
| `stdin` of an exec or `process_start` | 512 KiB |
| Program, args and env of one command, the agent's own environment included | 192 KiB |
| Default exec timeout | 300000 ms |
| Output kept per background process | 4 MiB |
| Terminal output replayed on reattach | 256 KiB |
| Terminal reattach window | 5 min, 30 min with `persistent=true` |
| Pipe attaches and port tunnels open on one agent | 64 (`agents.max_streams`) |
| One WebSocket message of a pipe attach or port tunnel | 64 KiB |
| One `files/raw` request body | 4 GiB |
| Open watches per agent | 32 (`[agents] max_watches`) |
| A watch's longest life | 1 h (`[agents] watch_timeout`) |
| Directories one recursive watch follows | 8192, at most 256 deep (`[agents] watch_max_depth`) |
| Open watches on a Light host, across agents | 64 (`[light] max_watches`) |
| Display actions per call | 64 |
| Typed text per display call | 16 KiB |
| `wait` per display call | 10 s in total |
| A display call | 30 s |
| A screenshot | 8 MiB |
| Display size | 320×200 to 3840×2160, default 1280×720 |
| Agent memory with a display | at least 512 MiB |

### Protocol adapters

A platform that already has its own sandbox SDK, REST API or terminal protocol can keep it. It
runs an **adapter**: a small service, beside its gateway or at its edge, that speaks that
protocol to its users and calls Basera underneath. Basera does not copy any one platform's API
into its core. The adapter owns its protocol and its users; Basera owns isolation, policy and the
journal.

```mermaid
flowchart LR
    SDK["your SDK / CLI / web terminal"]:::cp -->|your protocol, your auth| AD["adapter"]:::star
    AD -->|"Basera token<br/>tools · exec · attach · files/raw · logs"| B["Basera API<br/>(daemon or router)"]:::cp

    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

A typical sandbox SDK maps onto Basera like this:

| SDK call | Basera |
|---|---|
| run a command, streaming its output | `POST exec` with `{"program": "sh", "args": ["-c", CMD]}`, and its input as `stdin`; translate the NDJSON lines |
| run a command in the background, then read its output | the `process_start` tool, then `POST processes/logs` with `follow` |
| kill a background command | the `process_kill` tool |
| read or write a small text file | the `fs_read` / `fs_write` tools |
| upload or download a large file, resumably | `PUT` / `GET files/raw` with `Content-Range` / `Range`, and `HEAD` for the resume point |
| list, stat, check, remove, rename files | `fs_list`, `fs_stat`, `fs_exists`, `fs_remove`, `fs_move` |
| make a directory | `exec` with `mkdir -p`, or write a file inside it |
| run code in a persistent interpreter | the `interpreter_run` tool with a `context_id` |
| a terminal | `GET attach`; pass the terminal frames through |
| create, pause, resume, delete a sandbox | `PUT` the Agent, set `spec.state`, `DELETE` it. An agent created with `state: Running` starts at once, and one you suspended or froze, or a fork, resumes at once when you set it to `Running`; otherwise its first call starts it. `state: Frozen` pauses it with its memory kept, for a resume in milliseconds |
| watch a directory for changes | poll `fs_list`, or run a watcher with `process_start` and follow its logs |

**Authentication is two separate steps.** Users sign in to the adapter however the platform
already works: its API keys, OIDC, a session. The adapter checks that the user may use that
sandbox and maps the user's sandbox id to an agent name. It then calls Basera with its own token,
created with `basera token create` for the platform's tenant (or accepted by a cluster
authenticator plugin, EXTENDING section 8). Basera never sees the platform's users, and a
request can only reach agents in the adapter's tenant. Keep the adapter's token out of answers
and logs, and check every id before it becomes part of a Basera URL.

[`examples/protocol-adapter/adapter.py`](../examples/protocol-adapter/adapter.py) is a working
adapter in about 160 lines of standard-library Python. It serves its own small REST API: file
upload and download (with ranges passed through, so they resume), a file listing built on
`fs_list`, and a streaming command endpoint that turns Basera's base64 NDJSON into plain text
lines.

```sh
ADAPTER_KEY=secret python3 examples/protocol-adapter/adapter.py &      # 127.0.0.1:8088
H='Authorization: Bearer secret'; U=http://127.0.0.1:8088/sandboxes/demo
curl -s -H "$H" -X PUT --data-binary 'a,b' "$U/files?path=data.csv"
curl -s -H "$H" "$U/files/list?path=."
curl -sN -H "$H" "$U/commands" -d '{"cmd": "cat data.csv"}'
# {"stdout": "a,b"}
# {"exit_code": 0}
```

## Extend Basera

Every part of Basera you might want to change has a working default and a runnable example to
copy: identity, admission, placement, scaling, lifecycle events, snapshot storage, runtimes,
custom kinds, tools and clients. The [extension catalogue](EXTENDING.md#extension-points) lists
them all, with how to plug in your own and a link to each example.

## Share a port from an agent

An agent can run a server: a web app it is building, a notebook, a docs preview. Sharing a port
lets people and programs outside reach that server, while the agent's sandbox keeps its network
closed. Basera carries each request into the agent itself.

Two ways in:

- **By slug.** A slug is a short name, like `docs`, that becomes a host name:
  `https://docs.preview.example.com`. This needs a *preview domain*, set by whoever runs Basera
  (see [Fronting it with DNS and TLS](#fronting-it-with-dns-and-tls)).
- **By API path.** `/apis/basera.dev/v1alpha1/agents/AGENT/ports/PORT/proxy/...` always works,
  with no domain, and takes the same token as the rest of the API.

The examples talk to a daemon started with `basera up` and the preview domain `preview.localhost`
(`BASERA_PREVIEW__DOMAIN=preview.localhost basera up`). curl names the host itself, so nothing has
to resolve. They are the commands `scripts/e2e.sh` runs.

```sh
S=~/.basera/run/basera.sock
A=http://basera/apis/basera.dev/v1alpha1/agents
```

### Share a port

Start a server in the agent. It only has to listen on `127.0.0.1` inside the agent, or on `::1`
alone, as Node and dev servers bound to `localhost` often do:

```sh
basera start demo -- python3 -m http.server 8000 --bind 127.0.0.1
```

Then share the port:

```sh
basera ports demo expose 8000 --slug site
# https://site.preview.localhost
basera ports demo
# PORT   SLUG     PUBLIC  URL
# 8000   site     no      https://site.preview.localhost
```

Leave out `--slug` and Basera picks one: the agent's name, the port and a short hash, like
`demo-8000-k3x9a2`. `basera ports demo rm 8000` stops sharing it and frees the slug.

A shared port is part of the agent's spec, so `basera ports` is a shortcut for editing it. You can
write it yourself and apply it like any other change:

```yaml
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: demo}
spec:
  class: default
  ports:
    - {port: 8000, slug: site}
    - {port: 3000, public: true}     # slug filled in on write
```

### Reach it by slug or by path

```sh
curl --unix-socket $S -H 'Host: site.preview.localhost' http://basera/index.html
curl --unix-socket $S $A/demo/ports/8000/proxy/index.html
```

Both reach the same server. The path after `proxy` (here `/index.html`) and the query string are
what the server sees. Remotely, with a token:

```sh
curl -H "Authorization: Bearer $BASERA_TOKEN" https://site.preview.example.com/
curl -H "Authorization: Bearer $BASERA_TOKEN" \
  https://basera.example.com:7878/apis/basera.dev/v1alpha1/agents/demo/ports/8000/proxy/
```

The server sees `Host: localhost:8000`, since development servers often accept only local names,
and the address the caller used in `X-Forwarded-Host`.

### Who can reach it

- **Private (the default).** The caller needs a token of the agent's tenant. A token of another
  tenant gets 404, as if the slug didn't exist.
- **Public.** `basera ports demo expose 3000 --public` (or `public: true`) lets anyone reach the
  port without a token. Use it when the app does its own login.
- **Basera's own credentials never reach the agent.** A Basera token (`Bearer bsr_...`) and
  Basera's internal `X-Basera-*` headers are removed, on public ports too. A public port does get
  the caller's other `Authorization` header, so the app's own tokens work.

### WebSockets

WebSocket connections pass through both ways, unbuffered. With a WebSocket echo server on port
8001 in the agent (the e2e uses [scripts/ws-echo.py](../scripts/ws-echo.py)):

```sh
basera cp scripts/ws-echo.py demo:ws-echo.py
basera start demo -- python3 ws-echo.py serve 8001
basera ports demo expose 8001 --slug live
python3 scripts/ws-echo.py client $S live.preview.localhost /
# echo hi
```

Any WebSocket client works against `wss://live.preview.example.com/`.

### Suspend and wake

- A request to an agent that is asleep (frozen or suspended because it was idle) wakes it, like
  any other call. A request counts as activity until its response ends; an upgraded connection
  (a WebSocket) counts only while bytes move, and a message into a frozen agent thaws it.
- On **gVisor** a suspended agent keeps its memory, so the server is still running when it
  wakes. On **Light** suspending stops the agent's programs: the port answers 502 until you start
  the server again.
- An agent its owner suspended (`spec.state: Suspended`) answers `409 agent_suspended`.

### In a cluster

Routers serve slugs and paths the same way. Slugs are unique across the whole cluster. A request
finds the agent's chunk (the pod holding it), wakes the agent there or on another chunk if its
own is gone, and follows the agent when it moves. Shared ports move with the agent, since they are
part of its spec.

### Fronting it with DNS and TLS

Whoever runs Basera chooses the preview domain:

- A daemon: `[preview] domain = "preview.example.com"` (or `BASERA_PREVIEW__DOMAIN`).
- A cluster: `basera router --preview-domain preview.example.com`, or the Helm value
  `preview.domain`.

Then point a wildcard DNS record, `*.preview.example.com`, at the daemon or the routers, with a
wildcard certificate for it. Basera routes by the `Host` header, so TLS can end at a load balancer
or Ingress in front. The Helm chart can create that Ingress (`preview.ingress.enabled`; see
[INSTALL.md](INSTALL.md#kubernetes)).

A platform that logs its users in itself, in front of Basera, has two ways in:

- **The API path with a scoped token.** The platform checks its user, then calls
  `.../agents/AGENT/ports/PORT/proxy/...` with a Basera token for that tenant.
- **The route feed.** `GET /cluster/v1/routes` (platform admins) streams where every running
  agent is, including each shared port's slug and the chunk path to send it to
  (`"ports": [{"slug", "port", "public", "path"}]`). An edge proxy can then send slug hosts
  straight to the chunk with the headers the route carries, and send anything else (an agent
  that is asleep) to a router. The edge must check users itself for ports that aren't public:
  chunks trust the route's headers.

### Errors and limits

Errors are JSON, `{"code", "message", "details"}`, unless the agent's own server answered.

| Status | `code` | When |
|---|---|---|
| 400 | `invalid_path` | The path climbs with `..` (also as `%2e%2e`), or contains `%2f` or `\` |
| 401 | `unauthenticated` | A private port, and no valid token |
| 404 | `not_found` | No such slug, an agent of another tenant, a port not shared, no such agent |
| 409 | `conflict` | Writing a slug another agent holds |
| 409 | `agent_suspended` | The agent's owner suspended it |
| 422 | `validation_failed` | A bad `spec.ports` entry (see the limits below) |
| 501 | `unsupported` | The agent's runtime can't reach ports |
| 502 | `port_closed` | Nothing listens on the port inside the agent |
| 502 | `bad_gateway` | The server didn't answer HTTP |
| 503 | `chunk_unavailable`, `runtime_unavailable` | The agent can't be reached right now, or is waking elsewhere; retry |
| 504 | `port_timeout` | The agent didn't connect to the port within 5 seconds |

Limits:

- Up to 32 shared ports per agent. Port 3128 is the agent's own proxy for going out and can't be
  shared.
- A slug is 1 to 63 lowercase letters, digits and inner hyphens, and only one label: a host like
  `a.b.preview.example.com` is not a slug.
- HTTP/1.1 and WebSocket only; other protocols over TCP are not passed through.
- Bodies stream both ways, of any size, and keep their `Content-Length`, through a router too.
- Each request opens its own connection to the server. Measured on a whole request to
  `python3 -m http.server`: 0.8 ms on Light, 3.9 ms on gVisor (median).

### Ports reference

**In the spec.** `spec.ports` is a list. Each entry:

| Field | Type | Meaning |
|---|---|---|
| `port` | integer, 1 to 65535 | The port inside the agent, on `127.0.0.1` (or `::1` when that refuses) |
| `slug` | string, optional | The host name label. Filled in on write when left out |
| `public` | boolean, default `false` | Reachable without a token |

**On reads.** `GET .../agents/AGENT` shows `status.ports`, and `GET .../agents/AGENT/ports`
answers `{"items": [...]}` with the same entries: `{port, slug, public, url}`. `url` is present
when the node has a preview domain. Through a router, use `GET .../ports`: chunks don't know the
routers' domain.

**Requests.** Any method, to either:

- `Host: SLUG.PREVIEW_DOMAIN`, any path, on a daemon's API listener or local socket, or a
  router's API listener;
- `/apis/basera.dev/v1alpha1/agents/AGENT/ports/PORT/proxy` followed by the server's path.

**Journal.** `basera events AGENT` shows `port_exposed` and `port_revoked` for each change of
`spec.ports`, and `port_opened` and `port_closed` for each connection (these follow
`agents.journal_sync`).

## See what an agent is using

Basera samples every running agent's CPU, memory and network, and notes when it last did work.
"Activity" is any API or tool call while it runs, bytes on a session a client holds open (a pipe
attach, a tunnel, a terminal, a proxied WebSocket), or the agent averaging more than `[metrics]
active_cpu` (50m) or moving network bytes between two samples. Keepalives (WebSocket pings, SSH
`ServerAliveInterval`) are bytes, so they count. A process that waits quietly or a session nobody
types into is not activity, unless suspending would end the process (Light, or an agent holding
devices): then a running process, terminal or pipe-attach program counts. On gVisor a quiet process
parks with its agent and comes back; if the suspend's checkpoint fails, the agent is stopped and
its processes with it. Code serving an agent some other way marks it with
`AgentManager::touch`. Use the numbers to pause idle agents, bill by use, or find the
agent eating a node.

### From the CLI

```sh
basera status researcher
# Name:          researcher
# Phase:         Running
# Image:         host
# ...
# Usage:         cpu 1.5s, memory 48.0 MiB, network in 2.3 MiB out 0.1 MiB
# Last active:   12s ago
```

`Image` (and `status.image` on reads) is what a running agent's root filesystem is:
`reference@digest` of its image, or `host` when it runs on the host's directories (no `image` on
the agent or its class). For an agent that isn't running, `basera status` shows the image its spec
asks for.

### Over the API

`GET .../agents/AGENT/stats` reads the numbers on the spot and never starts the agent:

```sh
curl -s --unix-socket ~/.basera/run/basera.sock \
  localhost/apis/basera.dev/v1alpha1/agents/researcher/stats
```

```json
{"last_activity": "2026-12-01T10:00:00Z", "cpu_seconds": 1.5, "memory_bytes": 50331648,
 "net_rx": 2411724, "net_tx": 104857, "sampled_at": "2026-12-01T10:00:04Z", "running": true}
```

| Field | Meaning |
|---|---|
| `last_activity` | The last call, bytes on an open session, or CPU or network use; `null` if never |
| `cpu_seconds` | CPU used, summed over the agent's sandboxes on this node (suspend and restart keep it) |
| `memory_bytes` | Memory now; `0` while the agent isn't running |
| `net_rx`, `net_tx` | Bytes the agent received and sent through its egress gateway, summed like CPU |
| `sampled_at` | When the numbers were read |
| `running` | Whether a sandbox is up |

A gateway asks the same on its own listener, naming the agent in its header:
`curl -H 'x-sandbox-id: researcher' http://basera:44772/v1/stats`. Through a cluster router both
forms reach the agent's chunk; an agent that has no chunk right now reports zeros and
`running: false`.

### In Prometheus

Each agent gets four series, labelled `tenant` and `agent`:

| Metric | Type | Meaning |
|---|---|---|
| `basera_agent_last_activity_timestamp_seconds` | gauge | When the agent last did work (Unix seconds) |
| `basera_agent_cpu_seconds_total` | counter | CPU used |
| `basera_agent_memory_bytes` | gauge | Memory of a running agent |
| `basera_agent_disk_bytes` | gauge | Disk a running agent uses, for agents with a disk |
| `basera_agent_network_bytes_total` | counter | Bytes through the egress gateway, `direction` = `rx` or `tx` |

Each daemon (each chunk, in a cluster) reports its state-dir disk:

| Metric | Type | Meaning |
|---|---|---|
| `basera_chunk_disk_free_bytes` | gauge | Free bytes on the disk |
| `basera_chunk_disk_total_bytes` | gauge | The disk's size |
| `basera_chunk_disk_promised_bytes` | gauge | Workspace and root disk sizes of its agents, running or suspended |
| `basera_chunk_checkpoint_reserve_bytes` | gauge | Memory of its running agents: what suspending them writes |

```promql
# Agents idle for more than 10 minutes
time() - basera_agent_last_activity_timestamp_seconds > 600
# CPU cores each tenant uses
sum by (tenant) (rate(basera_agent_cpu_seconds_total[5m]))
# The ten agents using the most memory
topk(10, basera_agent_memory_bytes)
# Bytes each tenant sent out in the last hour
sum by (tenant) (increase(basera_agent_network_bytes_total{direction="tx"}[1h]))
```

Numbers are at most `[metrics] sample_interval` old (10 s by default, 15 s at most). While an agent
is suspended its CPU, memory and network series go away; `last_activity` stays.

**Cardinality.** These are the only series that name agents, so each agent adds five (activity,
CPU, memory, two network directions): 5,000 at the default cap of 1,000 agents per daemon. Agents
past `[metrics] agent_series_max` still answer `/stats`, and `basera_agent_series_dropped_total`
counts the samples left out. Set `agent_series = false` where agent names must not reach a
scraper. A tenant reading `/metrics` with its own token sees only its own agents; the
`[metrics] listen` port has no tokens, so keep it where only Prometheus reaches it.

## Send the audit trail to your system

The audit trail is every agent's journal: each tool call and result, file write, process,
network decision, phase change and spec change, with who did it. Basera always keeps it in the
agent's journal; it can also send it to your system, and you can read it whenever you like.

Each entry is a [CloudEvent](https://cloudevents.io) 1.0 in JSON:

```json
{
  "specversion": "1.0",
  "id": "01a23072-2e7e-702a-8204-01dda0e0de3d:1",
  "source": "basera://laptop/me/researcher",
  "type": "dev.basera.agent.tool_call",
  "subject": "researcher",
  "time": "2026-12-01T07:11:59.102780Z",
  "datacontenttype": "application/json",
  "cursor": 4,
  "data": {
    "agent": "researcher", "uid": "01a23072-2e7e-702a-8204-01dda0e0de3d", "tenant": "me", "seq": 1,
    "principal": {"id": "user:alice", "kind": "user", "extra": {"team": "red"}},
    "detail": {"tool": "exec", "input": {"program": "ls"}}
  }
}
```

`id` is `uid:seq`, the same on every delivery of an entry, so dedupe by it. `type` is
`dev.basera.agent.` plus the journal entry's kind (`tool_call`, `tool_result`, `policy_denied`,
`net_allowed`, `net_denied`, `phase_changed`, `applied`, `deleted`, `sandbox_exited`, `restore_failed`,
`process_start`, `process_exit`, `port_opened`, `trace_exec` and the rest). In a cluster
`data.cluster_uid` is the agent's id across moves; `uid` is new on each chunk it runs on.

### Push it to a webhook

On a daemon, add a sink to the configuration:

```toml
[audit]
name = "node-1"                       # source: basera://node-1/<tenant>/<agent>; the host name if unset

[[audit.sinks]]
kind = "webhook"
url = "https://audit.example.com/basera"
secret_file = "/etc/basera/audit.secret"

[[audit.sinks]]
kind = "file"                         # one event per line; or kind = "stdout"
path = "/var/log/basera/audit.jsonl"
```

On a cluster, the routers keep everyone's trail in Postgres and send it on the event webhooks:

```sh
basera router ... --event-webhook audit=https://audit.example.com/basera \
  --event-webhook-secret-file audit.secret --event-webhook-audit --cluster-name prod
```

(Helm: `cluster.events.webhooks`, `cluster.events.secretName`, `cluster.events.audit: true`.)

Batches arrive as a JSON array of events (`content-type: application/cloudevents-batch+json`),
in order, at least once. A receiver that answers anything but 2xx gets the batch again, with
backoff, until it accepts; the daemon remembers its place across restarts. Each request is signed
the [Standard Webhooks](https://www.standardwebhooks.com) way:

| Header | Value |
|---|---|
| `webhook-id` | The batch's id; a retry of the same batch repeats it |
| `webhook-timestamp` | Unix seconds when it was sent |
| `webhook-signature` | `v1,` and the base64 HMAC-SHA256 of `id.timestamp.body` |

The key is the secret file's content: written `whsec_<base64>` it is base64-decoded, as the spec
says; anything else is used as its bytes. Check it in a few lines of Python:

```python
import base64, hashlib, hmac, time

def verify(secret, headers, body, tolerance=300):
    key = base64.b64decode(secret[6:]) if secret.startswith("whsec_") else secret.encode()
    msg_id, ts = headers["webhook-id"], headers["webhook-timestamp"]
    if abs(time.time() - int(ts)) > tolerance:
        raise ValueError("stale or future timestamp")
    mac = hmac.new(key, f"{msg_id}.{ts}.".encode() + body, hashlib.sha256).digest()
    want = "v1," + base64.b64encode(mac).decode()
    if not any(hmac.compare_digest(want, s) for s in headers["webhook-signature"].split()):
        raise ValueError("bad signature")
```

[`examples/audit-receiver`](../examples/audit-receiver) is a complete receiver: it verifies,
drops duplicates, adds your own fields, stores and forwards. Try it against a daemon:

```sh
printf 'whsec_%s' "$(openssl rand -base64 32)" > audit.secret
python3 examples/audit-receiver/audit_receiver.py --secret-file audit.secret --out received.jsonl --port 8085
# 2026-12-01T07:11:59.102780Z me/researcher applied  by user:alice (user)
```

### Pull it

```sh
# One page, up to 1000 events, and where to read on from
curl -s --unix-socket ~/.basera/run/basera.sock 'localhost/audit?after=0'
# {"events": [...], "cursor": 4}

# A live stream from a cursor, one event per line, with a keepalive every 15 s
curl -sN --unix-socket ~/.basera/run/basera.sock 'localhost/audit?after=4&watch=true'

# A cluster's trail (with --audit on the routers)
curl -sN -H "authorization: Bearer $TOKEN" "$BASERA_URL/cluster/v1/audit?after=0&watch=true"
```

A tenant reads its own agents' events; a platform admin reads all, or names `tenant=`. A router
answers `410 resync` when `after` is older than what it keeps (7 days), and `404 audit_off` when
it doesn't keep the trail.

### Say who acted

Basera records the caller of each request: `token:<name>` for a Basera token, `oidc:<sub>` for an
OIDC token, `hook:<name>` for a verify webhook's caller, and Basera's own work as `system`
(`runtime`, `router`, `gateway`). A platform admin, or a gateway, that acts for an end user names
them in `X-Basera-Principal`:

```sh
curl -s -H "authorization: Bearer $ADMIN" \
  -H 'x-basera-principal: {"id": "user:alice", "kind": "user", "extra": {"team": "red"}}' \
  -X POST "$BASERA_URL/apis/basera.dev/v1alpha1/agents/researcher/tools/exec" -d '{"program": "ls"}'
```

The header is a plain name (`user:alice`) or that JSON. Anyone else sending it gets
`403 principal_not_allowed`; a header past the limits below gets `400`.

## Add your own identity details to audit

Your sign-in system knows things about a caller that your auditors want: an email, a team, a
plan, a ticket. Have it add them, and every audit event of that caller's calls carries them in
`data.principal.extra`.

| Source | How | Example |
|---|---|---|
| OIDC token | `audit_claims` on the issuer copies those claims | `audit_claims = ["email", "groups"]` |
| Verify webhook | `response.extra` in its answer, string to string | `"extra": {"team": "red"}` |
| Basera token | Labels, set when the token is made | `basera token create ci --tenant acme --label team=red` |
| A trusted caller | `extra` in `X-Basera-Principal` | `{"id": "user:alice", "extra": {"ticket": "OPS-7"}}` |

Limits: at most 16 details; keys up to 64 characters, values up to 256, no control characters. From
an authenticator or a label, anything past the limits is dropped or cut; in the header, it is
refused with `400`. A claim that is a list of strings is joined with commas; numbers and booleans
become text; objects are left out.

### Worked example: a verify webhook

1. Run the example webhook; its `tokens.json` gives `demo-token-alice` the extras
   `{"team": "research", "plan": "pro"}`:

   ```sh
   python3 examples/auth-webhook/auth_webhook.py --tokens examples/auth-webhook/tokens.json --port 8081
   ```

2. Point the routers at it in their plugins file:

   ```toml
   [[auth.webhook]]
   url = "http://auth-webhook.internal:8081"
   timeout = "500ms"
   fail_mode = "closed"
   cache_ttl = "60s"
   ```

3. Call an agent with that token, then read the trail:

   ```sh
   curl -s -H 'authorization: Bearer demo-token-alice' -X POST \
     "$BASERA_URL/apis/basera.dev/v1alpha1/agents/researcher/tools/exec" -d '{"program": "ls"}'
   curl -s -H "authorization: Bearer $ADMIN" "$BASERA_URL/cluster/v1/audit?after=0" \
     | jq '.events[] | select(.type == "dev.basera.agent.tool_call") | .data.principal'
   # {"id": "hook:alice", "kind": "hook", "extra": {"plan": "pro", "team": "research"}}
   ```

### Worked example: OIDC claims

```toml
[[auth.oidc]]
issuer = "https://login.example.com"
audience = "basera"
jwks_url = "https://login.example.com/.well-known/jwks.json"
tenant_claim = "org"
audit_claims = ["email", "groups"]
```

A token with `"email": "alice@example.com", "groups": ["dev", "ops"]` makes events whose
principal is `{"id": "oidc:<sub>", "kind": "oidc", "extra": {"email": "alice@example.com",
"groups": "dev,ops"}}`.

## Trace the commands an agent runs

The audit trail shows what callers asked an agent to do. A process trace adds what ran: every
command Basera started in the agent, and how it exited.

```toml
[light]
trace = true
```

The entries join the agent's journal (and so the audit trail), with principal `runtime`:

| Entry | Fields |
|---|---|
| `trace_exec` | `pid`, `program`, `args` |
| `trace_exit` | `pid`, `exit_code` (128 plus the signal for a killed process) |
| `trace_dropped` | `count`: entries left out by the limit below |

```sh
basera events researcher | grep trace_
```

An entry keeps at most 16 arguments of 256 bytes, and an agent writes at most 200 entries a
second; past that, one `trace_dropped` entry counts the rest. Programs those commands start, and
connections, aren't seen on Light: it has no view from outside the process tree.

A gVisor trace, seen by gVisor's own kernel and so including programs the workload starts by
itself, is planned; see ADR-047.
