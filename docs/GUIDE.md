# Guide

Task-by-task walkthroughs. Every field and option is listed exactly in
[REFERENCE.md](REFERENCE.md); the reasons behind them are in [DECISIONS.md](DECISIONS.md).

## Configure an agent: environment, private images, disk size and resizing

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
- **Cached images stay private.** Once pulled, an image is cached on the host. Another caller is
  served from that cache only after their own credentials fetch the same image.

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
  a restart).
- `Applied` is what the agent has now; anything in brackets is waiting for the next start. The
  same is in `status.resources.applied` and `status.resources.pending` when you read the agent
  over the API.
- **No room on the host.** The host sets aside the new size before applying it. If it doesn't
  have room, the agent keeps its old size and the new one shows as waiting for the next start.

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
- Disk sizes don't count toward a chunk's capacity yet.

### Errors

| Status | Code | Means |
|---|---|---|
| 422 | `validation_failed` | A bad env name or duplicate, a new variable without a value, a missing `RegistryCredential` or one for a different registry, or (at start) a disk smaller than the current one |
| 422 | `disk_unsupported` | The agent asks for a disk and this daemon can't mount one |
| 403 | `registry_not_allowed` | The image's registry isn't in `[images] registries` |
| 502 | `image_pull_failed` | The registry refused the pull (often a wrong login) or the image doesn't exist |
| 507 | `insufficient_capacity` | Cluster: the chunk has no room for the new size and there is no snapshot store to move with, or no chunk has room |
| 202 | `resize_pending` | Cluster: the agent was suspended with its new size, but its snapshot wasn't stored within 60 s; it wakes on a chunk with room at its next call |
