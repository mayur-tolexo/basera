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

## Working with a running agent

Once an agent is running you can do four things with it besides calling its tools:

- **Run a command and watch its output as it is written** (like `kubectl exec`).
- **Open a terminal** in it, with your keys going to the program (like `kubectl attach`).
- **Follow the logs** of a program running in the background.
- **Move files in and out**, and pick up a large transfer where it stopped (like `kubectl cp`).

Each section shows the `basera` command first and then the raw HTTP call. The protocol is
specified exactly in the [reference](#protocol-reference) at the end. If your platform already
has its own sandbox SDK or API, [protocol adapters](#protocol-adapters) show how to serve it on
top of these calls.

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
not an error.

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

If the connection drops, the program keeps running for a minute. A client that reconnects with
the session id from the first frame (`?session=ID`) gets the last 64 KiB of output replayed and
carries on. `basera shell` does not reconnect by itself.

An open terminal counts as activity, so the agent is not frozen while it is open, even when
nobody types.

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

### Upload and download files

For small text files the file tools are simplest: `basera cp app.py demo:app.py`, or the
`fs_write` and `fs_read` tools. For large or binary files, and transfers you may need to resume,
use `files/raw`, which moves the bytes as a plain HTTP body. Paths are relative to the agent's
`/workspace`, and nothing can leave it.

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

### Suspend, resume and idle agents

- An exec in progress and an open terminal count as activity, so an idle timer doesn't freeze
  or suspend the agent under them. A followed log does not count.
- An agent frozen or suspended because it was idle wakes up on any of these calls, as it does on
  a tool call.
- An agent its owner suspended (`spec.state: Suspended`) refuses them with `409 agent_suspended`
  until it is set back to `Running`.
- Suspending stops the agent's programs. Background processes end as `killed`, so a followed
  log ends with `"state":"killed"`. An exec still running ends, and so does a terminal, which
  can't be reattached afterwards.
- Files stay, including a partly uploaded one, so an upload can be resumed after the agent
  wakes.

### Through a cluster router

In cluster mode the same paths work at a router's address, with a token. The router finds the
chunk (the pod) that holds the agent, wakes the agent if it is asleep, and passes the request on.
Streams pass through as they are written, `Range` and `Content-Range` pass through unchanged, and
a terminal's WebSocket is connected straight through to the chunk.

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
| 403 | `outside_workspace`, `policy_denied` | The path leaves `/workspace`, or the agent's policy forbids it |
| 404 | `not_found` | No such agent, process or file |
| 409 | `agent_suspended`, `agent_failed` | The agent is suspended by its owner, or its sandbox died and won't restart |
| 409 | `offset_mismatch` | An upload piece starts past what has arrived |
| 413 | `too_large` | A request body over 4 GiB |
| 416 | `range_not_satisfiable` | A download range starts past the end of the file |
| 422 | `validation_failed` | An unknown or mistyped field, or a path that is not a regular file |
| 501 | `unsupported` | The agent's runtime has no terminals |

#### `POST exec`

Request body:

| Field | Type | Meaning |
|---|---|---|
| `program` | string, required | The program to run, found on `PATH` |
| `args` | array of strings | Its arguments |
| `env` | array of `"KEY=VALUE"` | Added to the agent's environment |
| `cwd` | string | Working directory, relative to `/workspace` |
| `timeout_ms` | integer | Kill it after this long; default 300000 (5 minutes) |
| `detach` | boolean | Keep running if the client disconnects; default false |

Answer: `200`, `Content-Type: application/x-ndjson`, one event per line:

| Event | Meaning |
|---|---|
| `{"stdout": BASE64}`, `{"stderr": BASE64}` | Output, in the order it was written |
| `{"exit": CODE}` | The last line: the program ended with CODE |
| `{"error": {"code", "message"}}` | The last line: it could not run to the end. `exec_failed` (not found or not executable), `deadline_exceeded` (`timeout_ms` passed), `policy_denied`, `unsupported` (no exec on this runtime) |

#### `GET attach`

A WebSocket upgrade (`101 Switching Protocols`). Query parameters, all optional:

| Parameter | Meaning |
|---|---|
| `command` | The program; `/bin/sh` when absent |
| `arg` | An argument; repeat it for several (`arg=-c&arg=echo%20hi`) |
| `env` | `KEY=VALUE` added to the environment; may repeat |
| `cwd` | Working directory, relative to `/workspace` |
| `cols`, `rows` | Initial size; default 80 × 24, each kept between 1 and 1000 |
| `session` | Reattach to this session instead of starting a program |

The variable `TERM=xterm-256color` is set unless `env` sets another.

Frames:

| Direction | Frame | Meaning |
|---|---|---|
| server → client | text `{"type": "session", "id": ID}` | Always first: the id to reattach with |
| server → client | binary | Terminal output |
| server → client | text `{"type": "exit", "code": CODE}` | The program ended; the server then closes |
| server → client | text `{"error": {"code", "message"}}` | It could not start (`not_found` for a missing program), or the session is gone or has another client (`session_attached`); the server then closes |
| client → server | binary | Keystrokes, as bytes |
| client → server | text `{"type": "resize", "cols": C, "rows": R}` | The window changed size |
| client → server | text `{"type": "signal", "name": "INT"\|"TERM"\|"KILL"}` | Send a signal to the program's process group |
| client → server | text `{"type": "input", "data": TEXT}` | Keystrokes as text, for clients that can't send binary frames |

After the client disconnects, the session waits 60 seconds for a reattach, then hangs up the
terminal. A reattach replays the last 64 KiB of output first. If the program ended while no
client was attached, a reattach within 5 seconds gets the replay and then the `exit` frame.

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
| Default exec timeout | 300000 ms |
| Output kept per background process | 4 MiB |
| Terminal output replayed on reattach | 64 KiB |
| Terminal reattach window | 60 s |
| One `files/raw` request body | 4 GiB |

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
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
```

A typical sandbox SDK maps onto Basera like this:

| SDK call | Basera |
|---|---|
| run a command, streaming its output | `POST exec` with `{"program": "sh", "args": ["-c", CMD]}`; translate the NDJSON lines |
| run a command in the background, then read its output | the `process_start` tool, then `POST processes/logs` with `follow` |
| kill a background command | the `process_kill` tool |
| read or write a small text file | the `fs_read` / `fs_write` tools |
| upload or download a large file, resumably | `PUT` / `GET files/raw` with `Content-Range` / `Range`, and `HEAD` for the resume point |
| list, stat, check, remove, rename files | `fs_list`, `fs_stat`, `fs_exists`, `fs_remove`, `fs_move` |
| make a directory | `exec` with `mkdir -p`, or write a file inside it |
| run code in a persistent interpreter | the `interpreter_run` tool with a `context_id` |
| a terminal | `GET attach`; pass the terminal frames through |
| create, pause, resume, delete a sandbox | `PUT` the Agent, set `spec.state`, `DELETE` it |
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

Start a server in the agent. It only has to listen on `127.0.0.1` inside the agent:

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
  any other call. An open connection counts as activity, so the agent doesn't go idle under it.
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
- Each request opens its own connection to the server. Measured on a whole request to
  `python3 -m http.server`: 0.8 ms on Light, 3.9 ms on gVisor (median).

### Ports reference

**In the spec.** `spec.ports` is a list. Each entry:

| Field | Type | Meaning |
|---|---|---|
| `port` | integer, 1 to 65535 | The port inside the agent, on `127.0.0.1` |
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
