# RFC-0010: A display in the agent

| | |
|---|---|
| Status | Built for 0.6.0 (ADR-072) |
| Builds on | RFC-0003 (gVisor tier), RFC-0005 (warm pools), RFC-0006 (interpreters), ADR-027, ADR-058 |

## Summary

An agent can have a display: an X screen its own programs draw on. Callers see it and drive it
with screenshots, mouse and keyboard over the API and MCP, and watch it live over VNC. The
display runs inside the agent's sandbox from a read-only bundle Basera ships. So any image
works, and a checkpoint keeps the screen and its windows with everything else.

## Problem

| Today | Effect |
|---|---|
| Agents have no display | Browser and desktop agents can't run headed programs or see what they drew |
| A display baked into the image (an X server, a window manager, VNC, their start-up) | Every image author redoes the hardest part; minimal and distroless images can't |
| A display outside the sandbox | Its X server parses tenant data outside the tenant boundary, and programs lose it at every restore |

## Goals

| # | Goal |
|---|---|
| G1 | `spec.display: {width, height}` on an Agent or AgentClass gives the agent a display; its programs get `DISPLAY=:1` |
| G2 | It works on any image, including one with no shell or libc. The image needs only the programs it shows |
| G3 | `GET display`, `GET display/screenshot` (PNG or JPEG) and `POST display/actions`: a list of actions run in order, stopping at the first failure, in one reply |
| G4 | MCP tools `display_screenshot` (an image) and `display_act` |
| G5 | `display/vnc`, a WebSocket carrying RFB for a live view such as noVNC, behind Basera's auth, with no port exposed |
| G6 | Suspend and resume, forks, named snapshots and moves keep the screen and its windows (gVisor) |
| G7 | A class with a display boots its warm slots with the display up |

Non-goals: the Light runtime (it reports the display unavailable), GPU rendering, audio,
clipboard, an accessibility tree, recording, resizing a running display, and Wayland.

## Design

```mermaid
flowchart LR
    C["caller: API, MCP, noVNC"]:::cp --> D["baserad<br/>display routes and tools"]:::cp
    D -->|"Spawn, stdin and stdout<br/>(as interpreter kernels)"| P1["pid 1"]:::dp
    D -->|"display/vnc: ports tunnel"| P1
    subgraph SB["agent sandbox (gVisor)"]
        P1 --> CTL["basera-display<br/>user + mount namespace<br/>chroot into the bundle"]:::star
        CTL -->|"private /tmp socket<br/>XTEST, GetImage"| X["Xtigervnc :1<br/>RFB 127.0.0.1:5901"]:::dp
        APP["the agent's programs<br/>any image, DISPLAY=:1"]:::dp -->|"abstract socket"| X
    end
    B[("/usr/share/basera/display/&lt;id&gt;<br/>read-only, exec")]:::store -.->|"bound at /opt/basera/display"| CTL
    classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
    classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
    classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
    classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

### The bundle

- **Contents.** The gVisor image builds it from its pinned Debian snapshot:
  - Xtigervnc, xkbcomp, the XKB data, dash and their libraries
  - `basera-display`, a static binary
- **Size.** About 33 MiB, 8 MiB compressed (arm64, measured).
- **Layout.** Installed at `/usr/share/basera/display/<id>/`, where `<id>` is a hash of its
  contents. `current` names the id new agents get.
- **Mounting.** Bound read-only, with exec allowed, at `/opt/basera/display`. Only agents with a
  display get it.

### Keeping existing sandboxes working

A restored X server maps the bundle's files again, and the controller it restores speaks the
protocol it started with. So no later change to `basera-exec` or `basera-display` may change
either under a sandbox that already exists:

| What | How |
|---|---|
| The bundle's files | The daemon copies each bundle it uses into `<state>/display/<id>`. An agent's sandbox binds `<agent dir>/display`, a link to its id, so the spec is the same for a fresh start and a restore. Every checkpoint keeps a hard-linked copy, so a restore after an upgrade, or a move or named snapshot on another host, binds the files it ran from. Startup prunes only ids no agent links to. |
| The controller's protocol | Versioned (`protocol`, 1 today) in its status and parked with the checkpoint. Changes are additive, and the daemon sends an op only to a controller that reports the version that added it. Frozen v1 transcripts are a test every later daemon must pass. |
| pid 1 | `Spawn` gains one optional field, `root`. A fresh start always gets the new pid 1; a restored older one never has a display, since displays came with it. |

The cost: a memory snapshot of an agent with a display carries its bundle, about 32 MiB.

### Starting the display

1. Once a new sandbox is up, the daemon asks pid 1 to start `/basera-display` with
   `root: /opt/basera/display`, as the agent's user, with piped stdin, as it starts interpreter
   kernels.
2. pid 1's child builds that root before it does anything else the command could influence:
   - enters a user and mount namespace; pid 1 maps the agent's user to itself, so the child
     is never dumpable before its filter is on
   - binds `/proc` and `/dev` into the bundle
   - mounts a private tmpfs at the bundle's `/tmp`
   - chroots into the bundle
   - then applies the same seccomp filter as every other command, which forbids namespaces and
     mounts from then on, and execs the controller
3. The controller starts Xtigervnc on `:1` with no TCP, no authentication, the clipboard off
   and RFB on 127.0.0.1:5901. It connects through the file socket in its private `/tmp`, which
   the agent's programs can't reach.
4. The agent's programs reach the screen through the abstract socket `@/tmp/.X11-unix/X1`,
   which the sandbox's one network namespace shares. `DISPLAY=:1` joins the agent's base
   environment, so an image, class or agent can still set its own.
5. If X exits, the controller restarts it with backoff. Until it is back, `status` says
   `ready: false` and counts the restart.

On a restore the controller is re-subscribed like an interpreter kernel. Its spawn id is parked
with the checkpoint, and X and the programs come back in the checkpoint's memory.

### Input and capture

- **Input.** Uses XTEST:
  - Each action checks the call's deadline before every event, so no input lands after the
    caller saw a timeout.
  - A character missing from the keymap is typed through a spare keycode, remapped for that one
    keystroke, as xdotool does.
- **Focus.** There is no window manager. A click focuses and raises the top-level window under
  it, so typing reaches what was clicked.
- **Capture.** GetImage of the root window, encoded as PNG (fast deflate) or JPEG.
- **Protocol.** The daemon and the controller exchange JSON lines over the spawn's stdin and
  stdout, one reply per request id, with images in base64. Replies over 8 MiB are refused.

### API

Routes are under `/apis/basera.dev/v1/.../agents/{name}`:

| Route | Answer |
|---|---|
| `GET display` | `{enabled, ready, width, height, restarts}` |
| `GET display/screenshot?format=png\|jpeg&quality=1..100` | the image (`image/png` or `image/jpeg`) |
| `POST display/actions` | `{"actions": [...]}`, answered with `{"results": [...], "failed_at"?, "error"?, "image"?}` |
| `GET display/vnc` | a WebSocket of RFB 3.8 bytes, binary frames |

Actions, in their JSON form:

| `type` | Fields | Does |
|---|---|---|
| `move` | `x, y` | Moves the pointer |
| `click` | `x?, y?, button?` (`left`, `middle`, `right`), `count?` (1–3) | Moves if given, then clicks and focuses |
| `mouse_down`, `mouse_up` | `button?` | Holds or releases a button |
| `drag` | `path: [[x, y], ...]` (2–64 points) | Presses at the first point and releases at the last |
| `scroll` | `x?, y?, dx, dy` | Wheel steps; positive `dy` scrolls down |
| `type` | `text` | Types the text |
| `key` | `keys`, like `"ctrl+shift+t"` or `"Return"` | Presses the chord, then releases it in reverse |
| `wait` | `ms` | Sleeps |
| `cursor` | | Reports the pointer |
| `screenshot` | `format?, quality?` | Last action only: the image, base64 |

Every result carries the pointer's `x` and `y` after the action. The shape follows the
computer-use tools of the main model APIs, so a platform adapter maps each of its calls onto a
list of one.

| Limit | Value |
|---|---|
| Actions per call | 64 |
| Typed text per call | 16 KiB |
| `wait` per call | 10 s in total |
| Call deadline | 30 s; the answer is `504 display_timeout`, with the results so far. A snapshot or fork taken mid-call and restored before the deadline runs the rest of the list in the copy |
| Size | 320×200 to 3840×2160, default 1280×720 |
| Agent memory | At least 512 MiB with a display |

Errors:
- `409 display_not_enabled`
- `503 display_not_ready` (retryable)
- `501 unsupported` on a runtime without displays
- `422 invalid_action`, with the action's index

Display calls count as activity and wake a suspended agent, like every other call. A live view
counts only while bytes flow.

### Spec, classes and warm pools

- **Merging.** `display` merges like `image`: the agent's own value, else its class's.
- **Warm slots.** A slot is taken only by an agent whose `display` is unset or equal to the
  class's, so a class with a display keeps slots whose desktop is already up.
- **Changes.** A change to `display` applies at the next fresh start. A suspended agent's
  checkpoint keeps the display it was taken with, since its mounts can't change.

## Security

| Threat | Handling |
|---|---|
| A bug in the X server | It runs as the agent's user inside the agent's sandbox, so it reaches only what the agent already can |
| A program in the sandbox calls the controller | The controller has no listener; it reads only its own stdin from the daemon |
| A program binds `@/tmp/.X11-unix/X1` or port 5901 first | Its own display isn't ready; no other agent is affected |
| Controller output | Untrusted, like any agent output: replies capped, image types checked, fields re-encoded |
| The live view | Reached only through the authenticated tunnel; RFB listens on loopback only |
| Clipboard leaks | The clipboard is off both ways |
| Typed secrets in logs | The journal records action types and counts, never typed text or key names |

## Measured

Proof of concept on an arm64 laptop, runsc 20261123.2, a 1280×720 display:

| Check | Result |
|---|---|
| Alpine with Chromium and xterm, distroless with no shell or libc | Both work from the bundle |
| Click into xterm, type `echo hi > /tmp/x`, Enter | The file is written |
| Checkpoint and restore with Xtigervnc, Chromium and xterm open | Windows and typed text kept; checkpoint 124 ms (128 MB image), restore 80 ms |
| Capture (GetImage) | p50 5–12 ms |
| PNG (28 KB) / JPEG q75 (40 KB) | p50 11–17 ms / about 9 ms |
| Click / typing | 0.5–1.7 ms / 0.03–0.07 ms per character |
| Xtigervnc / controller resident memory | 19–43 MB with Chromium drawing / 2–4 MB |
| Display ready, through the daemon (gVisor test) | 418 ms after create; 342 ms after a restore with the daemon's bundle copies deleted |

The x86 numbers will be measured on a Linux host before release.

## Alternatives considered

| Option | Against | Verdict |
|---|---|---|
| The display in the image | Every image installs and starts X, a window manager and VNC; minimal images can't | Rejected |
| An X server in the daemon or on the host | Large C code parsing tenant data outside the tenant boundary; programs lose it at every restore | Rejected |
| A second container in the agent's sandbox | Multi-container runsc, a checkpoint per container, and a second root to manage | Rejected: a bundle and a chroot need no runsc change |
| Xvfb with x11vnc | Two processes where Xtigervnc is one | Rejected |
| A window manager | xfwm4 measured 241 MB resident; computer-use agents need click to focus, not decorations | Not in v1; an image can run its own |

## Compatibility

- **Additive changes.** New optional spec fields, two new tools (the catalog grows from 14 to
  16), new routes in the daemon and the router.
- **Custom runtimes.** `RuntimeCapabilities` gains `display`, so custom runtimes that build it
  as a literal need one more field.
- **pid 1.** One additive `Spawn` field, `root`, sent only to a pid 1 that has it.
- **Old checkpoints.** Those taken without a display have none after a restore, and a later
  fresh start adds it.
