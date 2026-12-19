# RFC-0011: What computer-use agents need from a display

| | |
|---|---|
| Status | Built for 0.7.0 (ADR-073) |
| Builds on | RFC-0010 (a display in the agent) |

## Summary

RFC-0010 gave agents a screen, mouse and keyboard. Agents that drive it with a model hit the same
few problems:
- clicks land in the wrong place on a downscaled screenshot
- they act on screens still drawing
- they pay for images that didn't change
- they can't hold a key or see which windows are open

This RFC answers each of those, with daemon-side image work that every controller gets and
protocol 2 for the rest.

## Problem

| Today | Effect |
|---|---|
| Screenshots come at display size | Models downscale large images silently, so coordinates read off them miss |
| A screenshot only as the last action | One call can't show the screen after each step |
| Fixed `wait` only | Agents either sleep too long or click a page still loading |
| Every screenshot is a full image | Steps that change nothing still cost a full image of model tokens |
| No held keys, no window list | Shift-click selections and finding an app's window take guesswork |

## Goals

| # | Goal |
|---|---|
| G1 | `scale_to` (`xga` 1024×768, `wxga` 1280×800, or a longest edge in pixels) on a screenshot returns the image scaled to fit, keeping the aspect ratio, and the scale used. Actions with `coordinate_space: scaled` and the same `scale_to` are mapped back to display pixels; a point outside the scaled image is `422 out_of_bounds` |
| G2 | `region {x, y, width, height}` on a screenshot returns that rectangle; one outside the display is refused |
| G3 | `screenshot` anywhere in an action list; each one's image is in that action's result |
| G4 | `wait_stable {quiet_ms, timeout_ms}` returns once the screen hasn't changed for `quiet_ms`, or at `timeout_ms` with `stable: false`, which is not a failure |
| G5 | `key_down` and `key_up` hold keys across actions; every key still held is released when the call ends, also on an error |
| G6 | `GET display/windows` and the `windows` action: each top-level window's title, geometry and whether it has focus. Titles come from the agent's programs and are marked untrusted |
| G7 | Every screenshot carries a `token`. A screenshot with `if_changed_since: <token>` answers `unchanged` with no image, or the image and the rectangle that changed; `crop: changed` returns only that rectangle. An unknown token gets a full screenshot |

Non-goals: recording, the accessibility tree, and changing the display size while it runs.

## Design

| Where | What | Why there |
|---|---|---|
| Daemon | Scaling, regions and coordinate mapping (G1, G2) | It already decodes, checks and re-encodes every image. Done there, it works with controllers restored from 0.6.0 |
| Controller, protocol 2 | Screenshots anywhere, `wait_stable`, held keys, windows, tokens (G3–G7) | They need X or raw frames: `wait_stable` compares frames without encoding them, and the token keeps the last frame to diff against |

- **Protocol 2** only adds to protocol 1. The daemon sends a protocol-2 action or field only to a
  controller that reports 2. A desktop restored from a 0.6.0 checkpoint keeps its protocol-1
  controller, and its v2 calls are refused with `409 display_outdated`: "restart the agent to
  update its display". Everything else on it keeps working.
- **Order.** The daemon asks the controller for a PNG whenever it will scale or crop. It applies
  the region, then the scale, then encodes in the format asked for. A changed rectangle is
  reported in the coordinates of the image returned.
- **Budgets.** `wait_stable` counts its `timeout_ms` toward the call's 10 s of waiting. Each
  screenshot counts toward the 8 MiB reply, so a list with several screenshots should ask for JPEG
  or a scale.
- **Change detection.** The controller keeps one frame, the last it captured, under a token. The
  controller's memory, token included, is in every checkpoint, so forks and restores of one
  checkpoint would share it: the daemon prefixes it with this sandbox's own id. A token from
  another sandbox, from before a restart, or older than the last capture gets a full image.

## Compatibility

- **API.** Additive: new query parameters, request fields, result fields and one route.
- **Old controllers.** A protocol-1 controller (restored from 0.6.0) keeps every 0.6.0 behaviour
  plus G1 and G2. A conditional screenshot comes back whole, since HTTP lets a server ignore the
  condition. Other calls that need protocol 2 get `409 display_outdated`.
- **Transcripts.** The frozen protocol-1 transcripts still pass, and protocol-2 transcripts are
  added beside them.
