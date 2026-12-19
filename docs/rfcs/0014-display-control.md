# RFC-0014: People on an agent's display

| | |
|---|---|
| Status | Built for 0.7.0 (ADR-078) |
| Builds on | RFC-0010 (displays), RFC-0011 (display v2), RFC-0013 (recording) |

## Summary

A person can take over an agent's display for a login, a CAPTCHA or an approval, and hand it
back. Who may give input is explicit, and the live view follows it. Live views also stop keeping
an idle agent awake, are capped per agent, and close after a long spell without input.

## Problem

| Today | Effect |
|---|---|
| Anyone with a live view and the agent both drive the screen at once | A person solving a CAPTCHA races the agent's clicks |
| An agent stuck on a login has no way to ask for help | Platforms build their own pause and notify |
| An open live view counts as activity | A forgotten browser tab keeps an agent, and its bill, running |
| Views are uncapped and pass every RFB message | Clipboard and resize messages from a viewer reach the agent's desktop |

## Goals

| # | Goal |
|---|---|
| G1 | `display/control` says who may give input: `shared` (both, as today and the default), `agent` or `human`. `POST` changes it, with a `message` and, for `human`, a timeout after which it returns to `agent` |
| G2 | While `human` holds it, display calls with input actions answer `409 human_in_control` with the message; screenshots, waits, cursor and windows still work |
| G3 | While `agent` holds it, a live view is view only: its key and pointer events are dropped |
| G4 | Each change is journalled (`display_control`): from, to, who, why and how long the last holder held it. `GET display` reports the holder |
| G5 | Agents ask for help with the tool `display_handoff {message, timeout_s?}` |
| G6 | A live view counts as activity only when it sends input, closes after `[agents] display_view_idle` (30 min) without any (close code 4000), and an agent has at most `[agents] display_views` (2) open |
| G7 | Viewer clipboard and resize messages are dropped; a message the relay can't size closes the view |

Non-goals: notifying people (platforms watch the journal), per-person locks, and recording a
person's input as steps.

## Design

### Control

The holder lives with the running agent and is journalled on every change. A timeout is checked
when the display is next used, so a handoff nobody returns lapses back to the agent. A restart
starts `shared`.

| Holder | Agent input (`display/actions`, `display_act`) | Live view input |
|---|---|---|
| `shared` | yes | yes |
| `agent` | yes | dropped |
| `human` | `409 human_in_control` | yes |

### Live views

The relay parses what the viewer sends, after the RFB handshake (version, security choice,
`ClientInit`): every client message type has a known size. It forwards framebuffer requests,
encodings and pixel formats; forwards key and pointer events only when people may give input; and
drops clipboard text and desktop resizes. An unknown type closes the view (`1003`), since its
length can't be known. Input marks the agent active; a view alone does not.

## Alternatives considered

| Alternative | Why not |
|---|---|
| Lock in the display controller | The daemon already relays every view and call; a lock there needs no controller change, so it works on every display started since 0.6.0 |
| A view-only VNC password | Xvnc runs without auth inside the sandbox; the daemon is the only way in, so it is the place to filter |
| Keeping control across restarts | A restart ends the views and the person's session with them; `shared` is the safe default |
