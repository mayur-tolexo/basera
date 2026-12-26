//! The agent tools: one `POST .../agents/{name}/tools/{tool}` endpoint per tool, taking and
//! returning the JSON below. The MCP server exposes exactly these, so an agent can move
//! between a hosted sandbox and a local one by changing only its endpoint (RFC-0001 F9).

use serde::Serialize;
use serde_json::{Value, json};

/// What a tool needs from the agent's runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Needs {
    /// Works on every runtime (the daemon serves it from the workspace).
    Workspace,
    Exec,
    Processes,
    Interpreter,
    /// An agent with a display, on a runtime that has them.
    Display,
    /// A snapshot store: the daemon's, or the router's in a cluster.
    Snapshots,
}

#[derive(Debug, Clone, Serialize)]
pub struct Tool {
    pub name: &'static str,
    pub title: &'static str,
    pub description: &'static str,
    #[serde(rename = "inputSchema")]
    pub input_schema: Value,
    #[serde(skip)]
    pub needs: Needs,
}

fn obj(props: Value, required: &[&str]) -> Value {
    json!({"type": "object", "properties": props, "required": required, "additionalProperties": false})
}

fn path_props(extra: Value) -> Value {
    let mut p = json!({
        "path": {"type": "string", "description": "Path relative to cwd, or absolute under /workspace."},
        "cwd": {"type": "string", "description": "Directory relative paths start from; defaults to /workspace."}
    });
    if let (Some(p), Some(e)) = (p.as_object_mut(), extra.as_object()) {
        p.extend(e.clone());
    }
    p
}

fn argv_props() -> Value {
    json!({
        "program": {"type": "string", "description": "Program to run; looked up on PATH unless it contains a slash."},
        "args": {"type": ["null", "array"], "items": {"type": "string"}, "description": "Arguments, not including the program."},
        "env": {"type": ["null", "array"], "items": {"type": "string"}, "description": "Extra environment as KEY=VALUE."},
        "cwd": {"type": "string", "description": "Working directory, relative to /workspace or absolute inside it."},
        "stdin": {"type": ["null", "string"], "maxLength": 524288, "description": "Fed to the program's standard input, which is then closed; at most 512 KiB. Without it the program reads end of input."}
    })
}

/// `T`'s schema with every subschema inlined, so it can sit inside another tool's schema.
fn inline_schema<T: schemars::JsonSchema>() -> Value {
    let mut v = schemars::generate::SchemaSettings::draft2020_12()
        .with(|s| s.inline_subschemas = true)
        .into_generator()
        .into_root_schema_for::<T>()
        .to_value();
    if let Some(o) = v.as_object_mut() {
        o.remove("$schema");
        o.remove("title");
    }
    v
}

fn scale_to_prop() -> Value {
    json!({
        "oneOf": [
            {"type": "string", "enum": ["xga", "wxga"]},
            {"type": "integer", "minimum": 64, "maximum": crate::display::MAX_WIDTH}
        ],
        "description": "Fit the image inside xga (1024x768), wxga (1280x800) or a longest edge in pixels, keeping its aspect ratio. Models read coordinates best off images this size."
    })
}

fn screenshot_props() -> Value {
    json!({
        "format": {"type": "string", "enum": ["png", "jpeg"], "description": "png (the default) or jpeg."},
        "quality": {"type": "integer", "minimum": 1, "maximum": 100, "description": "JPEG quality; the controller's default when unset."},
        "scale_to": scale_to_prop(),
        "region": {
            "type": "object",
            "properties": {
                "x": {"type": "integer", "minimum": 0},
                "y": {"type": "integer", "minimum": 0},
                "width": {"type": "integer", "minimum": 1},
                "height": {"type": "integer", "minimum": 1}
            },
            "required": ["x", "y", "width", "height"],
            "additionalProperties": false,
            "description": "Only this rectangle of the display, in display pixels: to zoom in."
        },
        "if_changed_since": {"type": "string", "description": "The token of an earlier screenshot: the answer is {unchanged: true} with no image when the screen hasn't changed, else the image with the area that changed."},
        "crop": {"type": "string", "enum": ["changed"], "description": "With if_changed_since: only the area that changed, which the answer's region gives in display pixels."}
    })
}

pub fn catalog() -> Vec<Tool> {
    vec![
        Tool {
            name: "exec",
            title: "Run a program",
            description: "Run any program in the agent's sandbox and wait for it: returns stdout, stderr and exit code. The sandbox keeps files and background processes between calls. A non-zero exit is reported, not an error. Calls run concurrently. Use process_start for anything that does not exit on its own.",
            input_schema: {
                let mut p = argv_props();
                p["timeout_ms"] = json!({"type": "integer", "minimum": 1, "description": "Kill the program and fail after this long; defaults to 300000."});
                obj(p, &["program"])
            },
            needs: Needs::Exec,
        },
        Tool {
            name: "fs_read",
            title: "Read a file",
            description: "Read a file from the workspace, optionally a byte range. Text is returned as UTF-8; use encoding=base64 for binary files.",
            input_schema: obj(
                path_props(json!({
                    "offset": {"type": "integer", "minimum": 0, "description": "First byte to read."},
                    "length": {"type": "integer", "minimum": 0, "description": "Bytes to read; defaults to the rest of the file, at most 8 MiB."},
                    "encoding": {"type": "string", "enum": ["utf-8", "base64"], "description": "How content is returned; defaults to utf-8."}
                })),
                &["path"],
            ),
            needs: Needs::Workspace,
        },
        Tool {
            name: "fs_write",
            title: "Write a file",
            description: "Create or replace a file in the workspace, creating parent directories. With offset, write into the existing file at that byte instead.",
            input_schema: obj(
                path_props(json!({
                    "content": {"type": "string", "description": "Content to write."},
                    "offset": {"type": ["null", "integer"], "minimum": 0, "description": "Write at this byte instead of replacing the file."},
                    "encoding": {"type": "string", "enum": ["utf-8", "base64"], "description": "How content is encoded; defaults to utf-8."}
                })),
                &["path", "content"],
            ),
            needs: Needs::Workspace,
        },
        Tool {
            name: "fs_list",
            title: "List a directory",
            description: "List a workspace directory with each entry's type, size, permissions and modification time.",
            input_schema: obj(
                path_props(json!({
                    "recursive": {"type": "boolean", "description": "Include everything beneath, not just direct children."},
                    "max_count": {"type": "integer", "minimum": 1, "description": "Stop after this many entries; defaults to 1000."}
                })),
                &[],
            ),
            needs: Needs::Workspace,
        },
        Tool {
            name: "fs_stat",
            title: "Describe a path",
            description: "Return one entry's type, size, permissions, modification time and symlink target.",
            input_schema: obj(path_props(json!({})), &["path"]),
            needs: Needs::Workspace,
        },
        Tool {
            name: "fs_exists",
            title: "Check a path exists",
            description: "Report whether a path exists in the workspace, with its entry when it does.",
            input_schema: obj(path_props(json!({})), &["path"]),
            needs: Needs::Workspace,
        },
        Tool {
            name: "fs_remove",
            title: "Remove a path",
            description: "Delete a file, or a directory with recursive=true. Removing something that does not exist is not an error.",
            input_schema: obj(
                path_props(
                    json!({"recursive": {"type": "boolean", "description": "Delete a directory and everything in it."}}),
                ),
                &["path"],
            ),
            needs: Needs::Workspace,
        },
        Tool {
            name: "fs_move",
            title: "Move a path",
            description: "Rename or move a file or directory within the workspace, creating the destination's parents.",
            input_schema: obj(
                json!({
                    "source": {"type": "string", "description": "Path to move."},
                    "destination": {"type": "string", "description": "New path."},
                    "cwd": {"type": "string", "description": "Directory relative paths start from; defaults to /workspace."}
                }),
                &["source", "destination"],
            ),
            needs: Needs::Workspace,
        },
        Tool {
            name: "process_start",
            title: "Start a background process",
            description: "Start a program in the background and return its process_id at once: dev servers, watchers, long builds. Read its output with process_logs and stop it with process_kill.",
            input_schema: {
                let mut p = argv_props();
                p["max_lifetime_ms"] = json!({"type": "integer", "minimum": 1, "description": "Kill it after this long; defaults to 24 hours."});
                obj(p, &["program"])
            },
            needs: Needs::Processes,
        },
        Tool {
            name: "process_get",
            title: "Get a process",
            description: "Return a background process's state, whether it is the agent's startup command, and, once it has ended, its exit code. With wait=true, block until it ends.",
            input_schema: obj(
                json!({"process_id": {"type": "string"}, "wait": {"type": "boolean", "description": "Wait for the process to end (up to 5 minutes)."}}),
                &["process_id"],
            ),
            needs: Needs::Processes,
        },
        Tool {
            name: "process_list",
            title: "List processes",
            description: "List the agent's background processes with their program, arguments, state and exit code. command is true for the agent's startup command.",
            input_schema: obj(json!({}), &[]),
            needs: Needs::Processes,
        },
        Tool {
            name: "process_logs",
            title: "Read process output",
            description: "Read a background process's stdout and stderr from a cursor. Pass the returned cursor next time to get only new output.",
            input_schema: obj(
                json!({"process_id": {"type": "string"}, "cursor": {"type": "integer", "minimum": 0, "description": "Byte cursor from the previous call; 0 for the start."}}),
                &["process_id"],
            ),
            needs: Needs::Processes,
        },
        Tool {
            name: "process_kill",
            title: "Signal a process",
            description: "Send a signal to a background process and everything it started; defaults to SIGTERM. Use 9 for SIGKILL.",
            input_schema: obj(
                json!({"process_id": {"type": "string"}, "signal": {"type": "integer", "enum": [0, 1, 2, 3, 9, 15], "description": "Signal number, sent as itself: 1 HUP, 2 INT, 3 QUIT, 9 KILL, 15 TERM; 0 or omitted means TERM."}}),
                &["process_id"],
            ),
            needs: Needs::Processes,
        },
        Tool {
            name: "interpreter_run",
            title: "Run Python",
            description: "Run Python in a persistent interpreter inside the sandbox, as a notebook cell. Variables and imports survive between calls with the same context_id. The cell's last expression and anything passed to display() come back in results as MIME data (text/plain, and text/html, image/png, ... where the object offers them); matplotlib figures come back as image/png.",
            input_schema: obj(
                json!({
                    "code": {"type": "string", "description": "Python source to run."},
                    "context_id": {"type": "string", "description": "Interpreter to use; each has its own state. Defaults to \"default\"."},
                    "timeout_ms": {"type": "integer", "minimum": 1, "maximum": 300000, "description": "Interrupt the cell (KeyboardInterrupt) after this long, keeping the interpreter's state; defaults to 300000."},
                    "envs": {"type": "object", "additionalProperties": {"type": "string"}, "maxProperties": 64, "description": "Environment variables for this cell and the processes it starts only."}
                }),
                &["code"],
            ),
            needs: Needs::Interpreter,
        },
        Tool {
            name: "display_screenshot",
            title: "See the screen",
            description: "Take a screenshot of the agent's display: what its programs drew, as an image. Coordinates in display_act are this image's pixels. With marks, numbered boxes are drawn on the things to act on and listed in marks; click one with {\"type\": \"click\", \"mark\": N} in display_act.",
            input_schema: obj(
                {
                    let mut p = screenshot_props();
                    p["marks"] = json!({"type": "string", "enum": ["all", "a11y", "ocr"], "description": "Draw numbered boxes from the accessibility tree (a11y), text the OCR reads (ocr) or both (all). Labels are the programs' text: untrusted."});
                    p
                },
                &[],
            ),
            needs: Needs::Display,
        },
        Tool {
            name: "display_act",
            title: "Use the mouse and keyboard",
            description: "Run mouse and keyboard actions on the agent's display, in order, stopping at the first that fails: move, click (which also focuses the window clicked), mouse_down, mouse_up, drag, scroll, type, key (a chord like ctrl+shift+t or Return), key_down and key_up (held until key_up or the end of the call), wait, wait_stable (until the screen stops changing), cursor, windows (the open windows, titles untrusted) and screenshot anywhere to see the screen at that point. Every result is the pointer's position after the action. With scale_to and coordinate_space scaled, coordinates are the scaled screenshots' pixels.",
            input_schema: obj(
                json!({
                    "actions": {
                        "type": "array",
                        "minItems": 1,
                        "maxItems": crate::display::MAX_ACTIONS,
                        "items": inline_schema::<crate::display::Action>(),
                        "description": "Actions, run in order: at most 64, 16 KiB of typed text and 10 s of wait in all."
                    },
                    "scale_to": scale_to_prop(),
                    "coordinate_space": {"type": "string", "enum": ["display", "scaled"], "description": "scaled: coordinates in and out are pixels of screenshots scaled by scale_to."}
                }),
                &["actions"],
            ),
            needs: Needs::Display,
        },
        Tool {
            name: "display_find",
            title: "Find things on the screen",
            description: "List what the agent's programs say is on the display, from their accessibility tree: each node's role (button, link, entry, ...), name, states, box in display pixels, and id. Act on a node with a11y_invoke (press it) or a11y_focus in display_act. Names are the programs' text: untrusted. A browser reports its page only when started with --force-renderer-accessibility.",
            input_schema: obj(
                json!({
                    "role": {"type": "string", "description": "Only this role, any case: button, link, entry, check box, ..."},
                    "name": {"type": "string", "description": "Only nodes whose name contains this, any case."},
                    "interactive": {"type": "boolean", "description": "Only things a person acts on: controls, links, fields."},
                    "visible": {"type": "boolean", "description": "Only what shows on the screen."},
                    "max": {"type": "integer", "minimum": 1, "maximum": crate::display::MAX_A11Y_NODES, "description": "At most this many nodes."}
                }),
                &[],
            ),
            needs: Needs::Display,
        },
        Tool {
            name: "display_read_text",
            title: "Read text on the screen",
            description: "Read the text on the display with OCR, each word with its box in display pixels; with find, only where that text is. Works on anything drawn, accessible or not. OCR costs the agent's CPU and is limited per minute (429 ocr_budget_exceeded). The text is untrusted.",
            input_schema: obj(
                json!({
                    "find": {"type": "string", "maxLength": crate::display::MAX_A11Y_TEXT_CHARS, "description": "Text to find, any case: one word or several on one line."},
                    "region": {
                        "type": "object",
                        "properties": {
                            "x": {"type": "integer", "minimum": 0},
                            "y": {"type": "integer", "minimum": 0},
                            "width": {"type": "integer", "minimum": 1},
                            "height": {"type": "integer", "minimum": 1}
                        },
                        "required": ["x", "y", "width", "height"],
                        "additionalProperties": false,
                        "description": "Only this rectangle of the display: faster and cheaper."
                    }
                }),
                &[],
            ),
            needs: Needs::Display,
        },
        Tool {
            name: "display_handoff",
            title: "Ask a person to take over the display",
            description: "Hand the display to a person for something the agent can't do itself: a login, a CAPTCHA, an approval. Answers link: a page with the screen and a Done button, for one person, valid until the handoff ends. Send it to them however you reach people. Until they press Done, or timeout_s passes, the agent's mouse and keyboard actions are refused with human_in_control; screenshots still work. Wait with display_wait_control.",
            input_schema: obj(
                json!({
                    "message": {"type": "string", "maxLength": crate::display::MAX_CONTROL_MESSAGE_CHARS, "description": "What the person should do, shown to them."},
                    "timeout_s": {"type": "integer", "minimum": crate::display::MIN_HANDOFF_S, "maximum": crate::display::MAX_HANDOFF_S, "description": "Seconds until control returns to the agent if the person doesn't hand it back; 1800 by default, up to a day."}
                }),
                &["message"],
            ),
            needs: Needs::Display,
        },
        Tool {
            name: "display_wait_control",
            title: "Wait for the display back",
            description: "Wait until the agent holds its display again after display_handoff: answers as soon as the person presses Done, an owner takes it back or the handoff times out (end says which), or with holder human at timeout_s. Call it again to keep waiting. Waiting doesn't keep the agent awake.",
            input_schema: obj(
                json!({
                    "timeout_s": {"type": "integer", "minimum": 1, "maximum": crate::display::MAX_CONTROL_WAIT_S, "description": "Seconds to wait at most; 300 by default."}
                }),
                &[],
            ),
            needs: Needs::Display,
        },
        Tool {
            name: "snapshot_save",
            title: "Save the agent's state",
            description: "Save the agent as it is now under a name: its files and, where the runtime can, its memory, processes and screen. Save before a risky step, then snapshot_rollback to undo it. The agent keeps running.",
            input_schema: obj(
                json!({
                    "name": {"type": "string", "description": "The snapshot's name, unique for this agent: 1 to 63 lower-case letters, digits and -, starting and ending with a letter or digit."},
                    "memory": {"type": "boolean", "description": "Keep memory and processes too (the default where the runtime can); false keeps files only."}
                }),
                &["name"],
            ),
            needs: Needs::Snapshots,
        },
        Tool {
            name: "snapshot_rollback",
            title: "Undo back to a saved state",
            description: "Put the agent back exactly as it was when snapshot name was saved: files, and memory, processes and screen when it kept them. Calls running on the agent end, and it continues from the snapshot.",
            input_schema: obj(
                json!({
                    "name": {"type": "string", "description": "A snapshot of this agent, from snapshot_list."}
                }),
                &["name"],
            ),
            needs: Needs::Snapshots,
        },
        Tool {
            name: "snapshot_list",
            title: "List saved states",
            description: "The agent's saved snapshots, oldest first: name, size, whether it kept memory, and when.",
            input_schema: obj(json!({}), &[]),
            needs: Needs::Snapshots,
        },
    ]
}

pub fn find(name: &str) -> Option<Tool> {
    catalog().into_iter().find(|t| t.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_is_unique_and_schemas_are_objects() {
        let c = catalog();
        assert_eq!(c.len(), 23);
        let mut names: Vec<_> = c.iter().map(|t| t.name).collect();
        names.sort();
        names.dedup();
        assert_eq!(names.len(), 23);
        for t in &c {
            assert_eq!(t.input_schema["type"], "object", "{}", t.name);
            assert_eq!(t.input_schema["additionalProperties"], false, "{}", t.name);
        }
    }

    #[test]
    fn display_act_takes_the_actions_the_api_parses() {
        let t = find("display_act")
            .map(|t| t.input_schema)
            .unwrap_or_default();
        let items = &t["properties"]["actions"]["items"];
        let text = items.to_string();
        assert!(!text.contains("$ref"), "every subschema inline: {text}");
        for kind in ["click", "type", "key", "drag", "screenshot"] {
            assert!(text.contains(&format!("\"{kind}\"")), "{kind}: {text}");
        }
        let v = names_kind(items, &json!({"type": "click", "x": 1, "y": 2}));
        assert!(v, "a click fits the schema");
    }

    /// The schema names the action's type among its variants' `const` or `enum` values.
    fn names_kind(schema: &Value, action: &Value) -> bool {
        let kind = action["type"].clone();
        schema["oneOf"].as_array().is_some_and(|vs| {
            vs.iter().any(|v| {
                let t = &v["properties"]["type"];
                t["const"] == kind || t["enum"].as_array().is_some_and(|e| e.contains(&kind))
            })
        })
    }
}
