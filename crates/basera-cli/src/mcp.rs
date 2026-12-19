//! `basera mcp`: the agent tools over the Model Context Protocol on stdin/stdout, one JSON-RPC
//! message per line. `claude mcp add basera -- basera mcp` is all a client needs.

use crate::agent;
use crate::client::Client;
use anyhow::Result;
use hyper::Method;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const KNOWN_VERSIONS: &[&str] = &["2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"];
const PREFERRED: &str = "2025-06-18";

pub async fn serve(client: Client, agent_name: String) -> Result<()> {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut out = tokio::io::stdout();
    let mut ready = false;
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let msg: Value = match serde_json::from_str(&line) {
            Ok(m) => m,
            Err(e) => {
                write(&mut out, &json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32700, "message": format!("parse error: {e}")}})).await?;
                continue;
            }
        };
        let Some(id) = msg.get("id").cloned() else {
            // Notifications (initialized, cancelled) need no reply.
            continue;
        };
        let method = msg["method"].as_str().unwrap_or("");
        let params = msg.get("params").cloned().unwrap_or(Value::Null);
        let reply = match method {
            "initialize" => {
                if !ready {
                    // Create the agent up front so the first tool call is not also a setup step.
                    if let Err(e) = agent::create(&client, &agent_name, "default", false).await {
                        eprintln!("basera mcp: {e:#}");
                    }
                    ready = true;
                }
                let asked = params["protocolVersion"].as_str().unwrap_or(PREFERRED);
                let version = if KNOWN_VERSIONS.contains(&asked) {
                    asked
                } else {
                    PREFERRED
                };
                Ok(json!({
                    "protocolVersion": version,
                    "capabilities": {"tools": {"listChanged": false}},
                    "serverInfo": {"name": "basera", "title": "Basera sandbox", "version": env!("CARGO_PKG_VERSION")},
                    "instructions": format!("Tools run inside the Basera agent \"{agent_name}\": an isolated Linux sandbox whose files persist in /workspace between calls. Any language works through exec.")
                }))
            }
            "ping" => Ok(json!({})),
            "tools/list" => list(&client, &agent_name).await,
            "tools/call" => Ok(call(&client, &agent_name, &params).await),
            other => Err((-32601, format!("method {other} not found"))),
        };
        let resp = match reply {
            Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}),
            Err((code, message)) => {
                json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
            }
        };
        write(&mut out, &resp).await?;
    }
    Ok(())
}

async fn write(out: &mut tokio::io::Stdout, v: &Value) -> Result<()> {
    let mut s = serde_json::to_string(v)?;
    s.push('\n');
    out.write_all(s.as_bytes()).await?;
    out.flush().await?;
    Ok(())
}

async fn list(client: &Client, agent: &str) -> Result<Value, (i64, String)> {
    let (_, v) = client
        .json(
            Method::GET,
            &format!("/apis/basera.dev/v1alpha1/agents/{agent}/tools"),
            None,
        )
        .await
        .map_err(|e| (-32603, format!("{e:#}")))?;
    Ok(json!({"tools": v["tools"]}))
}

/// Tool failures are results with `isError`, so the model sees the message and can react.
async fn call(client: &Client, agent_name: &str, params: &Value) -> Value {
    let name = params["name"].as_str().unwrap_or("");
    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    match agent::call(client, agent_name, name, &args).await {
        Ok(out) => result(name, out),
        Err(e) => json!({"content": [{"type": "text", "text": format!("{e:#}")}], "isError": true}),
    }
}

/// A tool's output as MCP content. A screenshot is image content the model sees, and its
/// bytes are left out of the text and structured content.
fn result(tool: &str, mut out: Value) -> Value {
    let image = match tool {
        "display_screenshot" => Some(out.clone()),
        "display_act" => out.get("image").filter(|i| !i.is_null()).cloned(),
        _ => None,
    };
    let mut content = Vec::new();
    if let Some(i) = &image {
        let target = match tool {
            "display_screenshot" => &mut out,
            _ => &mut out["image"],
        };
        if let Some(o) = target.as_object_mut() {
            o.remove("data");
        }
        let mime = match i["format"].as_str() {
            Some("jpeg") => "image/jpeg",
            _ => "image/png",
        };
        content.push(json!({"type": "image", "data": i["data"], "mimeType": mime}));
    }
    content.insert(
        0,
        json!({"type": "text", "text": serde_json::to_string_pretty(&out).unwrap_or_default()}),
    );
    json!({"content": content, "structuredContent": out, "isError": false})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn screenshots_are_image_content() {
        let r = result(
            "display_screenshot",
            json!({"format": "jpeg", "width": 2, "height": 1, "data": "/9j/"}),
        );
        assert_eq!(
            r["content"][1],
            json!({"type": "image", "data": "/9j/", "mimeType": "image/jpeg"})
        );
        assert!(r["structuredContent"].get("data").is_none());
        assert!(
            !r["content"][0]["text"]
                .as_str()
                .unwrap_or("/9j/")
                .contains("/9j/")
        );

        let r = result(
            "display_act",
            json!({"results": [{"x": 1, "y": 2}], "image": {"format": "png", "width": 2, "height": 1, "data": "iVBO"}}),
        );
        assert_eq!(r["content"][1]["mimeType"], "image/png");
        assert_eq!(r["structuredContent"]["image"]["width"], 2);
        assert!(r["structuredContent"]["image"].get("data").is_none());

        let r = result("display_act", json!({"results": []}));
        assert_eq!(
            r["content"].as_array().map(Vec::len),
            Some(1),
            "no image, text only"
        );
        let r = result("exec", json!({"stdout": "hi"}));
        assert_eq!(r["structuredContent"]["stdout"], "hi");
    }
}
