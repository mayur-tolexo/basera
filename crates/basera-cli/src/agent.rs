//! Commands that act on an agent through its tools.

use crate::client::{Client, for_each_sse};
use anyhow::{Context, Result, anyhow, bail};
use base64::Engine;
use hyper::{Method, StatusCode};
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

const AGENTS: &str = "/apis/basera.dev/v1alpha1/agents";

/// Creates the agent if it is missing. With `loud`, says so on stdout; otherwise on stderr,
/// so command output stays clean.
pub async fn create(client: &Client, agent: &str, class: &str, loud: bool) -> Result<()> {
    let body = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": agent}, "spec": {"class": class}});
    let resp = client
        .send(Method::GET, &format!("{AGENTS}/{agent}"), None)
        .await?;
    if resp.status() == StatusCode::OK {
        if loud {
            println!("agent/{agent} already exists");
        }
        return Ok(());
    }
    client
        .json(Method::PUT, &format!("{AGENTS}/{agent}"), Some(&body))
        .await?;
    if loud {
        println!("agent/{agent} created");
    } else {
        eprintln!("basera: created agent {agent} (class {class})");
    }
    Ok(())
}

pub async fn call(client: &Client, agent: &str, tool: &str, input: &Value) -> Result<Value> {
    let (_, v) = client
        .json(
            Method::POST,
            &format!("{AGENTS}/{agent}/tools/{tool}"),
            Some(input),
        )
        .await?;
    Ok(v)
}

async fn ensure(client: &Client, agent: &str) -> Result<()> {
    let resp = client
        .send(Method::GET, &format!("{AGENTS}/{agent}"), None)
        .await?;
    if resp.status() == StatusCode::NOT_FOUND {
        create(client, agent, "default", false).await?;
    }
    Ok(())
}

pub async fn exec(
    client: &Client,
    agent: &str,
    env: Vec<String>,
    cwd: Option<String>,
    timeout: u64,
    command: Vec<String>,
) -> Result<i32> {
    ensure(client, agent).await?;
    let (program, args) = command
        .split_first()
        .ok_or_else(|| anyhow!("no command given"))?;
    let input = json!({"program": program, "args": args, "env": env, "cwd": cwd, "timeout_ms": timeout * 1000});
    let resp = client
        .send(
            Method::POST,
            &format!("{AGENTS}/{agent}/tools/exec?stream=true"),
            Some(&input),
        )
        .await?;
    if !resp.status().is_success() {
        // Errors before the stream starts (unknown agent, bad input) come back as plain JSON.
        call(client, agent, "exec", &input).await?;
        bail!("daemon returned {}", resp.status());
    }
    let mut code = 0;
    let mut failure: Option<String> = None;
    for_each_sse(resp, |m| {
        match m["type"].as_str() {
            Some("stdout") => {
                let mut o = std::io::stdout().lock();
                o.write_all(m["data"].as_str().unwrap_or("").as_bytes())?;
                o.flush()?;
            }
            Some("stderr") => {
                let mut e = std::io::stderr().lock();
                e.write_all(m["data"].as_str().unwrap_or("").as_bytes())?;
                e.flush()?;
            }
            Some("result") => code = m["output"]["exit_code"].as_i64().unwrap_or(1) as i32,
            Some("error") => {
                failure = Some(format!(
                    "{} ({})",
                    m["error"]["message"].as_str().unwrap_or("failed"),
                    m["error"]["code"].as_str().unwrap_or("error")
                ))
            }
            _ => {}
        }
        Ok(())
    })
    .await?;
    if let Some(f) = failure {
        bail!(f);
    }
    Ok(code)
}

pub async fn python(
    client: &Client,
    agent: &str,
    code: Option<String>,
    file: Option<PathBuf>,
    context: &str,
) -> Result<i32> {
    ensure(client, agent).await?;
    let src = match (code, file) {
        (Some(c), _) => c,
        (None, Some(f)) => {
            std::fs::read_to_string(&f).with_context(|| format!("read {}", f.display()))?
        }
        (None, None) => {
            let mut s = String::new();
            std::io::stdin().read_to_string(&mut s)?;
            s
        }
    };
    let out = call(
        client,
        agent,
        "interpreter_run",
        &json!({"code": src, "context_id": context}),
    )
    .await?;
    print!("{}", out["stdout"].as_str().unwrap_or(""));
    eprint!("{}", out["stderr"].as_str().unwrap_or(""));
    if let Some(e) = out["error"].as_object() {
        let tb: Vec<&str> = e
            .get("traceback")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        eprintln!("{}", tb.join("\n"));
        return Ok(1);
    }
    if out["end_reason"] == "timeout" {
        eprintln!("basera: the interpreter timed out and was reset");
        return Ok(124);
    }
    Ok(0)
}

/// `agent:path` names a path in an agent's workspace; anything else is local.
fn split_remote(s: &str) -> Option<(&str, &str)> {
    let (a, p) = s.split_once(':')?;
    let local_looking =
        a.is_empty() || a.contains('/') || a.contains('.') || (a.len() == 1 && cfg!(windows));
    (!local_looking).then_some((a, p))
}

pub async fn cp(client: &Client, source: &str, destination: &str) -> Result<()> {
    let b64 = base64::engine::general_purpose::STANDARD;
    match (split_remote(source), split_remote(destination)) {
        (None, Some((agent, path))) => {
            ensure(client, agent).await?;
            let data = std::fs::read(source).with_context(|| format!("read {source}"))?;
            let path = if path.is_empty() || path.ends_with('/') {
                format!(
                    "{path}{}",
                    Path::new(source)
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("file")
                )
            } else {
                path.to_string()
            };
            let out = call(
                client,
                agent,
                "fs_write",
                &json!({"path": path, "content": b64.encode(&data), "encoding": "base64"}),
            )
            .await?;
            eprintln!("{} bytes -> {agent}:{path}", out["bytes_written"]);
        }
        (Some((agent, path)), None) => {
            let mut data = vec![];
            let mut offset = 0u64;
            loop {
                let out = call(
                    client,
                    agent,
                    "fs_read",
                    &json!({"path": path, "offset": offset, "encoding": "base64"}),
                )
                .await?;
                let chunk = b64
                    .decode(out["content"].as_str().unwrap_or(""))
                    .context("decode file content")?;
                offset += chunk.len() as u64;
                data.extend(chunk);
                if out["eof"].as_bool().unwrap_or(true) {
                    break;
                }
            }
            let dst = PathBuf::from(destination);
            let dst = if dst.is_dir() {
                dst.join(Path::new(path).file_name().unwrap_or_default())
            } else {
                dst
            };
            std::fs::write(&dst, &data).with_context(|| format!("write {}", dst.display()))?;
            eprintln!("{agent}:{path} -> {} ({} bytes)", dst.display(), data.len());
        }
        (Some(_), Some(_)) => {
            bail!("copying between two agents is not supported; copy through this machine")
        }
        (None, None) => bail!("one side must be AGENT:PATH, e.g. `basera cp app.py demo:app.py`"),
    }
    Ok(())
}

pub async fn ps(client: &Client, agent: &str) -> Result<()> {
    let out = call(client, agent, "process_list", &json!({})).await?;
    println!("{:<12} {:<9} {:<6} COMMAND", "ID", "STATE", "EXIT");
    for p in out["processes"].as_array().cloned().unwrap_or_default() {
        let args: Vec<&str> = p["args"]
            .as_array()
            .map(|a| a.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        println!(
            "{:<12} {:<9} {:<6} {} {}",
            p["process_id"].as_str().unwrap_or("?"),
            p["state"].as_str().unwrap_or("?"),
            p["exit_code"]
                .as_i64()
                .map(|c| c.to_string())
                .unwrap_or_else(|| "-".into()),
            p["name"].as_str().unwrap_or(""),
            args.join(" ")
        );
    }
    Ok(())
}

pub async fn start(client: &Client, agent: &str, command: Vec<String>) -> Result<()> {
    ensure(client, agent).await?;
    let (program, args) = command
        .split_first()
        .ok_or_else(|| anyhow!("no command given"))?;
    let out = call(
        client,
        agent,
        "process_start",
        &json!({"program": program, "args": args}),
    )
    .await?;
    println!("{}", out["process_id"].as_str().unwrap_or("?"));
    Ok(())
}

pub async fn logs(client: &Client, agent: &str, process: &str, follow: bool) -> Result<()> {
    let mut cursor = 0;
    loop {
        let out = call(
            client,
            agent,
            "process_logs",
            &json!({"process_id": process, "cursor": cursor}),
        )
        .await?;
        for e in out["entries"].as_array().cloned().unwrap_or_default() {
            let data = e["data"].as_str().unwrap_or("");
            if e["stream"] == "stderr" {
                eprint!("{data}");
            } else {
                print!("{data}");
            }
        }
        std::io::stdout().flush()?;
        cursor = out["cursor"].as_u64().unwrap_or(cursor);
        if !follow || out["state"] != "running" {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    }
}

pub async fn kill(client: &Client, agent: &str, process: &str, signal: i32) -> Result<()> {
    let out = call(
        client,
        agent,
        "process_kill",
        &json!({"process_id": process, "signal": signal}),
    )
    .await?;
    if out["signalled"] == true {
        println!("signalled {process}");
    } else {
        println!("{process} was not running");
    }
    Ok(())
}

pub async fn tool(client: &Client, agent: &str, tool: &str, input: &str) -> Result<()> {
    let input: Value = serde_json::from_str(input).context("input must be JSON")?;
    ensure(client, agent).await?;
    let out = call(client, agent, tool, &input).await?;
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_paths() {
        assert_eq!(split_remote("demo:app.py"), Some(("demo", "app.py")));
        assert_eq!(split_remote("demo:"), Some(("demo", "")));
        assert_eq!(split_remote("./demo:x"), None);
        assert_eq!(split_remote("app.py"), None);
        assert_eq!(split_remote("file.tar:gz"), None);
    }
}
