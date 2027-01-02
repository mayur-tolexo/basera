//! Commands that act on an agent through its tools.

use crate::client::{Client, for_each_line};
use crate::commands::printable;
use anyhow::{Context, Result, anyhow, bail};
use base64::Engine;
use basera_api::fork_spec;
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

pub(crate) async fn ensure(client: &Client, agent: &str) -> Result<()> {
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
    // Ending this process ends the request, and the daemon kills the program with it.
    stream_events(client, &format!("{AGENTS}/{agent}/exec"), &input).await
}

/// Prints an exec or logs stream's output and returns its exit code.
async fn stream_events(client: &Client, path: &str, input: &serde_json::Value) -> Result<i32> {
    let resp = client.send(Method::POST, path, Some(input)).await?;
    if !resp.status().is_success() {
        // Errors before the stream starts (unknown agent, bad input) come back as plain JSON.
        let status = resp.status();
        let bytes = http_body_util::BodyExt::collect(resp.into_body())
            .await?
            .to_bytes();
        match serde_json::from_slice::<basera_api::ApiError>(&bytes) {
            Ok(e) => bail!("{} ({})", e.message, e.code),
            Err(_) => bail!("daemon returned {status}"),
        }
    }
    let mut code = 0;
    let mut failure: Option<String> = None;
    let b64 = base64::engine::general_purpose::STANDARD;
    for_each_line(resp, |m| {
        if let Some(d) = m["stdout"].as_str() {
            let mut o = std::io::stdout().lock();
            o.write_all(&b64.decode(d).unwrap_or_default())?;
            o.flush()?;
        } else if let Some(d) = m["stderr"].as_str() {
            let mut e = std::io::stderr().lock();
            e.write_all(&b64.decode(d).unwrap_or_default())?;
            e.flush()?;
        } else if let Some(c) = m["exit"].as_i64() {
            code = c as i32;
        } else if m["error"].is_object() {
            failure = Some(format!(
                "{} ({})",
                m["error"]["message"].as_str().unwrap_or("failed"),
                m["error"]["code"].as_str().unwrap_or("error")
            ));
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
    // What the cell showed, as a REPL prints it: the text form of each value.
    for r in out["results"].as_array().into_iter().flatten() {
        if let Some(t) = r["data"]["text/plain"].as_str() {
            println!("{t}");
        }
    }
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
        eprintln!("basera: the cell ran past its timeout");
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
            printable(p["name"].as_str().unwrap_or("")),
            printable(&args.join(" "))
        );
    }
    Ok(())
}

pub async fn ports(client: &Client, agent: &str, action: Option<crate::PortsAction>) -> Result<()> {
    use crate::PortsAction;
    let path = format!("{AGENTS}/{agent}/ports");
    let show = |p: &Value| {
        let slug = p["slug"].as_str().unwrap_or("-");
        let url = p["url"].as_str().unwrap_or("-");
        let public = if p["public"] == true { "yes" } else { "no" };
        println!(
            "{:<6} {:<40} {:<7} {url}",
            p["port"].to_string(),
            slug,
            public
        );
    };
    match action.unwrap_or(PortsAction::Ls) {
        PortsAction::Ls => {
            let (_, v) = client.json(Method::GET, &path, None).await?;
            println!("{:<6} {:<40} {:<7} URL", "PORT", "SLUG", "PUBLIC");
            for p in v["items"].as_array().cloned().unwrap_or_default() {
                show(&p);
            }
        }
        PortsAction::Expose { port, slug, public } => {
            ensure(client, agent).await?;
            let mut entry = json!({"port": port});
            if let Some(slug) = slug {
                entry["slug"] = json!(slug);
            }
            if public {
                entry["public"] = json!(true);
            }
            edit_ports(client, agent, |ports| {
                ports.retain(|p| p["port"] != port);
                ports.push(entry);
                Ok(())
            })
            .await?;
            let (_, v) = client.json(Method::GET, &path, None).await?;
            let p = v["items"]
                .as_array()
                .and_then(|i| i.iter().find(|p| p["port"] == port))
                .cloned()
                .unwrap_or_default();
            match p["url"].as_str() {
                Some(url) => println!("{url}"),
                None => println!(
                    "port {port} exposed as {}; with no preview domain set, reach it at {path}/{port}/proxy/",
                    p["slug"].as_str().unwrap_or("?")
                ),
            }
        }
        PortsAction::Rm { port } => {
            edit_ports(client, agent, |ports| {
                let before = ports.len();
                ports.retain(|p| p["port"] != port);
                if ports.len() == before {
                    bail!("port {port} is not exposed");
                }
                Ok(())
            })
            .await?;
            println!("port {port} no longer exposed");
        }
    }
    Ok(())
}

/// The actions `basera display act` was given: a JSON list, or an object holding one.
fn display_actions(text: &str) -> Result<Value> {
    let v: Value = serde_json::from_str(text).context("actions must be JSON")?;
    match v {
        Value::Array(_) => Ok(json!({ "actions": v })),
        Value::Object(ref o) if o.contains_key("actions") => Ok(v),
        _ => bail!("give a list of actions, or {{\"actions\": [...]}}"),
    }
}

/// Keeps a query value to the characters the daemon reads (letters, digits, `,`): anything
/// else is dropped rather than passed through.
fn query_value(v: &str) -> String {
    v.chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == ',')
        .collect()
}

/// Writes `bytes` to `path`, or to stdout for `-`.
fn write_out(path: &Path, bytes: &[u8]) -> Result<()> {
    if path == Path::new("-") {
        let mut out = std::io::stdout().lock();
        out.write_all(bytes)?;
        return Ok(out.flush()?);
    }
    std::fs::write(path, bytes).with_context(|| format!("write {}", path.display()))
}

/// A GET's body, or the API error it answered with.
async fn fetch(client: &Client, path: &str) -> Result<Vec<u8>> {
    let resp = client.send(Method::GET, path, None).await?;
    let status = resp.status();
    let bytes = http_body_util::BodyExt::collect(resp.into_body())
        .await?
        .to_bytes();
    if !status.is_success() {
        match serde_json::from_slice::<basera_api::ApiError>(&bytes) {
            Ok(e) => bail!("{} ({})", e.message, e.code),
            Err(_) => bail!("daemon returned {status}"),
        }
    }
    Ok(bytes.to_vec())
}

/// Seconds in `10m`, `90s`, `1h` or a plain number of seconds.
fn humantime_secs(s: &str) -> Option<u64> {
    let (n, unit) = s.trim().split_at(
        s.trim()
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(s.trim().len()),
    );
    let n: u64 = n.parse().ok()?;
    Some(match unit {
        "" | "s" => n,
        "m" => n * 60,
        "h" => n * 3600,
        _ => return None,
    })
}

/// `basera recording AGENT [ls|export]`.
pub async fn recording(
    client: &Client,
    agent: &str,
    uid: Option<&str>,
    action: Option<crate::RecordingAction>,
) -> Result<()> {
    let base = format!("{AGENTS}/{agent}/recording");
    let with_uid = |q: &str| match uid {
        Some(u) => format!(
            "{q}{}uid={}",
            if q.contains('?') { '&' } else { '?' },
            query_value(u)
        ),
        None => q.to_owned(),
    };
    match action.unwrap_or(crate::RecordingAction::Ls { limit: 100 }) {
        crate::RecordingAction::Ls { limit } => {
            let (_, r) = client
                .json(
                    Method::GET,
                    &with_uid(&format!("{base}?limit={limit}")),
                    None,
                )
                .await?;
            for s in r["items"].as_array().into_iter().flatten() {
                let kinds = s["actions"]
                    .as_object()
                    .map(|m| {
                        m.iter()
                            .map(|(k, v)| format!("{k}x{v}"))
                            .collect::<Vec<_>>()
                            .join(" ")
                    })
                    .unwrap_or_default();
                println!(
                    "{}  {:>5} ms  {:4}  {}  {}{}",
                    s["at"].as_str().unwrap_or_default(),
                    s["duration_ms"],
                    s["via"].as_str().unwrap_or_default(),
                    s["principal"].as_str().unwrap_or_default(),
                    kinds,
                    if s["ok"] == true { "" } else { "  (failed)" }
                );
            }
        }
        crate::RecordingAction::Export { output } => {
            write_out(
                &output,
                &fetch(client, &with_uid(&format!("{base}/export"))).await?,
            )?;
        }
    }
    Ok(())
}

pub async fn display(
    client: &Client,
    agent: &str,
    action: Option<crate::DisplayAction>,
) -> Result<()> {
    use crate::DisplayAction;
    let path = format!("{AGENTS}/{agent}/display");
    match action.unwrap_or(DisplayAction::Status) {
        DisplayAction::Status => {
            let (_, s) = client.json(Method::GET, &path, None).await?;
            if s["enabled"] != true {
                println!("{agent} has no display");
                return Ok(());
            }
            let ready = if s["ready"] == true {
                "ready"
            } else {
                "not ready"
            };
            println!(
                "{}x{} {ready}, {} restarts",
                s["width"], s["height"], s["restarts"]
            );
            if let Some(e) = s["error"].as_str() {
                println!("{e}");
            }
        }
        DisplayAction::Windows => {
            let (_, w) = client
                .json(Method::GET, &format!("{path}/windows"), None)
                .await?;
            for win in w["windows"].as_array().into_iter().flatten() {
                println!(
                    "{}{}x{}+{}+{}  {}",
                    if win["focused"] == true { "* " } else { "  " },
                    win["width"],
                    win["height"],
                    win["x"],
                    win["y"],
                    printable(win["title"].as_str().unwrap_or_default())
                );
            }
        }
        DisplayAction::Find {
            role,
            name,
            interactive,
            visible,
        } => {
            let mut q = format!("{path}/a11y?interactive={interactive}&visible={visible}");
            for (k, v) in [("role", role), ("name", name)] {
                if let Some(v) = v {
                    q.push_str(&format!("&{k}={}", query_value(&v)));
                }
            }
            let (_, t) = client.json(Method::GET, &q, None).await?;
            for n in t["nodes"].as_array().into_iter().flatten() {
                let r = &n["rect"];
                let at = if r.is_null() {
                    "-".to_owned()
                } else {
                    format!("{}x{}+{}+{}", r["width"], r["height"], r["x"], r["y"])
                };
                println!(
                    "{:<14} {:<40} {:<16} {}",
                    printable(n["role"].as_str().unwrap_or_default()),
                    printable(n["name"].as_str().unwrap_or_default()),
                    at,
                    n["id"].as_str().unwrap_or_default()
                );
            }
            if t["truncated"] == true {
                eprintln!("(stopped at a limit; narrow the query)");
            }
        }
        DisplayAction::Text { find, region } => {
            let mut q = format!("{path}/text");
            let mut sep = '?';
            for (k, v) in [("find", find), ("region", region)] {
                if let Some(v) = v {
                    q.push_str(&format!("{sep}{k}={}", query_value(&v)));
                    sep = '&';
                }
            }
            let (_, o) = client.json(Method::GET, &q, None).await?;
            for m in o["matches"].as_array().into_iter().flatten() {
                let r = &m["rect"];
                println!(
                    "{}x{}+{}+{}  {}",
                    r["width"],
                    r["height"],
                    r["x"],
                    r["y"],
                    printable(m["text"].as_str().unwrap_or_default())
                );
            }
            eprintln!("({} ms of CPU)", o["cpu_ms"]);
        }
        DisplayAction::Marks {
            output,
            from,
            scale_to,
        } => {
            let mut q = format!("{path}/marks?from={}", query_value(&from));
            if let Some(s) = scale_to {
                q.push_str(&format!("&scale_to={}", query_value(&s)));
            }
            let (_, img) = client.json(Method::GET, &q, None).await?;
            let data = img["data"].as_str().unwrap_or_default();
            write_out(
                &output,
                &base64::engine::general_purpose::STANDARD.decode(data)?,
            )?;
            for m in img["marks"].as_array().into_iter().flatten() {
                println!(
                    "{:>3}  {:<5} {:<14} {}",
                    m["id"],
                    m["source"].as_str().unwrap_or_default(),
                    printable(m["role"].as_str().unwrap_or_default()),
                    printable(m["label"].as_str().unwrap_or_default())
                );
            }
        }
        DisplayAction::Screenshot {
            output,
            format,
            quality,
            scale_to,
            region,
        } => {
            let format = match format {
                crate::ImageKind::Png => "png",
                crate::ImageKind::Jpeg => "jpeg",
            };
            let mut q = format!("{path}/screenshot?format={format}");
            if let Some(n) = quality {
                q.push_str(&format!("&quality={n}"));
            }
            for (k, v) in [("scale_to", scale_to), ("region", region)] {
                if let Some(v) = v {
                    q.push_str(&format!("&{k}={}", query_value(&v)));
                }
            }
            write_out(&output, &fetch(client, &q).await?)?;
        }
        DisplayAction::Control {
            holder,
            message,
            timeout,
        } => {
            let c = match holder {
                None => {
                    client
                        .json(Method::GET, &format!("{path}/control"), None)
                        .await?
                        .1
                }
                Some(h) => {
                    let holder = match h {
                        crate::HolderKind::Shared => "shared",
                        crate::HolderKind::Agent => "agent",
                        crate::HolderKind::Human => "human",
                    };
                    let mut body = json!({"holder": holder});
                    if let Some(m) = message {
                        body["message"] = json!(m);
                    }
                    if let Some(t) = timeout {
                        let d = humantime_secs(&t).with_context(|| {
                            format!("--timeout {t:?} is not a duration like 10m")
                        })?;
                        body["timeout_s"] = json!(d);
                    }
                    client
                        .json(Method::POST, &format!("{path}/control"), Some(&body))
                        .await?
                        .1
                }
            };
            let mut line = c["holder"].as_str().unwrap_or("agent").to_owned();
            for (k, label) in [("by", "by"), ("until", "until"), ("message", "")] {
                if let Some(v) = c[k].as_str() {
                    line.push_str(&if label.is_empty() {
                        format!(": {v}")
                    } else {
                        format!(" {label} {v}")
                    });
                }
            }
            println!("{line}");
            if let Some(l) = c["link"].as_str() {
                println!("link: {l}");
            }
        }
        DisplayAction::Wait { timeout } => {
            let total = humantime_secs(&timeout)
                .with_context(|| format!("--timeout {timeout:?} is not a duration like 10m"))?;
            let until = std::time::Instant::now() + std::time::Duration::from_secs(total);
            loop {
                let left = until
                    .saturating_duration_since(std::time::Instant::now())
                    .as_secs()
                    .clamp(1, 300);
                let (_, c) = client
                    .json(
                        Method::GET,
                        &format!("{path}/control/wait?timeout_s={left}"),
                        None,
                    )
                    .await?;
                if c["holder"] != "human" {
                    println!(
                        "{}{}",
                        c["holder"].as_str().unwrap_or("agent"),
                        c["end"]
                            .as_str()
                            .map(|e| format!(" ({e})"))
                            .unwrap_or_default()
                    );
                    break;
                }
                if std::time::Instant::now() >= until {
                    anyhow::bail!("a person still has the display");
                }
            }
        }
        DisplayAction::Act {
            actions,
            file,
            output,
        } => {
            let text = match (actions, file) {
                (Some(a), _) => a,
                (None, Some(f)) => {
                    std::fs::read_to_string(&f).with_context(|| format!("read {}", f.display()))?
                }
                (None, None) => {
                    let mut s = String::new();
                    std::io::stdin().read_to_string(&mut s)?;
                    s
                }
            };
            let body = display_actions(&text)?;
            let (_, mut r) = client
                .json(Method::POST, &format!("{path}/actions"), Some(&body))
                .await?;
            if let Some(data) = r["image"]["data"].as_str() {
                let bytes = base64::engine::general_purpose::STANDARD.decode(data)?;
                if let Some(out) = &output {
                    write_out(out, &bytes)?;
                }
                r["image"]["data"] = json!(format!("<{} bytes>", bytes.len()));
            }
            println!("{}", serde_json::to_string_pretty(&r)?);
            if let Some(e) = r["error"]["message"].as_str() {
                bail!("action {} failed: {e}", r["failed_at"]);
            }
        }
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
    if follow {
        // Streams until the process ends.
        stream_events(
            client,
            &format!("{AGENTS}/{agent}/processes/logs"),
            &json!({"process_id": process, "follow": true}),
        )
        .await?;
        return Ok(());
    }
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

const RUN_EXTENSIONS: &str = ".py .js .mjs .cjs .ts .sh .pl .rb .php .go .lua .c .cpp";

/// The command that runs `file` (a path in the workspace) with `args`: `--with` when given,
/// otherwise an interpreter chosen by the file's extension.
fn command_for(file: &str, with: Option<&str>, args: &[String]) -> Result<Vec<String>> {
    let mut cmd: Vec<String> = match with {
        Some(w) => {
            let prefix: Vec<String> = w.split_whitespace().map(str::to_owned).collect();
            if prefix.is_empty() {
                bail!("--with needs a program, e.g. --with python3");
            }
            prefix
        }
        None => {
            let ext = Path::new(file)
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            // Compiled languages build next to the source; `$0` is the file, `$@` its arguments.
            let compile = |cc: &str| {
                vec![
                    "sh".to_owned(),
                    "-c".to_owned(),
                    format!(r#"{cc} -O2 -o "$0.bin" "$0" && exec "./$0.bin" "$@""#),
                ]
            };
            let prog: &[&str] = match ext.as_str() {
                "py" => &["python3"],
                "js" | "mjs" | "cjs" => &["node"],
                "ts" | "mts" => &["node", "--experimental-strip-types"],
                "sh" | "bash" => &["bash"],
                "pl" => &["perl"],
                "rb" => &["ruby"],
                "php" => &["php"],
                "lua" => &["lua"],
                "go" => &["go", "run"],
                "c" => return Ok([compile("cc"), vec![file.to_owned()], args.to_vec()].concat()),
                "cpp" | "cc" | "cxx" => {
                    return Ok([compile("c++"), vec![file.to_owned()], args.to_vec()].concat());
                }
                _ => bail!(
                    "no interpreter for {file:?}: name one with --with (e.g. --with python3), or use \
                     one of {RUN_EXTENSIONS}"
                ),
            };
            prog.iter().map(|p| p.to_string()).collect()
        }
    };
    cmd.push(file.to_owned());
    cmd.extend(args.iter().cloned());
    Ok(cmd)
}

async fn upload(client: &Client, agent: &str, local: &Path, remote: &str) -> Result<()> {
    let data = std::fs::read(local).with_context(|| format!("read {}", local.display()))?;
    let b64 = base64::engine::general_purpose::STANDARD;
    call(
        client,
        agent,
        "fs_write",
        &json!({"path": remote, "content": b64.encode(&data), "encoding": "base64"}),
    )
    .await?;
    Ok(())
}

pub async fn run(
    client: &Client,
    agent: &str,
    file: &Path,
    with: Option<&str>,
    env: Vec<String>,
    timeout: u64,
    args: Vec<String>,
) -> Result<i32> {
    let name = file
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| anyhow!("{} is not a file name", file.display()))?
        .to_owned();
    // Check the interpreter before copying anything in.
    let command = command_for(&name, with, &args)?;
    ensure(client, agent).await?;
    upload(client, agent, file, &name).await?;
    exec(client, agent, env, None, timeout, command).await
}

/// How long ago `at` (RFC 3339) was, the way kubectl prints ages.
fn age(at: String, now: chrono::DateTime<chrono::Utc>) -> String {
    let Ok(t) = chrono::DateTime::parse_from_rfc3339(&at) else {
        return "-".into();
    };
    let s = (now - t.with_timezone(&chrono::Utc)).num_seconds().max(0);
    match s {
        0..60 => format!("{s}s"),
        60..3600 => format!("{}m", s / 60),
        3600..86400 => format!("{}h{}m", s / 3600, s % 3600 / 60),
        _ => format!("{}d{}h", s / 86400, s % 86400 / 3600),
    }
}

fn print_doc(v: &Value, output: crate::Output) -> Result<()> {
    match output {
        crate::Output::Yaml => print!("{}", yaml_serde::to_string(v)?),
        _ => println!("{}", serde_json::to_string_pretty(v)?),
    }
    Ok(())
}

pub async fn ls(client: &Client, output: crate::Output) -> Result<()> {
    let items = crate::commands::all_pages(client, |t| match t {
        Some(t) => format!("{AGENTS}?continue={t}"),
        None => AGENTS.to_owned(),
    })
    .await?;
    if !matches!(output, crate::Output::Table) {
        return print_doc(&Value::Array(items), output);
    }
    if items.is_empty() {
        println!("no agents yet: `basera exec demo -- echo hi` creates one");
        return Ok(());
    }
    let now = chrono::Utc::now();
    println!(
        "{:<32} {:<11} {:<10} {:<16} AGE",
        "NAME", "PHASE", "STATE", "CLASS"
    );
    for a in &items {
        println!(
            "{:<32} {:<11} {:<10} {:<16} {}",
            a["metadata"]["name"].as_str().unwrap_or("?"),
            a["status"]["phase"].as_str().unwrap_or("-"),
            a["spec"]["state"].as_str().unwrap_or("Running"),
            a["spec"]["class"].as_str().unwrap_or("-"),
            age(
                a["metadata"]["createdAt"].as_str().unwrap_or("").to_owned(),
                now
            )
        );
    }
    Ok(())
}

pub async fn status(client: &Client, agent: &str, output: crate::Output) -> Result<()> {
    let (_, a) = client
        .json(Method::GET, &format!("{AGENTS}/{agent}"), None)
        .await?;
    if !matches!(output, crate::Output::Table) {
        return print_doc(&a, output);
    }
    let spec = &a["spec"];
    let st = &a["status"];
    let s = |v: &Value| v.as_str().map(str::to_owned);
    let row = |k: &str, v: Option<String>| {
        if let Some(v) = v.filter(|v| !v.is_empty()) {
            println!("{:<14} {v}", format!("{k}:"));
        }
    };
    row("Name", s(&a["metadata"]["name"]));
    row("Tenant", s(&a["metadata"]["tenant"]));
    row("Phase", s(&st["phase"]));
    row("Message", s(&st["message"]));
    row("State", s(&spec["state"]).or(Some("Running".into())));
    row("Class", s(&spec["class"]));
    // What it runs on when running (`host` without an image); otherwise what it asks for.
    row("Image", s(&st["image"]).or_else(|| s(&spec["image"])));
    if let Some(r) = spec["resources"].as_object() {
        let parts: Vec<String> = r
            .iter()
            .map(|(k, v)| {
                format!(
                    "{k}={}",
                    v.as_str().map(str::to_owned).unwrap_or(v.to_string())
                )
            })
            .collect();
        row("Resources", Some(parts.join(" ")));
    }
    row("Applied", applied_summary(st));
    row("Env", env_summary(spec));
    row(
        "Command",
        spec["command"].as_array().map(|c| {
            c.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(" ")
        }),
    );
    row("Pull secret", s(&spec["imagePullSecret"]));
    row("Pull policy", s(&spec["imagePullPolicy"]));
    row("Idle timeout", s(&spec["idleTimeout"]));
    row("Suspend after", s(&spec["suspendAfter"]));
    // Cluster mode names the chunk; a single daemon names the sandbox's worker.
    row("Chunk", s(&st["chunk"]));
    row("Worker", s(&st["worker"]));
    row("Snapshot", s(&st["snapshot"]));
    row(
        "Age",
        s(&a["metadata"]["createdAt"]).map(|t| age(t, chrono::Utc::now())),
    );
    // An older daemon has no stats: the status reads the same without the two rows.
    if let Ok((_, stats)) = client
        .json(Method::GET, &format!("{AGENTS}/{agent}/stats"), None)
        .await
    {
        let (usage, active) = usage_summary(&stats, chrono::Utc::now());
        row("Usage", usage);
        row("Last active", active);
    }
    let events = crate::commands::all_pages(client, |t| {
        format!("{AGENTS}/{agent}/events?since={}", t.unwrap_or("0"))
    })
    .await
    .unwrap_or_default();
    if !events.is_empty() {
        println!(
            "\nRecent events ({} in all; `basera events {agent}` for the rest):",
            events.len()
        );
        crate::commands::print_header();
        for e in events.iter().skip(events.len().saturating_sub(5)) {
            if let Ok(e) = serde_json::from_value(e.clone()) {
                crate::commands::print_event(&e);
            }
        }
    }
    Ok(())
}

/// CPU, memory and network from `GET .../stats`, and how long ago the agent last did work.
fn usage_summary(
    stats: &Value,
    now: chrono::DateTime<chrono::Utc>,
) -> (Option<String>, Option<String>) {
    let mib = |b: &Value| b.as_f64().unwrap_or(0.0) / (1 << 20) as f64;
    let usage = stats.get("cpu_seconds").map(|_| {
        format!(
            "cpu {:.1}s, memory {:.1} MiB, network in {:.1} MiB out {:.1} MiB",
            stats["cpu_seconds"].as_f64().unwrap_or(0.0),
            mib(&stats["memory_bytes"]),
            mib(&stats["net_rx"]),
            mib(&stats["net_tx"]),
        )
    });
    let active = stats["last_activity"]
        .as_str()
        .map(|t| format!("{} ago", age(t.to_owned(), now)));
    (usage, active)
}

/// Env names only: values are secrets, even where the daemon would show them.
fn env_summary(spec: &Value) -> Option<String> {
    let names: Vec<&str> = spec["env"]
        .as_array()?
        .iter()
        .filter_map(|e| e["name"].as_str())
        .collect();
    (!names.is_empty()).then(|| format!("{} (values hidden)", names.join(" ")))
}

/// What a running agent has, when its spec asks for more than applies before a restart.
fn applied_summary(status: &Value) -> Option<String> {
    let r = status.get("resources")?;
    let applied: Vec<String> = r["applied"]
        .as_object()?
        .iter()
        .map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or_default()))
        .collect();
    let pending: Vec<&str> = r["pending"]
        .as_array()
        .map(|p| p.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let mut out = applied.join(" ");
    if !pending.is_empty() {
        out.push_str(&format!(" ({} at the next start)", pending.join(", ")));
    }
    Some(out)
}

/// The agent, to change and write back. One read while its chunk was unreachable lacks what only
/// the chunk keeps, so it is not written back.
async fn read_to_write(client: &Client, agent: &str) -> Result<Value> {
    let (_, a) = client
        .json(Method::GET, &format!("{AGENTS}/{agent}"), None)
        .await?;
    let unreachable = a["status"]["conditions"].as_array().is_some_and(|cs| {
        cs.iter()
            .any(|c| c["type"] == "ChunkReachable" && c["status"] == "False")
    });
    if unreachable {
        bail!("agent {agent}'s chunk is unreachable right now; retry in a moment");
    }
    Ok(a)
}

/// Changes the agent's `spec.ports` and writes the agent back: ports have no API of their own.
async fn edit_ports(
    client: &Client,
    agent: &str,
    f: impl FnOnce(&mut Vec<Value>) -> Result<()>,
) -> Result<()> {
    let path = format!("{AGENTS}/{agent}");
    let mut a = read_to_write(client, agent).await?;
    let mut ports = a["spec"]["ports"].as_array().cloned().unwrap_or_default();
    f(&mut ports)?;
    a["spec"]["ports"] = json!(ports);
    client.json(Method::PUT, &path, Some(&a)).await?;
    Ok(())
}

async fn set_state(client: &Client, agent: &str, state: &str) -> Result<Value> {
    let path = format!("{AGENTS}/{agent}");
    let mut a = read_to_write(client, agent).await?;
    a["spec"]["state"] = json!(state);
    let (_, a) = client.json(Method::PUT, &path, Some(&a)).await?;
    Ok(a)
}

pub async fn suspend(client: &Client, agent: &str, wait: bool) -> Result<()> {
    let started = std::time::Instant::now();
    set_state(client, agent, "Suspended").await?;
    if !wait {
        println!("agent/{agent} suspending");
        return Ok(());
    }
    let path = format!("{AGENTS}/{agent}");
    let deadline = started + std::time::Duration::from_secs(120);
    loop {
        let (_, a) = client.json(Method::GET, &path, None).await?;
        let phase = a["status"]["phase"].as_str().unwrap_or("").to_owned();
        if phase == "Suspended" {
            println!(
                "agent/{agent} suspended in {} ms",
                started.elapsed().as_millis()
            );
            return Ok(());
        }
        // Only a live sandbox has anything to stop; one never started stays Created.
        if phase == "Created" {
            println!("agent/{agent} suspended (it was not running)");
            return Ok(());
        }
        if phase == "Failed" {
            bail!(
                "agent/{agent} failed while suspending: {}",
                a["status"]["message"].as_str().unwrap_or("no message")
            );
        }
        if std::time::Instant::now() > deadline {
            bail!("agent/{agent} is still {phase} after 120 s");
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

pub async fn freeze(client: &Client, agent: &str, suspend_after: Option<&str>) -> Result<()> {
    let path = format!("{AGENTS}/{agent}");
    let mut a = read_to_write(client, agent).await?;
    a["spec"]["state"] = json!("Frozen");
    if let Some(d) = suspend_after {
        a["spec"]["suspendAfter"] = json!(d);
    }
    client.json(Method::PUT, &path, Some(&a)).await?;
    println!("agent/{agent} freezing");
    Ok(())
}

pub async fn resume(client: &Client, agent: &str) -> Result<()> {
    let started = std::time::Instant::now();
    set_state(client, agent, "Running").await?;
    // Agents wake on their next call: make one, so it is ready when this returns.
    call(client, agent, "exec", &json!({"program": "true"})).await?;
    println!(
        "agent/{agent} resumed in {} ms",
        started.elapsed().as_millis()
    );
    Ok(())
}

pub async fn rm(client: &Client, agents: &[String]) -> Result<()> {
    let mut failed = 0;
    for agent in agents {
        match client
            .json(Method::DELETE, &format!("{AGENTS}/{agent}"), None)
            .await
        {
            Ok(_) => println!("agent/{agent} deleted"),
            Err(e) => {
                eprintln!("basera: agent/{agent}: {e:#}");
                failed += 1;
            }
        }
    }
    if failed > 0 {
        bail!("{failed} of {} agents not deleted", agents.len());
    }
    Ok(())
}

/// `1.2 MiB`-style sizes for tables.
fn size(bytes: u64) -> String {
    match bytes {
        0..1024 => format!("{bytes} B"),
        1024..1048576 => format!("{:.1} KiB", bytes as f64 / 1024.0),
        1048576..1073741824 => format!("{:.1} MiB", bytes as f64 / 1048576.0),
        _ => format!("{:.1} GiB", bytes as f64 / 1073741824.0),
    }
}

fn kept(memory: bool) -> &'static str {
    if memory { "files+memory" } else { "files" }
}

pub async fn snapshot(client: &Client, agent: &str, name: &str, memory: bool) -> Result<()> {
    let started = std::time::Instant::now();
    let mut body = json!({"name": name});
    if !memory {
        body["memory"] = json!(false);
    }
    let (_, s) = client
        .json(
            Method::POST,
            &format!("{AGENTS}/{agent}/snapshots"),
            Some(&body),
        )
        .await?;
    println!(
        "agent/{agent} snapshot {name} saved: {}, {} in {} ms",
        kept(s["memory"].as_bool().unwrap_or(false)),
        size(s["size"].as_u64().unwrap_or(0)),
        started.elapsed().as_millis()
    );
    Ok(())
}

pub async fn snapshots_ls(client: &Client, agent: &str, output: crate::Output) -> Result<()> {
    let (_, v) = client
        .json(Method::GET, &format!("{AGENTS}/{agent}/snapshots"), None)
        .await?;
    let items = v["items"].as_array().cloned().unwrap_or_default();
    if !matches!(output, crate::Output::Table) {
        return print_doc(&Value::Array(items), output);
    }
    if items.is_empty() {
        println!("agent/{agent} has no snapshots: `basera snapshot {agent} NAME` takes one");
        return Ok(());
    }
    let now = chrono::Utc::now();
    println!("{:<32} {:<12} {:<14} AGE", "NAME", "SIZE", "KEPT");
    for s in &items {
        println!(
            "{:<32} {:<12} {:<14} {}",
            s["snapshot"].as_str().unwrap_or("?"),
            size(s["size"].as_u64().unwrap_or(0)),
            kept(s["memory"].as_bool().unwrap_or(false)),
            age(s["created_at"].as_str().unwrap_or("").to_owned(), now)
        );
    }
    Ok(())
}

pub async fn snapshots_rm(client: &Client, agent: &str, names: &[String]) -> Result<()> {
    for name in names {
        client
            .json(
                Method::DELETE,
                &format!("{AGENTS}/{agent}/snapshots/{name}"),
                None,
            )
            .await?;
        println!("agent/{agent} snapshot {name} deleted");
    }
    Ok(())
}

pub async fn rollback(client: &Client, agent: &str, snapshot: &str) -> Result<()> {
    let started = std::time::Instant::now();
    let (_, v) = client
        .json(
            Method::POST,
            &format!("{AGENTS}/{agent}/rollback"),
            Some(&json!({"snapshot": snapshot})),
        )
        .await?;
    println!(
        "agent/{agent} rolled back to {snapshot} ({}) in {} ms, now {}",
        kept(v["memory"].as_bool().unwrap_or(false)),
        started.elapsed().as_millis(),
        v["phase"].as_str().unwrap_or("?")
    );
    Ok(())
}

/// Creates `new` with `agent`'s spec, starting from one of its snapshots (a fresh one when none
/// is named).
pub async fn fork(client: &Client, agent: &str, new: &str, snapshot: Option<&str>) -> Result<()> {
    let started = std::time::Instant::now();
    let (_, src) = client
        .json(Method::GET, &format!("{AGENTS}/{agent}"), None)
        .await?;
    let spec = fork_spec(&src["spec"], agent, snapshot);
    let body = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": new}, "spec": spec});
    client
        .json(Method::PUT, &format!("{AGENTS}/{new}"), Some(&body))
        .await?;
    println!(
        "agent/{new} forked from {agent}{} in {} ms",
        snapshot.map(|s| format!("/{s}")).unwrap_or_default(),
        started.elapsed().as_millis()
    );
    Ok(())
}

/// `count` copies of `agent`, named `<prefix>-1` to `<prefix>-<count>`, in one call.
pub async fn forks(
    client: &Client,
    agent: &str,
    prefix: &str,
    snapshot: Option<&str>,
    count: u32,
) -> Result<()> {
    let started = std::time::Instant::now();
    let body = basera_api::ForksRequest {
        count,
        snapshot: snapshot.map(str::to_owned),
        prefix: Some(prefix.to_owned()),
        running: true,
    };
    let (_, out) = client
        .json(
            Method::POST,
            &format!("{AGENTS}/{agent}/forks"),
            Some(&serde_json::to_value(&body)?),
        )
        .await?;
    let mut failed = 0;
    for a in out["agents"].as_array().into_iter().flatten() {
        match a["error"]["message"].as_str() {
            Some(e) => {
                failed += 1;
                println!(
                    "agent/{} failed: {e}",
                    a["name"].as_str().unwrap_or_default()
                );
            }
            None => println!("agent/{} forked", a["name"].as_str().unwrap_or_default()),
        }
    }
    println!(
        "{} of {count} copies of {agent} in {} ms",
        count - failed,
        started.elapsed().as_millis()
    );
    if failed > 0 {
        bail!("{failed} of {count} copies failed");
    }
    Ok(())
}

#[cfg(test)]
mod tests {

    #[test]
    fn handoff_timeouts_are_seconds_minutes_or_hours() {
        assert_eq!(humantime_secs("90"), Some(90));
        assert_eq!(humantime_secs("5m"), Some(300));
        assert_eq!(humantime_secs("2h"), Some(7200));
        assert_eq!(humantime_secs("5d"), None);
        assert_eq!(humantime_secs("m"), None);
    }

    #[test]
    fn a_fork_copies_ports_without_their_slugs() {
        let src = json!({"class": "default", "state": "Suspended",
                         "ports": [{"port": 8000, "slug": "site", "public": true}, {"port": 9000}]});
        let spec = fork_spec(&src, "a", Some("s1"));
        assert_eq!(
            spec["ports"],
            json!([{"port": 8000, "public": true}, {"port": 9000}])
        );
        assert!(spec.get("state").is_none());
        assert_eq!(spec["from"], json!({"agent": "a", "snapshot": "s1"}));
        assert_eq!(fork_spec(&src, "a", None)["from"], json!({"agent": "a"}));
        let bare = fork_spec(&json!({"class": "default"}), "a", None);
        assert!(bare.get("ports").is_none(), "no ports added: {bare}");
    }

    #[test]
    fn status_shows_env_names_but_never_values() {
        let spec = json!({"env": [{"name": "TOKEN", "value": "s3cret"}, {"name": "MODE"}]});
        assert_eq!(
            env_summary(&spec).as_deref(),
            Some("TOKEN MODE (values hidden)")
        );
        assert_eq!(env_summary(&json!({})), None);
    }

    #[test]
    fn status_shows_usage_and_last_activity() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-01T10:05:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let stats = json!({"last_activity": "2026-12-01T10:00:00Z", "cpu_seconds": 1.5,
            "memory_bytes": 3 << 20, "net_rx": 1 << 20, "net_tx": 0, "running": true});
        let (usage, active) = usage_summary(&stats, now);
        assert_eq!(
            usage.as_deref(),
            Some("cpu 1.5s, memory 3.0 MiB, network in 1.0 MiB out 0.0 MiB")
        );
        assert_eq!(active.as_deref(), Some("5m ago"));
        assert_eq!(usage_summary(&json!({}), now), (None, None));
    }

    #[test]
    fn status_shows_applied_and_pending_resources() {
        let st = json!({"resources": {"applied": {"cpu": "1", "memory": "256Mi"}, "pending": ["memory"]}});
        assert_eq!(
            applied_summary(&st).as_deref(),
            Some("cpu=1 memory=256Mi (memory at the next start)")
        );
        assert_eq!(applied_summary(&json!({})), None);
    }
    use super::*;

    fn argv(file: &str, with: Option<&str>, args: &[&str]) -> Result<Vec<String>> {
        let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
        command_for(file, with, &args)
    }

    #[test]
    fn display_actions_are_a_list_or_an_object_holding_one() {
        let list = display_actions(r#"[{"type":"cursor"}]"#).unwrap();
        assert_eq!(list, json!({"actions": [{"type": "cursor"}]}));
        let obj = display_actions(r#"{"actions":[{"type":"wait","ms":5}]}"#).unwrap();
        assert_eq!(obj["actions"][0]["ms"], 5);
        assert!(display_actions(r#"{"type":"cursor"}"#).is_err());
        assert!(display_actions("click 10 20").is_err());
    }

    #[test]
    fn interpreter_by_extension() {
        assert_eq!(argv("a.py", None, &[]).unwrap(), ["python3", "a.py"]);
        assert_eq!(argv("a.mjs", None, &["x"]).unwrap(), ["node", "a.mjs", "x"]);
        assert_eq!(
            argv("a.ts", None, &[]).unwrap(),
            ["node", "--experimental-strip-types", "a.ts"]
        );
        assert_eq!(
            argv("build.sh", None, &["-v"]).unwrap(),
            ["bash", "build.sh", "-v"]
        );
        assert_eq!(argv("x.pl", None, &[]).unwrap(), ["perl", "x.pl"]);
        assert_eq!(argv("x.go", None, &[]).unwrap(), ["go", "run", "x.go"]);
        assert_eq!(argv("X.PY", None, &[]).unwrap(), ["python3", "X.PY"]);
        // C compiles next to the source, then runs with the script's arguments.
        let c = argv("app.c", None, &["1"]).unwrap();
        assert_eq!(c[0], "sh");
        assert!(c[2].starts_with("cc "));
        assert_eq!(&c[3..], ["app.c", "1"]);
    }

    #[test]
    fn with_overrides_and_unknown_extensions_fail_clearly() {
        assert_eq!(
            argv("main.ts", Some("npx tsx"), &["a"]).unwrap(),
            ["npx", "tsx", "main.ts", "a"]
        );
        assert_eq!(
            argv("tool", Some("python3 -u"), &[]).unwrap(),
            ["python3", "-u", "tool"]
        );
        let e = argv("data.xyz", None, &[]).unwrap_err().to_string();
        assert!(e.contains("--with") && e.contains(".py"), "{e}");
        assert!(argv("Makefile", None, &[]).is_err());
    }

    #[test]
    fn ages_read_like_kubectl() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-11-30T12:00:00Z").unwrap();
        let at = |s: &str| age("2026-11-30T".to_owned() + s, now.into());
        assert_eq!(at("11:59:30Z"), "30s");
        assert_eq!(at("11:15:00Z"), "45m");
        assert_eq!(age("2026-11-28T09:00:00Z".into(), now.into()), "2d3h");
        assert_eq!(age("not a time".into(), now.into()), "-");
    }

    #[test]
    fn remote_paths() {
        assert_eq!(split_remote("demo:app.py"), Some(("demo", "app.py")));
        assert_eq!(split_remote("demo:"), Some(("demo", "")));
        assert_eq!(split_remote("./demo:x"), None);
        assert_eq!(split_remote("app.py"), None);
        assert_eq!(split_remote("file.tar:gz"), None);
    }
}
