use crate::client::{Client, for_each_sse};
use crate::{Command, Output};
use anyhow::{Context, Result, anyhow, bail};
use basera_api::{ApiResource, JournalEvent};
use hyper::{Method, StatusCode};
use serde_json::Value;
use std::io::{Read, Write};

pub async fn run(client: Client, cmd: Command) -> Result<()> {
    match cmd {
        Command::Doctor { .. } => bail!("doctor runs locally, not through the daemon"),
        Command::ApiResources => api_resources(&client).await,
        Command::Apply { filename } => apply(&client, &filename).await,
        Command::Get {
            resource,
            name,
            output,
        } => get(&client, &resource, name.as_deref(), output).await,
        Command::Delete { resource, name } => delete(&client, &resource, &name).await,
        Command::Events {
            name,
            resource,
            since,
            uid,
            follow,
        } => events(&client, &resource, &name, since, uid.as_deref(), follow).await,
        other => bail!("{other:?} is not a resource command"),
    }
}

async fn discovery(client: &Client) -> Result<Vec<ApiResource>> {
    let (_, v) = client.json(Method::GET, "/apis", None).await?;
    Ok(serde_json::from_value(v)?)
}

/// Accepts `agents`, `agent`, `Agent` or `notebooks.example.com`.
fn resolve<'a>(resources: &'a [ApiResource], name: &str) -> Result<&'a ApiResource> {
    let lower = name.to_ascii_lowercase();
    let matches: Vec<_> = resources
        .iter()
        .filter(|r| {
            r.plural == lower
                || r.kind.to_ascii_lowercase() == lower
                || format!("{}.{}", r.plural, r.group) == lower
        })
        .collect();
    match matches.as_slice() {
        [one] => Ok(one),
        [] => bail!("no resource {name:?}; see `basera api-resources`"),
        many => bail!(
            "{name:?} is ambiguous: {}",
            many.iter()
                .map(|r| format!("{}.{}", r.plural, r.group))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn path(r: &ApiResource) -> String {
    format!("/apis/{}/{}/{}", r.group, r.version, r.plural)
}

async fn api_resources(client: &Client) -> Result<()> {
    let resources = discovery(client).await?;
    let mut out = std::io::stdout().lock();
    writeln!(
        out,
        "{:<28} {:<20} {:<20} {:<10} SCOPE",
        "NAME", "GROUP", "KIND", "VERSION"
    )?;
    for r in resources {
        writeln!(
            out,
            "{:<28} {:<20} {:<20} {:<10} {:?}",
            r.plural, r.group, r.kind, r.version, r.scope
        )?;
    }
    Ok(())
}

fn read_docs(filename: &std::path::Path) -> Result<Vec<Value>> {
    let mut text = String::new();
    if filename.as_os_str() == "-" {
        std::io::stdin().read_to_string(&mut text)?;
    } else {
        text = std::fs::read_to_string(filename)
            .with_context(|| format!("read {}", filename.display()))?;
    }
    let mut docs = vec![];
    for doc in yaml_serde::Deserializer::from_str(&text) {
        let v: Value = serde::Deserialize::deserialize(doc).context("parse YAML")?;
        if !v.is_null() {
            docs.push(v);
        }
    }
    Ok(docs)
}

async fn apply(client: &Client, filename: &std::path::Path) -> Result<()> {
    let docs = read_docs(filename)?;
    let mut resources = discovery(client).await?;
    for doc in docs {
        let av = doc["apiVersion"]
            .as_str()
            .ok_or_else(|| anyhow!("document without apiVersion"))?;
        let kind = doc["kind"]
            .as_str()
            .ok_or_else(|| anyhow!("document without kind"))?;
        let name = doc["metadata"]["name"]
            .as_str()
            .ok_or_else(|| anyhow!("{kind} without metadata.name"))?;
        let (group, version) = av
            .split_once('/')
            .ok_or_else(|| anyhow!("apiVersion {av:?} must be group/version"))?;
        let find = |rs: &[ApiResource]| {
            rs.iter()
                .find(|r| r.group == group && r.version == version && r.kind == kind)
                .cloned()
        };
        // A file may define a kind and then use it, so refresh discovery once before giving up.
        let r = match find(&resources) {
            Some(r) => r,
            None => {
                resources = discovery(client).await?;
                find(&resources)
                    .ok_or_else(|| anyhow!("the daemon does not serve {kind} in {av}"))?
            }
        };
        let (status, _) = client
            .json(Method::PUT, &format!("{}/{name}", path(&r)), Some(&doc))
            .await?;
        let verb = if status == StatusCode::CREATED {
            "created"
        } else {
            "applied"
        };
        println!("{}/{name} {verb}", r.kind.to_ascii_lowercase());
    }
    Ok(())
}

async fn get(client: &Client, resource: &str, name: Option<&str>, output: Output) -> Result<()> {
    let resources = discovery(client).await?;
    let r = resolve(&resources, resource)?;
    let uri = match name {
        Some(n) => format!("{}/{n}", path(r)),
        None => path(r),
    };
    let (v, items) = match name {
        Some(_) => {
            let (_, v) = client.json(Method::GET, &uri, None).await?;
            (v.clone(), vec![v])
        }
        None => {
            let items = all_pages(client, |t| match t {
                Some(t) => format!("{uri}?continue={t}"),
                None => uri.clone(),
            })
            .await?;
            (Value::Null, items)
        }
    };
    // One object prints as itself, a list as an array.
    let doc = if name.is_some() {
        v
    } else {
        Value::Array(items.clone())
    };
    match output {
        Output::Table => {
            let mut out = std::io::stdout().lock();
            writeln!(
                out,
                "{:<32} {:<12} {:<10} RESOURCE-VERSION",
                "NAME", "PHASE", "GENERATION"
            )?;
            for o in &items {
                writeln!(
                    out,
                    "{:<32} {:<12} {:<10} {}",
                    o["metadata"]["name"].as_str().unwrap_or("?"),
                    o["status"]["phase"].as_str().unwrap_or("-"),
                    o["metadata"]["generation"].to_string(),
                    o["metadata"]["resourceVersion"].as_str().unwrap_or("-"),
                )?;
            }
        }
        Output::Json => println!("{}", serde_json::to_string_pretty(&doc)?),
        Output::Yaml => print!("{}", yaml_serde::to_string(&doc)?),
    }
    Ok(())
}

async fn delete(client: &Client, resource: &str, name: &str) -> Result<()> {
    let resources = discovery(client).await?;
    let r = resolve(&resources, resource)?;
    client
        .json(Method::DELETE, &format!("{}/{name}", path(r)), None)
        .await?;
    println!("{}/{name} deleted", r.kind.to_ascii_lowercase());
    Ok(())
}

/// Fetches every page; `page_uri` builds the URI for a page from the previous `continue` token.
pub(crate) async fn all_pages(
    client: &Client,
    page_uri: impl Fn(Option<&str>) -> String,
) -> Result<Vec<Value>> {
    let mut items = vec![];
    let mut token: Option<String> = None;
    loop {
        let (_, v) = client
            .json(Method::GET, &page_uri(token.as_deref()), None)
            .await?;
        items.extend(v["items"].as_array().cloned().unwrap_or_default());
        match v["continue"].as_str() {
            Some(t) => token = Some(t.to_owned()),
            None => return Ok(items),
        }
    }
}

pub(crate) fn print_header() {
    println!(
        "{:>5}  {:<24}  {:<13} {:<12} DETAIL",
        "SEQ", "AT", "TYPE", "PRINCIPAL"
    );
}

pub(crate) fn print_event(e: &JournalEvent) {
    println!("{}", event_line(e));
}

/// Text an agent chose, made safe to print in a table: control characters can't break a line
/// or drive the terminal, and direction overrides can't make it read as something else.
pub(crate) fn printable(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_control() || bidi_override(c) {
                c.escape_default().to_string()
            } else {
                c.to_string()
            }
        })
        .collect()
}

fn bidi_override(c: char) -> bool {
    matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
}

fn event_line(e: &JournalEvent) -> String {
    let p = &e.payload;
    let s = |v: &serde_json::Value| v.as_str().unwrap_or("").to_string();
    let detail = match e.event_type.as_str() {
        "applied" | "status" | "deleted" => match &p["status"]["phase"] {
            Value::String(phase) => format!("phase={phase}"),
            _ => String::new(),
        },
        "tool_call" => {
            let input = &p["input"];
            let what = [
                &input["program"],
                &input["path"],
                &input["process_id"],
                &input["source"],
            ]
            .into_iter()
            .find_map(|v| v.as_str().map(str::to_string))
            .unwrap_or_default();
            format!("{} {what}", s(&p["tool"]))
        }
        "tool_result" if p["ok"] == true => match p["output"]["exit_code"].as_i64() {
            Some(code) => format!("{} exit={code}", s(&p["tool"])),
            None => format!("{} ok", s(&p["tool"])),
        },
        "tool_result" => format!("{} {}: {}", s(&p["tool"]), s(&p["error"]), s(&p["message"])),
        "policy_denied" => {
            let target = [&p["path"], &p["program"], &p["reason"]]
                .into_iter()
                .find_map(|v| v.as_str().map(str::to_string))
                .unwrap_or_default();
            format!("{} {target}", s(&p["tool"]))
        }
        "fs_write" => format!("{} ({} bytes)", s(&p["path"]), p["bytes"]),
        "process_start" | "process_exit" => format!("{} {}", s(&p["process_id"]), s(&p["state"])),
        "lifecycle" => format!("{} ({})", s(&p["phase"]), s(&p["reason"])),
        "net_allowed" | "net_denied" => {
            format!("{}:{} {}", s(&p["host"]), p["port"], s(&p["reason"]))
        }
        _ => String::new(),
    };
    format!(
        "{:>5}  {}  {:<13} {:<12} {}",
        e.object_seq,
        e.at.format("%Y-%m-%dT%H:%M:%S%.3fZ"),
        printable(&e.event_type),
        // Details a sign-in added are for audit systems; the table shows who.
        printable(&basera_core::audit::Principal::decode(&e.principal).id),
        printable(&detail)
    )
}

async fn events(
    client: &Client,
    resource: &str,
    name: &str,
    since: i64,
    uid: Option<&str>,
    follow: bool,
) -> Result<()> {
    let resources = discovery(client).await?;
    let r = resolve(&resources, resource)?;
    let mut uri = format!("{}/{name}/events?since={since}", path(r));
    if let Some(u) = uid {
        uri.push_str(&format!("&uid={u}"));
    }
    if !follow {
        let base = format!("{}/{name}/events", path(r));
        let uid_q = uid.map(|u| format!("&uid={u}")).unwrap_or_default();
        let items = all_pages(client, |t| {
            let from = t.map(str::to_owned).unwrap_or_else(|| since.to_string());
            format!("{base}?since={from}{uid_q}")
        })
        .await?;
        print_header();
        for e in items {
            print_event(&serde_json::from_value(e)?);
        }
        return Ok(());
    }
    uri.push_str("&watch=true");
    let resp = client.send(Method::GET, &uri, None).await?;
    if !resp.status().is_success() {
        // Re-issue without watch so the error body is read and reported the usual way.
        client
            .json(Method::GET, &uri.replace("&watch=true", ""), None)
            .await?;
        bail!("daemon refused the watch ({})", resp.status());
    }
    print_header();
    for_each_sse(resp, |v| {
        print_event(&serde_json::from_value(v)?);
        std::io::stdout().flush()?;
        Ok(())
    })
    .await
}

pub async fn token(client: &Client, action: crate::TokenAction) -> Result<()> {
    use crate::TokenAction;
    match action {
        TokenAction::Create {
            name,
            tenant,
            admin,
            ttl,
            labels,
        } => {
            let labels = labels
                .iter()
                .map(|l| {
                    l.split_once('=')
                        .map(|(k, v)| (k.to_owned(), v.to_owned()))
                        .with_context(|| format!("--label {l:?}: use KEY=VALUE"))
                })
                .collect::<Result<std::collections::BTreeMap<_, _>>>()?;
            let ttl_seconds = ttl
                .as_deref()
                .map(|t| {
                    let (n, unit) = t.split_at(t.len().saturating_sub(1));
                    let mult = match unit {
                        "d" => 86_400,
                        "h" => 3_600,
                        "m" => 60,
                        "s" => 1,
                        _ => anyhow::bail!("--ttl takes a number and d, h, m or s, e.g. 30d"),
                    };
                    Ok(n.parse::<i64>()? * mult)
                })
                .transpose()?;
            let body = serde_json::json!({"name": name, "tenant": tenant, "platformAdmin": admin, "ttlSeconds": ttl_seconds, "labels": labels});
            let (_, v) = client.json(Method::POST, "/tokens", Some(&body)).await?;
            eprintln!(
                "token {} for tenant {} (shown once; store it now):",
                v["name"].as_str().unwrap_or(""),
                v["tenant"].as_str().unwrap_or("")
            );
            println!("{}", v["token"].as_str().unwrap_or(""));
        }
        TokenAction::List => {
            let (_, v) = client.json(Method::GET, "/tokens", None).await?;
            println!(
                "{:<14} {:<20} {:<16} {:<6} {:<8} CREATED",
                "ID", "NAME", "TENANT", "ADMIN", "STATE"
            );
            for t in v["items"].as_array().cloned().unwrap_or_default() {
                let state = if !t["revokedAt"].is_null() {
                    "revoked"
                } else {
                    "active"
                };
                println!(
                    "{:<14} {:<20} {:<16} {:<6} {:<8} {}",
                    t["id"].as_str().unwrap_or(""),
                    t["name"].as_str().unwrap_or(""),
                    t["tenant"].as_str().unwrap_or(""),
                    t["platformAdmin"].as_bool().unwrap_or(false),
                    state,
                    t["createdAt"].as_str().unwrap_or("")
                );
            }
        }
        TokenAction::Revoke { id } => {
            client
                .json(Method::DELETE, &format!("/tokens/{id}"), None)
                .await?;
            println!("revoked {id}");
        }
    }
    Ok(())
}

/// `basera snapshots restore`; exits 1 when something asked for did not come back.
pub async fn snapshots(
    client: &Client,
    agents: Vec<String>,
    all: bool,
    dry_run: bool,
) -> Result<i32> {
    let body = serde_json::json!({"all": all, "agents": agents, "dry_run": dry_run});
    let (_, v) = client
        .json(Method::POST, "/snapshots/restore", Some(&body))
        .await?;
    let verb = if dry_run { "would restore" } else { "restored" };
    for a in v["restored"].as_array().cloned().unwrap_or_default() {
        println!("{verb:<14} {}", a.as_str().unwrap_or(""));
    }
    for o in v["objects"].as_array().cloned().unwrap_or_default() {
        println!("{:<14} {}", "recreated", o.as_str().unwrap_or(""));
    }
    let skipped = v["skipped"].as_array().cloned().unwrap_or_default();
    for s in &skipped {
        println!(
            "{:<14} {}: {}",
            "skipped",
            s["agent"].as_str().unwrap_or(""),
            s["reason"].as_str().unwrap_or("")
        );
    }
    for w in v["warnings"].as_array().cloned().unwrap_or_default() {
        println!(
            "{:<14} {}: {}",
            "warning",
            w["agent"].as_str().unwrap_or(""),
            w["message"].as_str().unwrap_or("")
        );
    }
    let restored = v["restored"].as_array().map_or(0, Vec::len);
    eprintln!("{restored} {verb}, {} skipped", skipped.len());
    Ok(i32::from(!agents.is_empty() && !skipped.is_empty()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_event_is_one_line_without_control_characters() {
        let e: JournalEvent = serde_json::from_value(serde_json::json!({
            "seq": 7, "objectSeq": 3, "uid": "u", "type": "fs_write", "principal": "agent",
            "at": "2026-01-01T00:00:00Z",
            "payload": {"path": "x\n    1  2001-01-01T00:00:00.000Z  deleted  FORGED\u{1b}[2J\u{7}", "bytes": 1}
        }))
        .unwrap();
        let line = event_line(&e);
        assert!(!line.chars().any(char::is_control), "{line:?}");
        assert!(
            line.contains(r"x\n    1  2001") && line.contains(r"\u{1b}[2J\u{7}"),
            "{line:?}"
        );
    }

    #[test]
    fn direction_overrides_are_shown_not_obeyed() {
        let shown = printable("report\u{202e}fdp.exe");
        assert_eq!(shown, r"report\u{202e}fdp.exe");
        assert_eq!(printable("ünïcode ok"), "ünïcode ok");
    }
}
