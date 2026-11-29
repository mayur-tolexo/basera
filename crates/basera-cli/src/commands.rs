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
    let (_, v) = client.json(Method::GET, &uri, None).await?;
    let items: Vec<Value> = match name {
        Some(_) => vec![v.clone()],
        None => v["items"].as_array().cloned().unwrap_or_default(),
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

fn print_header() {
    println!(
        "{:>5}  {:<24}  {:<10} {:<16} DETAIL",
        "SEQ", "AT", "TYPE", "PRINCIPAL"
    );
}

fn print_event(e: &JournalEvent) {
    let detail = match (&e.payload["status"]["phase"], &e.payload["spec"]) {
        (Value::String(phase), _) => format!("phase={phase}"),
        _ => String::new(),
    };
    println!(
        "{:>5}  {}  {:<10} {:<16} {detail}",
        e.object_seq,
        e.at.format("%Y-%m-%dT%H:%M:%S%.3fZ"),
        e.event_type,
        e.principal
    );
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
        let (_, v) = client.json(Method::GET, &uri, None).await?;
        print_header();
        for e in serde_json::from_value::<Vec<JournalEvent>>(v)? {
            print_event(&e);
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
