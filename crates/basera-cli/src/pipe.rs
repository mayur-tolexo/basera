//! `basera exec -i` without `-t`, over a pipe attach: local stdin, stdout and stderr are the
//! program's, byte for byte. `basera port-forward`: local TCP connections tunnelled to a port
//! inside an agent.

use crate::client::Client;
use anyhow::{Context, Result, bail};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::Message;

const AGENTS: &str = "/apis/basera.dev/v1alpha1/agents";

fn eof() -> Message {
    Message::Text(json!({"type": "eof"}).to_string().into())
}

/// Runs `command` with this process's stdio as its own; the exit code is the program's, or
/// 128 + the signal that killed it.
pub async fn run(
    client: &Client,
    agent: &str,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
) -> Result<i32> {
    crate::agent::ensure(client, agent).await?;
    let q = crate::shell::query(&command, cwd.as_deref(), &env, None);
    let ws = client
        .websocket(&format!("{AGENTS}/{agent}/attach?pty=false&{q}"))
        .await?;
    let (mut tx, mut rx) = ws.split();
    // A plain thread, not tokio's stdin: its read can't be cancelled, and a runtime waiting for
    // it would keep `basera` alive after the program ended until the user pressed enter.
    let (in_tx, mut in_rx) = tokio::sync::mpsc::channel::<Vec<u8>>(4);
    std::thread::spawn(move || {
        use std::io::Read;
        let mut stdin = std::io::stdin().lock();
        let mut buf = vec![0u8; 64 << 10];
        while let Ok(n @ 1..) = stdin.read(&mut buf) {
            if in_tx.blocking_send(buf[..n].to_vec()).is_err() {
                return;
            }
        }
    });
    // Input goes on beside the output: a program that writes before it reads is never held up.
    let input = tokio::spawn(async move {
        while let Some(b) = in_rx.recv().await {
            if tx.send(Message::Binary(b.into())).await.is_err() {
                return tx;
            }
        }
        let _ = tx.send(eof()).await;
        tx
    });
    let (mut stdout, mut stderr) = (tokio::io::stdout(), tokio::io::stderr());
    let code = loop {
        match rx.next().await {
            Some(Ok(Message::Binary(b))) if !b.is_empty() => {
                let out: &mut (dyn tokio::io::AsyncWrite + Unpin) = match b[0] {
                    2 => &mut stderr,
                    _ => &mut stdout,
                };
                out.write_all(&b[1..]).await?;
                out.flush().await?;
            }
            Some(Ok(Message::Text(t))) => {
                let v: Value = serde_json::from_str(&t).unwrap_or_default();
                if v["type"] == "exit" {
                    break match v["signal"].as_str() {
                        Some(s) => 128 + signal_number(s),
                        None => v["code"].as_i64().unwrap_or(0) as i32,
                    };
                }
            }
            Some(Ok(Message::Close(c))) => {
                let why = c.map(|c| c.reason.to_string()).unwrap_or_default();
                bail!("the agent closed the connection before the program ended {why}");
            }
            Some(Ok(_)) => {}
            Some(Err(e)) => bail!("connection lost: {e}"),
            None => bail!("connection lost before the program ended"),
        }
    };
    input.abort();
    Ok(code)
}

fn signal_number(name: &str) -> i32 {
    (1..=31)
        .find(|n| basera_platform::signal_name(*n) == Some(name))
        .or_else(|| name.parse().ok())
        .unwrap_or(9)
}

/// `LOCAL:REMOTE`, or one port for both; LOCAL 0 picks a free one.
pub fn ports(spec: &str) -> Result<(u16, u16)> {
    let parse = |p: &str| -> Result<u16> {
        p.parse()
            .with_context(|| format!("{p:?} is not a port number"))
    };
    let (local, remote) = match spec.split_once(':') {
        Some((l, r)) => (parse(l)?, parse(r)?),
        None => (parse(spec)?, parse(spec)?),
    };
    if remote == 0 {
        bail!("the agent's port can't be 0");
    }
    Ok((local, remote))
}

/// Listens on 127.0.0.1 and tunnels every connection to `remote` inside the agent, until
/// interrupted.
pub async fn forward(client: &Client, agent: &str, spec: &str) -> Result<i32> {
    let (local, remote) = ports(spec)?;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", local))
        .await
        .with_context(|| format!("listening on 127.0.0.1:{local}"))?;
    let at = listener.local_addr()?;
    eprintln!("Forwarding {at} -> {agent}:{remote} (Ctrl-C to stop)");
    loop {
        tokio::select! {
            c = listener.accept() => {
                let (conn, _) = c?;
                let _ = conn.set_nodelay(true);
                let (client, agent) = (client.clone(), agent.to_owned());
                tokio::spawn(async move {
                    if let Err(e) = tunnel(&client, &agent, remote, conn).await {
                        eprintln!("{agent}:{remote}: {e:#}");
                    }
                });
            }
            _ = tokio::signal::ctrl_c() => return Ok(0),
        }
    }
}

async fn tunnel(
    client: &Client,
    agent: &str,
    remote: u16,
    conn: tokio::net::TcpStream,
) -> Result<()> {
    let ws = client
        .websocket(&format!("{AGENTS}/{agent}/ports/{remote}/connect"))
        .await?;
    let (mut tx, mut rx) = ws.split();
    let (mut r, mut w) = conn.into_split();
    let up = async move {
        let mut buf = vec![0u8; 64 << 10];
        loop {
            match r.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => tx.send(Message::Binary(buf[..n].to_vec().into())).await?,
            }
        }
        // The local client is done sending; the agent's server may still answer.
        tx.send(eof()).await?;
        anyhow::Ok(tx)
    };
    let down = async move {
        while let Some(m) = rx.next().await {
            match m? {
                Message::Binary(b) => w.write_all(&b).await?,
                // The agent's server is done sending; the local client may still be.
                Message::Text(t)
                    if serde_json::from_str::<Value>(&t).is_ok_and(|v| v["type"] == "eof") =>
                {
                    w.shutdown().await?
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
        let _ = w.shutdown().await;
        anyhow::Ok(())
    };
    tokio::pin!(up, down);
    tokio::select! {
        d = &mut down => d,
        u = &mut up => {
            let _tx = u?;
            down.await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn port_pairs_parse() {
        assert_eq!(ports("8080:8000").unwrap(), (8080, 8000));
        assert_eq!(ports("5432").unwrap(), (5432, 5432));
        assert_eq!(ports("0:3000").unwrap(), (0, 3000));
        assert!(ports("8080:0").is_err());
        assert!(ports("http").is_err());
        assert!(ports("1:2:3").is_err());
    }

    #[test]
    fn signals_name_their_number() {
        assert_eq!(signal_number("KILL"), 9);
        assert_eq!(signal_number("TERM"), 15);
        assert_eq!(signal_number("40"), 40);
    }
}
