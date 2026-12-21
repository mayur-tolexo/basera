//! A minimal HTTP/1.1 client for the daemon's Unix socket.

use anyhow::{Context, Result, bail};
use basera_api::ApiError;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use std::path::PathBuf;

/// Where the daemon is: its local socket, or a remote API (`--url`, with a token).
#[derive(Debug, Clone)]
enum Target {
    Unix(PathBuf),
    Tcp {
        host: String,
        port: u16,
        tls: Option<std::sync::Arc<rustls::ClientConfig>>,
        token: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub struct Client {
    target: Target,
}

impl Client {
    pub fn new(socket: PathBuf) -> Self {
        Self {
            target: Target::Unix(socket),
        }
    }

    /// A remote daemon: `http://host:port` or `https://host:port`. `ca` adds a PEM bundle to the
    /// trusted roots, for self-signed or private-CA certificates.
    pub fn remote(url: &str, token: Option<String>, ca: Option<&std::path::Path>) -> Result<Self> {
        let (tls, rest) = match url.split_once("://") {
            Some(("https", r)) => (true, r),
            Some(("http", r)) => (false, r),
            _ => bail!("--url must start with http:// or https://"),
        };
        let authority = rest.split('/').next().unwrap_or(rest);
        let (host, port) = match authority.rsplit_once(':') {
            Some((h, p)) => (
                h.trim_matches(['[', ']']).to_string(),
                p.parse().context("port in --url")?,
            ),
            None => (authority.to_string(), if tls { 443 } else { 80 }),
        };
        let tls = if tls {
            let mut roots = rustls::RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            if let Some(ca) = ca {
                let mut r = std::io::BufReader::new(
                    std::fs::File::open(ca).with_context(|| format!("{}", ca.display()))?,
                );
                for cert in rustls_pemfile::certs(&mut r) {
                    roots.add(cert?)?;
                }
            }
            let cfg = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
                // ring has no post-quantum key exchange yet; moving providers is a change of its own.
                #[allow(deprecated)]
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
            Some(std::sync::Arc::new(cfg))
        } else {
            None
        };
        Ok(Self {
            target: Target::Tcp {
                host,
                port,
                tls,
                token,
            },
        })
    }

    pub async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Response<Incoming>> {
        let mut sender = self.connect(false).await?;
        let bytes = match body {
            Some(v) => Bytes::from(serde_json::to_vec(v)?),
            None => Bytes::new(),
        };
        let mut req = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "basera")
            .header("content-type", "application/json");
        if let Target::Tcp { token: Some(t), .. } = &self.target {
            req = req.header("authorization", format!("Bearer {t}"));
        }
        let req = req.body(Full::new(bytes))?;
        Ok(sender.send_request(req).await?)
    }

    /// Opens a WebSocket at `path` over the same socket or TLS connection the API uses.
    pub async fn websocket(
        &self,
        path: &str,
    ) -> Result<tokio_tungstenite::WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>> {
        use base64::Engine;
        let mut sender = self.connect(true).await?;
        let key: [u8; 16] = std::array::from_fn(|i| {
            let t = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.subsec_nanos())
                .unwrap_or_default();
            (t >> (i % 4 * 8)) as u8 ^ (i as u8).wrapping_mul(151)
        });
        let mut req = Request::builder()
            .method(Method::GET)
            .uri(path)
            .header("host", "basera")
            .header("connection", "Upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-version", "13")
            .header(
                "sec-websocket-key",
                base64::engine::general_purpose::STANDARD.encode(key),
            );
        if let Target::Tcp { token: Some(t), .. } = &self.target {
            req = req.header("authorization", format!("Bearer {t}"));
        }
        let mut resp = sender
            .send_request(req.body(Full::new(Bytes::new()))?)
            .await?;
        if resp.status() != StatusCode::SWITCHING_PROTOCOLS {
            let status = resp.status();
            let bytes = resp.into_body().collect().await?.to_bytes();
            match serde_json::from_slice::<ApiError>(&bytes) {
                Ok(e) => bail!("{} ({})", e.message, e.code),
                Err(_) => bail!("daemon returned {status}"),
            }
        }
        let upgraded = hyper::upgrade::on(&mut resp).await?;
        Ok(tokio_tungstenite::WebSocketStream::from_raw_socket(
            TokioIo::new(upgraded),
            tokio_tungstenite::tungstenite::protocol::Role::Client,
            None,
        )
        .await)
    }

    async fn connect(
        &self,
        upgrades: bool,
    ) -> Result<hyper::client::conn::http1::SendRequest<Full<Bytes>>> {
        macro_rules! handshake {
            ($io:expr) => {{
                let (sender, conn) = hyper::client::conn::http1::handshake($io).await?;
                tokio::spawn(async move {
                    if upgrades {
                        let _ = conn.with_upgrades().await;
                    } else {
                        let _ = conn.await;
                    }
                });
                sender
            }};
        }
        let sender = match &self.target {
            Target::Unix(socket) => {
                let stream = tokio::net::UnixStream::connect(socket)
                    .await
                    .with_context(|| {
                        format!(
                            "connect to baserad at {} (is it running?)",
                            socket.display()
                        )
                    })?;
                handshake!(TokioIo::new(stream))
            }
            Target::Tcp {
                host, port, tls, ..
            } => {
                let tcp = tokio::net::TcpStream::connect((host.as_str(), *port))
                    .await
                    .with_context(|| format!("connect to {host}:{port}"))?;
                let _ = tcp.set_nodelay(true);
                match tls {
                    Some(cfg) => {
                        let name = rustls::pki_types::ServerName::try_from(host.clone())
                            .context("server name")?;
                        let stream = tokio_rustls::TlsConnector::from(cfg.clone())
                            .connect(name, tcp)
                            .await
                            .context("TLS handshake")?;
                        handshake!(TokioIo::new(stream))
                    }
                    None => handshake!(TokioIo::new(tcp)),
                }
            }
        };
        Ok(sender)
    }

    /// Sends a request and returns the status and JSON body, turning API errors into messages.
    pub async fn json(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(StatusCode, Value)> {
        let resp = self.send(method, path, body).await?;
        let status = resp.status();
        let bytes = resp.into_body().collect().await?.to_bytes();
        let value: Value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)?
        };
        if !status.is_success() {
            match serde_json::from_value::<ApiError>(value) {
                Ok(e) if e.details.is_empty() => bail!("{} ({})", e.message, e.code),
                Ok(e) => bail!("{} ({}):\n  {}", e.message, e.code, e.details.join("\n  ")),
                Err(_) => bail!("daemon returned {status}"),
            }
        }
        Ok((status, value))
    }
}

/// Yields each SSE `data:` payload of a streaming response as JSON.
pub async fn for_each_sse(
    resp: Response<Incoming>,
    mut f: impl FnMut(Value) -> Result<()>,
) -> Result<()> {
    let mut body = resp.into_body();
    let mut buf = String::new();
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame?.into_data() {
            buf.push_str(&String::from_utf8_lossy(&data));
        }
        while let Some(end) = buf.find("\n\n") {
            let chunk: String = buf.drain(..end + 2).collect();
            for line in chunk.lines() {
                if let Some(d) = line.strip_prefix("data:") {
                    f(serde_json::from_str(d.trim())?)?;
                }
            }
        }
    }
    Ok(())
}

/// Yields each line of an NDJSON response as JSON.
pub async fn for_each_line(
    resp: Response<Incoming>,
    mut f: impl FnMut(Value) -> Result<()>,
) -> Result<()> {
    let mut body = resp.into_body();
    let mut buf = Vec::new();
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame?.into_data() {
            buf.extend_from_slice(&data);
        }
        while let Some(end) = buf.iter().position(|b| *b == b'\n') {
            let line: Vec<u8> = buf.drain(..=end).collect();
            if line.len() > 1 {
                f(serde_json::from_slice(&line[..line.len() - 1])?)?;
            }
        }
    }
    Ok(())
}
