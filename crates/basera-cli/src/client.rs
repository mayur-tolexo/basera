//! A minimal HTTP/1.1 client for the daemon's Unix socket.

use anyhow::{Context, Result, bail};
use basera_api::ApiError;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct Client {
    socket: PathBuf,
}

impl Client {
    pub fn new(socket: PathBuf) -> Self {
        Self { socket }
    }

    pub async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Response<Incoming>> {
        let stream = tokio::net::UnixStream::connect(&self.socket)
            .await
            .with_context(|| {
                format!(
                    "connect to baserad at {} (is it running?)",
                    self.socket.display()
                )
            })?;
        let (mut sender, conn) =
            hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
        tokio::spawn(conn);
        let bytes = match body {
            Some(v) => Bytes::from(serde_json::to_vec(v)?),
            None => Bytes::new(),
        };
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "basera")
            .header("content-type", "application/json")
            .body(Full::new(bytes))?;
        Ok(sender.send_request(req).await?)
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
