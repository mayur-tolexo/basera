//! The daemon's end of an agent's ports socket. Asking for a port sends `Connect` to the
//! agent's pid 1; a child it forks connects to the port inside the sandbox and dials this
//! socket back with an [`IngressHello`], which pairs the connection with the waiting request.

use basera_platform::PlatformError;
use basera_policy::wire::IngressHello;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::oneshot;

/// How long a request waits for the sandbox to dial back.
const DIAL_BACK: Duration = Duration::from_secs(5);
/// A hello is one short JSON line.
const MAX_HELLO: usize = 512;

type Waiting = Mutex<HashMap<u64, oneshot::Sender<Result<UnixStream, String>>>>;

pub struct Ingress {
    path: PathBuf,
    waiting: Arc<Waiting>,
    next: AtomicU64,
    accept: tokio::task::JoinHandle<()>,
}

impl std::fmt::Debug for Ingress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ingress").field("path", &self.path).finish()
    }
}

impl Drop for Ingress {
    fn drop(&mut self) {
        self.accept.abort();
        let _ = std::fs::remove_file(&self.path);
    }
}

impl Ingress {
    /// Listens at `path`, replacing a stale socket a crashed daemon left there.
    pub fn bind(path: &Path) -> io::Result<Arc<Self>> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let _ = std::fs::remove_file(path);
        let listener = UnixListener::bind(path)?;
        let waiting: Arc<Waiting> = Arc::default();
        let routes = waiting.clone();
        let accept = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let routes = routes.clone();
                tokio::spawn(async move { pair(stream, &routes).await });
            }
        });
        Ok(Arc::new(Self {
            path: path.to_path_buf(),
            waiting,
            next: AtomicU64::new(1),
            accept,
        }))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Asks for a connection to `port`: `send` delivers the `Connect` carrying the id it is
    /// given, then this waits for the sandbox to dial back.
    pub async fn connect<F, Fut>(&self, port: u16, send: F) -> Result<UnixStream, PlatformError>
    where
        F: FnOnce(u64) -> Fut,
        Fut: std::future::Future<Output = io::Result<()>>,
    {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.waiting
            .lock()
            .map_err(|_| PlatformError::Driver("ingress table poisoned".into()))?
            .insert(id, tx);
        // However this ends (an answer, a timeout, a caller that went away), the id is dropped.
        let _forget = Forget(&self.waiting, id);
        send(id).await.map_err(PlatformError::Io)?;
        match tokio::time::timeout(DIAL_BACK, rx).await {
            Ok(Ok(Ok(stream))) => Ok(stream),
            Ok(Ok(Err(why))) => Err(PlatformError::Refused(format!(
                "nothing accepted a connection on port {port}: {why}"
            ))),
            // The sender went away without an answer: the agent's pid 1 is gone.
            Ok(Err(_)) => Err(PlatformError::Driver(format!(
                "the agent stopped before port {port} answered"
            ))),
            Err(_) => Err(PlatformError::Timeout(format!(
                "the agent did not reach port {port} within {}s",
                DIAL_BACK.as_secs()
            ))),
        }
    }
}

struct Forget<'a>(&'a Waiting, u64);

impl Drop for Forget<'_> {
    fn drop(&mut self) {
        if let Ok(mut w) = self.0.lock() {
            w.remove(&self.1);
        }
    }
}

/// Reads one hello and hands the stream to the request it names.
async fn pair(mut stream: UnixStream, routes: &Waiting) {
    let Ok(Ok(hello)) = tokio::time::timeout(DIAL_BACK, read_hello(&mut stream)).await else {
        return;
    };
    let Some(tx) = routes.lock().ok().and_then(|mut w| w.remove(&hello.id)) else {
        return;
    };
    let _ = tx.send(match hello.error {
        None => Ok(stream),
        Some(why) => Err(why),
    });
}

/// Byte by byte, so nothing after the newline (the relayed data) is consumed.
async fn read_hello(stream: &mut UnixStream) -> io::Result<IngressHello> {
    let mut line = Vec::with_capacity(64);
    loop {
        let b = stream.read_u8().await?;
        if b == b'\n' {
            break;
        }
        if line.len() >= MAX_HELLO {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "hello too long"));
        }
        line.push(b);
    }
    serde_json::from_slice(&line).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use tokio::io::AsyncWriteExt;

    /// Plays the sandbox: dials back with a hello, then echoes, or reports `error`.
    fn dial_back(path: PathBuf, id: u64, error: Option<&'static str>) {
        tokio::spawn(async move {
            let mut s = UnixStream::connect(&path).await.unwrap();
            let hello = IngressHello {
                id,
                error: error.map(str::to_owned),
            };
            let mut line = serde_json::to_vec(&hello).unwrap();
            line.push(b'\n');
            // The hello and the first relayed bytes may arrive together.
            line.extend_from_slice(b"greeting;");
            s.write_all(&line).await.unwrap();
            if error.is_none() {
                let mut buf = [0u8; 5];
                s.read_exact(&mut buf).await.unwrap();
                s.write_all(&buf).await.unwrap();
            }
        });
    }

    #[tokio::test]
    async fn a_dial_back_reaches_its_request_with_the_bytes_after_the_hello() {
        let dir = tempfile::tempdir().unwrap();
        let ing = Ingress::bind(&dir.path().join("ports.sock")).unwrap();
        let path = ing.path().to_path_buf();
        let mut s = ing
            .connect(8000, |id| {
                dial_back(path, id, None);
                async { Ok(()) }
            })
            .await
            .unwrap();
        let mut first = [0u8; 9];
        s.read_exact(&mut first).await.unwrap();
        assert_eq!(&first, b"greeting;");
        s.write_all(b"hello").await.unwrap();
        let mut echo = [0u8; 5];
        s.read_exact(&mut echo).await.unwrap();
        assert_eq!(&echo, b"hello");
    }

    #[tokio::test]
    async fn a_closed_port_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let ing = Ingress::bind(&dir.path().join("ports.sock")).unwrap();
        let path = ing.path().to_path_buf();
        let err = ing
            .connect(9, |id| {
                dial_back(path, id, Some("Connection refused (os error 111)"));
                async { Ok(()) }
            })
            .await
            .unwrap_err();
        assert!(matches!(err, PlatformError::Refused(_)), "{err}");
    }

    #[tokio::test]
    async fn a_failed_send_and_a_stranger_leave_nothing_waiting() {
        let dir = tempfile::tempdir().unwrap();
        let ing = Ingress::bind(&dir.path().join("ports.sock")).unwrap();
        let err = ing
            .connect(80, |_| async { Err(io::Error::other("pid 1 is gone")) })
            .await
            .unwrap_err();
        assert!(matches!(err, PlatformError::Io(_)), "{err}");
        assert!(ing.waiting.lock().unwrap().is_empty());
        // A hello for an id nobody waits for is dropped, not paired.
        let mut s = UnixStream::connect(ing.path()).await.unwrap();
        s.write_all(b"{\"id\":424242}\n").await.unwrap();
        let mut buf = [0u8; 1];
        assert_eq!(s.read(&mut buf).await.unwrap(), 0);
    }
}
