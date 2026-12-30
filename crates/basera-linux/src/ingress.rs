//! The daemon's end of an agent's ports socket. Asking for a port sends `Connect` to the
//! agent's pid 1; a child it forks connects to the port inside the sandbox and dials this
//! socket back with an [`IngressHello`], which pairs the connection with the waiting request.

use basera_platform::PlatformError;
use basera_policy::wire::{Dial, IngressHello};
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
/// A hello, or a file change's answer, is one short JSON line.
const MAX_HELLO: usize = 512;
/// A real dial-back sends its hello at once; a connection that doesn't is let go.
const HELLO_WAIT: Duration = Duration::from_secs(1);
/// Connections one agent may have waiting for their hello, so a sandbox can't take the
/// shared daemon's file descriptors.
const MAX_PENDING: usize = 64;
/// How long accepting pauses after an error, such as the daemon running out of descriptors.
const ACCEPT_RETRY: Duration = Duration::from_millis(100);

/// A request waiting for its dial-back.
struct Pending {
    nonce: String,
    /// A hello without the nonce is refused; off for a restored pid 1 that predates nonces.
    strict: bool,
    tx: oneshot::Sender<Result<UnixStream, String>>,
}

type Waiting = Mutex<HashMap<u64, Pending>>;

/// 128 random bits, hex: the ids are sequential, so they alone would let a guess answer.
fn nonce() -> io::Result<String> {
    let mut b = [0u8; 16];
    // SAFETY: getrandom fills our buffer of the length passed.
    if unsafe { libc::getrandom(b.as_mut_ptr().cast(), b.len(), 0) } != b.len() as isize {
        return Err(io::Error::last_os_error());
    }
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}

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
        let pending = Arc::new(tokio::sync::Semaphore::new(MAX_PENDING));
        let accept = tokio::spawn(async move {
            let mut warned: Option<std::time::Instant> = None;
            loop {
                let stream = match listener.accept().await {
                    Ok((s, _)) => s,
                    Err(_) => {
                        tokio::time::sleep(ACCEPT_RETRY).await;
                        continue;
                    }
                };
                // Over the cap the connection is closed at once, freeing its descriptor.
                let Ok(permit) = pending.clone().try_acquire_owned() else {
                    if warned.is_none_or(|t| t.elapsed() >= Duration::from_secs(60)) {
                        warned = Some(std::time::Instant::now());
                        tracing::warn!(
                            cap = MAX_PENDING,
                            "ports: an agent has too many connections waiting for a hello; new ones are closed"
                        );
                    }
                    continue;
                };
                let routes = routes.clone();
                tokio::spawn(async move { pair(stream, &routes, permit).await });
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

    /// Asks for a connection to `port`: `send` delivers the `Connect` carrying the id and nonce
    /// it is given, then this waits for the sandbox to dial back.
    pub async fn connect<F, Fut>(
        &self,
        port: u16,
        strict: bool,
        send: F,
    ) -> Result<UnixStream, PlatformError>
    where
        F: FnOnce(u64, String) -> Fut,
        Fut: std::future::Future<Output = io::Result<()>>,
    {
        match self.dial(strict, send).await? {
            Dialed::Stream(stream) => Ok(stream),
            Dialed::Refused(why) => Err(PlatformError::Refused(format!(
                "nothing accepted a connection on port {port}: {why}"
            ))),
            Dialed::Gone => Err(PlatformError::Driver(format!(
                "the agent stopped before port {port} answered"
            ))),
            Dialed::Late => Err(PlatformError::Timeout(format!(
                "the agent did not reach port {port} within {}s",
                DIAL_BACK.as_secs()
            ))),
        }
    }

    /// `send` delivers a request carrying the id and nonce it is given; this waits for the
    /// sandbox to dial back with them. Unless `strict`, a hello without a nonce is taken too.
    pub async fn dial<F, Fut>(&self, strict: bool, send: F) -> Result<Dialed, PlatformError>
    where
        F: FnOnce(u64, String) -> Fut,
        Fut: std::future::Future<Output = io::Result<()>>,
    {
        let expected = self.expect(1, strict)?;
        let d = expected.dials()[0].clone();
        send(d.id, d.nonce).await.map_err(PlatformError::Io)?;
        Ok(expected.wait().await.remove(0))
    }

    /// Registers `n` dial-backs a request will ask for: send it with [`Expected::dials`], then
    /// [`Expected::wait`]. Dropping it forgets them.
    pub fn expect(&self, n: usize, strict: bool) -> Result<Expected<'_>, PlatformError> {
        let mut dials = Vec::with_capacity(n);
        let mut rx = Vec::with_capacity(n);
        let mut forget = Vec::with_capacity(n);
        for _ in 0..n {
            let id = self.next.fetch_add(1, Ordering::Relaxed);
            let nonce = nonce()?;
            let (tx, r) = oneshot::channel();
            let pending = Pending {
                nonce: nonce.clone(),
                strict,
                tx,
            };
            self.waiting
                .lock()
                .map_err(|_| PlatformError::Driver("ingress table poisoned".into()))?
                .insert(id, pending);
            // However this ends (an answer, a timeout, a caller that went away), the id is dropped.
            forget.push(Forget(&self.waiting, id));
            dials.push(Dial { id, nonce });
            rx.push(r);
        }
        Ok(Expected {
            dials,
            rx,
            _forget: forget,
        })
    }
}

/// Dial-backs a request is about to ask for (see [`Ingress::expect`]).
pub struct Expected<'a> {
    dials: Vec<Dial>,
    rx: Vec<oneshot::Receiver<Result<UnixStream, String>>>,
    _forget: Vec<Forget<'a>>,
}

impl std::fmt::Debug for Expected<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Expected")
            .field("dials", &self.dials)
            .finish()
    }
}

impl Expected<'_> {
    /// The hellos the request carries, in the order [`Self::wait`] answers them.
    pub fn dials(&self) -> &[Dial] {
        &self.dials
    }

    /// Each dial-back, within [`DIAL_BACK`] of the call for all of them.
    pub async fn wait(self) -> Vec<Dialed> {
        let deadline = tokio::time::Instant::now() + DIAL_BACK;
        let mut out = Vec::with_capacity(self.rx.len());
        for rx in self.rx {
            out.push(match tokio::time::timeout_at(deadline, rx).await {
                Ok(Ok(Ok(stream))) => Dialed::Stream(stream),
                Ok(Ok(Err(why))) => Dialed::Refused(why),
                // The sender went away without an answer: the agent's pid 1 is gone.
                Ok(Err(_)) => Dialed::Gone,
                Err(_) => Dialed::Late,
            });
        }
        out
    }
}

/// How a [`Ingress::dial`] ended.
#[derive(Debug)]
pub enum Dialed {
    Stream(UnixStream),
    /// The hello named an error.
    Refused(String),
    /// The agent's pid 1 went away first.
    Gone,
    /// Nothing dialled back within [`DIAL_BACK`].
    Late,
}

struct Forget<'a>(&'a Waiting, u64);

impl Drop for Forget<'_> {
    fn drop(&mut self) {
        if let Ok(mut w) = self.0.lock() {
            w.remove(&self.1);
        }
    }
}

/// Reads one hello and hands the stream to the request it names, if it carries its nonce; a
/// wrong one leaves the request waiting for the right one.
async fn pair(mut stream: UnixStream, routes: &Waiting, permit: tokio::sync::OwnedSemaphorePermit) {
    let hello = tokio::time::timeout(HELLO_WAIT, read_hello(&mut stream)).await;
    drop(permit);
    let Ok(Ok(hello)) = hello else {
        return;
    };
    let tx = routes.lock().ok().and_then(|mut w| {
        let p = w.get(&hello.id)?;
        let unsigned = hello.nonce.is_empty() && !p.strict;
        (unsigned || hello.nonce == p.nonce).then(|| w.remove(&hello.id))?
    });
    let Some(Pending { tx, .. }) = tx else {
        return;
    };
    let _ = tx.send(match hello.error {
        None => Ok(stream),
        Some(why) => Err(why),
    });
}

async fn read_hello(stream: &mut UnixStream) -> io::Result<IngressHello> {
    let line = read_line(stream).await?;
    serde_json::from_slice(&line).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// One short line, byte by byte, so nothing after the newline (relayed data) is consumed.
pub(crate) async fn read_line(stream: &mut UnixStream) -> io::Result<Vec<u8>> {
    let mut line = Vec::with_capacity(64);
    loop {
        let b = stream.read_u8().await?;
        if b == b'\n' {
            return Ok(line);
        }
        if line.len() >= MAX_HELLO {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "hello too long"));
        }
        line.push(b);
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use tokio::io::AsyncWriteExt;

    /// Plays the sandbox: dials back with a hello, then echoes, or reports `error`.
    fn dial_back(path: PathBuf, id: u64, nonce: String, error: Option<&'static str>) {
        tokio::spawn(async move {
            let mut s = UnixStream::connect(&path).await.unwrap();
            let hello = IngressHello {
                id,
                nonce,
                error: error.map(str::to_owned),
            };
            let mut line = serde_json::to_vec(&hello).unwrap();
            line.push(b'\n');
            // The hello and the first relayed bytes may arrive together.
            line.extend_from_slice(b"greeting;");
            s.write_all(&line).await.unwrap();
            // A hello that wasn't paired finds the stream closed.
            let mut buf = [0u8; 5];
            if error.is_none() && s.read_exact(&mut buf).await.is_ok() {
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
            .connect(8000, true, |id, nonce| {
                dial_back(path, id, nonce, None);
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
    async fn idle_connections_are_capped_and_let_go() {
        let dir = tempfile::tempdir().unwrap();
        let ing = Ingress::bind(&dir.path().join("ports.sock")).unwrap();
        let mut idle = Vec::new();
        for _ in 0..MAX_PENDING {
            idle.push(UnixStream::connect(ing.path()).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        let closed = |mut s: UnixStream, within: Duration| async move {
            let mut b = [0u8; 1];
            let r = tokio::time::timeout(within, s.read(&mut b)).await;
            matches!(r, Ok(Ok(0)) | Ok(Err(_)))
        };
        let over = UnixStream::connect(ing.path()).await.unwrap();
        assert!(
            closed(over, Duration::from_millis(500)).await,
            "over the cap: closed at once"
        );
        let held = idle.pop().unwrap();
        assert!(closed(held, HELLO_WAIT * 3).await, "no hello: let go");
        drop(idle);
        let path = ing.path().to_path_buf();
        let s = ing
            .connect(8000, true, |id, nonce| {
                dial_back(path, id, nonce, None);
                async { Ok(()) }
            })
            .await;
        assert!(s.is_ok(), "a real dial-back still pairs");
    }

    #[tokio::test]
    async fn a_closed_port_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let ing = Ingress::bind(&dir.path().join("ports.sock")).unwrap();
        let path = ing.path().to_path_buf();
        let err = ing
            .connect(9, true, |id, nonce| {
                dial_back(path, id, nonce, Some("Connection refused (os error 111)"));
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
            .connect(80, true, |_, _| async {
                Err(io::Error::other("pid 1 is gone"))
            })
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

    #[tokio::test]
    async fn only_the_requests_nonce_answers_it() {
        let dir = tempfile::tempdir().unwrap();
        let ing = Ingress::bind(&dir.path().join("ports.sock")).unwrap();
        let path = ing.path().to_path_buf();
        let mut s = ing
            .connect(8000, true, |id, nonce| {
                // A guess at the id comes first and is dropped; the request still pairs.
                dial_back(path.clone(), id, "0".repeat(32), None);
                dial_back(path.clone(), id, String::new(), None);
                let path = path.clone();
                async move {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    dial_back(path, id, nonce, None);
                    Ok(())
                }
            })
            .await
            .unwrap();
        let mut first = [0u8; 9];
        s.read_exact(&mut first).await.unwrap();
        assert_eq!(&first, b"greeting;");
        // A pid 1 restored from before nonces answers without one.
        let path = ing.path().to_path_buf();
        ing.connect(8000, false, |id, _| {
            dial_back(path, id, String::new(), None);
            async { Ok(()) }
        })
        .await
        .unwrap();
        assert_ne!(nonce().unwrap(), nonce().unwrap());
        assert_eq!(nonce().unwrap().len(), 32);
    }
}
