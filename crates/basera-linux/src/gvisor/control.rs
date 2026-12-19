//! The daemon's end of a gVisor agent's control socket: framed requests out, framed replies
//! routed to the command they belong to.

use basera_policy::wire::{self, FromInit, ToInit, TtySize};
use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixListener;
use tokio::net::unix::OwnedWriteHalf;
use tokio::sync::mpsc;

pub type Events = mpsc::UnboundedReceiver<FromInit>;

pub struct FramedControl {
    writer: tokio::sync::Mutex<OwnedWriteHalf>,
    /// True once the sandbox's pid 1 has gone (crashed, killed or checkpointed).
    closed: tokio::sync::watch::Sender<bool>,
    pending: Arc<Mutex<HashMap<u64, mpsc::UnboundedSender<FromInit>>>>,
    next: AtomicU64,
}

impl std::fmt::Debug for FramedControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FramedControl").finish()
    }
}

impl FramedControl {
    /// Waits for the zygote to connect, then routes its replies. `next_id` continues the id
    /// sequence of a restored sandbox, whose commands kept their ids.
    pub async fn accept(
        listener: &UnixListener,
        wait: Duration,
        next_id: u64,
    ) -> io::Result<Arc<Self>> {
        let (stream, _) = tokio::time::timeout(wait, listener.accept())
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "the sandbox did not connect")
            })??;
        let (mut reader, writer) = stream.into_split();
        let pending: Arc<Mutex<HashMap<u64, mpsc::UnboundedSender<FromInit>>>> = Arc::default();
        let routes = pending.clone();
        let (closed, _) = tokio::sync::watch::channel(false);
        let gone = closed.clone();
        tokio::spawn(async move {
            loop {
                let mut len = [0u8; 4];
                if reader.read_exact(&mut len).await.is_err() {
                    break;
                }
                let n = u32::from_be_bytes(len) as usize;
                if n > wire::MAX_MESSAGE * 2 {
                    break;
                }
                let mut body = vec![0u8; n];
                if reader.read_exact(&mut body).await.is_err() {
                    break;
                }
                let Ok(ev) = serde_json::from_slice::<FromInit>(&body) else {
                    continue;
                };
                let id = ev.id();
                let done = matches!(ev, FromInit::Exited { .. });
                if let Ok(mut p) = routes.lock() {
                    if let Some(tx) = p.get(&id) {
                        let _ = tx.send(ev);
                    }
                    if done {
                        p.remove(&id);
                    }
                }
            }
            // The sandbox is gone or was checkpointed: every waiting command sees its channel end.
            if let Ok(mut p) = routes.lock() {
                p.clear();
            }
            gone.send_replace(true);
        });
        Ok(Arc::new(Self {
            writer: tokio::sync::Mutex::new(writer),
            closed,
            pending,
            next: AtomicU64::new(next_id),
        }))
    }

    pub fn closed(&self) -> tokio::sync::watch::Receiver<bool> {
        self.closed.subscribe()
    }

    pub fn next_id(&self) -> u64 {
        self.next.load(Ordering::Relaxed)
    }

    async fn send(&self, msg: &ToInit) -> io::Result<()> {
        let mut buf = vec![];
        wire::write_frame(&mut buf, msg)?;
        self.writer.lock().await.write_all(&buf).await
    }

    /// Routes replies for `id` to a new channel: for a new command, or for one that survived a
    /// checkpoint and now talks over this connection.
    pub fn subscribe(&self, id: u64) -> io::Result<Events> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.pending
            .lock()
            .map_err(|_| io::Error::other("control table poisoned"))?
            .insert(id, tx);
        Ok(rx)
    }

    pub async fn spawn(
        &self,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: std::path::PathBuf,
        stdin: bool,
    ) -> io::Result<(u64, Events)> {
        self.spawn_with(argv, env, cwd, stdin, None, None, false)
            .await
    }

    /// Starts the display controller (RFC-0010): a command with piped stdin that may make its
    /// own user and mount namespace.
    pub async fn spawn_display(
        &self,
        argv: Vec<String>,
        env: Vec<(String, String)>,
    ) -> io::Result<(u64, Events)> {
        self.spawn_with(argv, env, "/".into(), true, None, None, true)
            .await
    }

    /// Runs a command whose stdin, stdout and stderr are connections it dials back with
    /// `streams`; only its start and exit come over this socket.
    pub async fn spawn_streams(
        &self,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: std::path::PathBuf,
        streams: [wire::Dial; 3],
    ) -> io::Result<(u64, Events)> {
        self.spawn_with(argv, env, cwd, false, None, Some(streams), false)
            .await
    }

    /// Runs a command on a terminal pid 1 opens in the sandbox; its output comes back framed
    /// as fd 1, and `input` and `resize` reach the terminal.
    pub async fn spawn_tty(
        &self,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: std::path::PathBuf,
        size: TtySize,
    ) -> io::Result<(u64, Events)> {
        self.spawn_with(argv, env, cwd, false, Some(size), None, false)
            .await
    }

    pub async fn resize(&self, id: u64, size: TtySize) {
        let _ = self
            .send(&ToInit::Resize {
                id,
                cols: size.cols,
                rows: size.rows,
            })
            .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn spawn_with(
        &self,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: std::path::PathBuf,
        stdin: bool,
        tty: Option<TtySize>,
        streams: Option<[wire::Dial; 3]>,
        display: bool,
    ) -> io::Result<(u64, Events)> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let rx = self.subscribe(id)?;
        if let Err(e) = self
            .send(&ToInit::Spawn {
                id,
                argv,
                env,
                cwd,
                stdin,
                tty,
                streams,
                confirm: false,
                root: display.then(|| basera_api::display::MOUNT.into()),
            })
            .await
        {
            if let Ok(mut p) = self.pending.lock() {
                p.remove(&id);
            }
            return Err(e);
        }
        Ok((id, rx))
    }

    pub async fn input(&self, id: u64, data: &[u8]) -> io::Result<()> {
        use base64::Engine;
        let data = base64::engine::general_purpose::STANDARD.encode(data);
        self.send(&ToInit::Input { id, data }).await
    }

    /// Ends a command's input once what was sent is written: it reads end of file.
    pub async fn close_input(&self, id: u64) -> io::Result<()> {
        self.send(&ToInit::CloseInput { id }).await
    }

    /// Asks the zygote to connect to `port` inside the sandbox and dial the ports socket back.
    pub async fn connect(&self, id: u64, port: u16, nonce: String) -> io::Result<()> {
        self.send(&ToInit::Connect { id, port, nonce }).await
    }

    /// Asks the zygote to make `change` in the workspace and dial the ports socket back.
    pub async fn file(&self, id: u64, nonce: String, change: wire::FileChange) -> io::Result<()> {
        self.send(&ToInit::File { id, nonce, change }).await
    }

    /// Asks the zygote to watch `path` in the workspace and dial the ports socket back.
    pub async fn watch(
        &self,
        id: u64,
        nonce: String,
        path: std::path::PathBuf,
        recursive: bool,
        max_depth: usize,
    ) -> io::Result<()> {
        self.send(&ToInit::Watch {
            id,
            nonce,
            path,
            recursive,
            max_depth,
        })
        .await
    }

    pub async fn signal(&self, id: u64, signal: i32) {
        let _ = self.send(&ToInit::Signal { id, signal }).await;
    }
}
