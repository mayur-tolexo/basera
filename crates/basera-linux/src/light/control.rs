//! The daemon's end of an agent's control socket: sends `Spawn` and `Signal` requests to the
//! agent's pid 1 and routes its replies to whichever command they belong to.

use basera_policy::fdpass;
use basera_policy::wire::{FromInit, MAX_MESSAGE, ToInit, TtySize};
use std::collections::HashMap;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::unix::AsyncFd;
use tokio::sync::mpsc;

pub struct Control {
    fd: AsyncFd<OwnedFd>,
    /// True once pid 1 has gone.
    closed: tokio::sync::watch::Sender<bool>,
    pending: Mutex<HashMap<u64, mpsc::UnboundedSender<FromInit>>>,
    next: AtomicU64,
}

impl std::fmt::Debug for Control {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Control")
            .field("fd", &self.fd.get_ref().as_raw_fd())
            .finish()
    }
}

/// Replies for one command. Ends (yields `None`) if the agent's pid 1 goes away.
pub type Events = mpsc::UnboundedReceiver<FromInit>;

impl Control {
    /// Takes the daemon's end of the socket and starts routing replies.
    pub fn start(fd: OwnedFd) -> io::Result<Arc<Self>> {
        // SAFETY: fcntl on a descriptor we own.
        unsafe {
            let flags = libc::fcntl(fd.as_raw_fd(), libc::F_GETFL);
            libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK);
        }
        // SAFETY: the AsyncFd owns the descriptor, so it stays open for as long as it is
        // registered and is closed only when the AsyncFd is dropped.
        let fd = unsafe { AsyncFd::register(fd)? };
        let me = Arc::new(Self {
            fd,
            closed: tokio::sync::watch::channel(false).0,
            pending: Mutex::default(),
            next: AtomicU64::new(1),
        });
        let reader = Arc::downgrade(&me);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                let Some(me) = reader.upgrade() else { return };
                let got = loop {
                    let Ok(mut guard) = me.fd.readable().await else {
                        break None;
                    };
                    match guard.try_io(|inner| fdpass::recv(inner.get_ref().as_raw_fd(), &mut buf))
                    {
                        Ok(Ok((0, _))) | Ok(Err(_)) => break None,
                        Ok(Ok((n, _))) => break Some(n),
                        Err(_would_block) => continue,
                    }
                };
                let Some(n) = got else {
                    // pid 1 is gone: every waiting command sees its channel close.
                    if let Ok(mut p) = me.pending.lock() {
                        p.clear();
                    }
                    me.closed.send_replace(true);
                    return;
                };
                if let Ok(ev) = serde_json::from_slice::<FromInit>(&buf[..n]) {
                    let id = ev.id();
                    let done = matches!(ev, FromInit::Exited { .. });
                    if let Ok(mut p) = me.pending.lock() {
                        if let Some(tx) = p.get(&id) {
                            let _ = tx.send(ev);
                        }
                        if done {
                            p.remove(&id);
                        }
                    }
                }
            }
        });
        Ok(me)
    }

    pub fn closed(&self) -> tokio::sync::watch::Receiver<bool> {
        self.closed.subscribe()
    }

    async fn send(&self, msg: &ToInit, fds: &[RawFd]) -> io::Result<()> {
        let body = serde_json::to_vec(msg).map_err(io::Error::other)?;
        if body.len() > MAX_MESSAGE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "command line and environment exceed 192 KiB",
            ));
        }
        loop {
            let mut guard = self.fd.writable().await?;
            match guard.try_io(|inner| fdpass::send(inner.get_ref().as_raw_fd(), &body, fds)) {
                Ok(r) => return r,
                Err(_would_block) => continue,
            }
        }
    }

    /// Asks pid 1 to run a command with these stdio descriptors. The caller drops its copies
    /// once this returns.
    pub async fn spawn(
        &self,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: std::path::PathBuf,
        stdio: [&OwnedFd; 3],
    ) -> io::Result<(u64, Events)> {
        self.spawn_with(argv, env, cwd, stdio, None).await
    }

    /// Like [`Control::spawn`], with the three descriptors being a terminal's slave end: the
    /// command becomes its session leader.
    pub async fn spawn_tty(
        &self,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: std::path::PathBuf,
        slave: &OwnedFd,
        size: TtySize,
    ) -> io::Result<(u64, Events)> {
        self.spawn_with(argv, env, cwd, [slave, slave, slave], Some(size))
            .await
    }

    async fn spawn_with(
        &self,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: std::path::PathBuf,
        stdio: [&OwnedFd; 3],
        tty: Option<TtySize>,
    ) -> io::Result<(u64, Events)> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::unbounded_channel();
        self.pending
            .lock()
            .map_err(|_| io::Error::other("control table poisoned"))?
            .insert(id, tx);
        let fds = stdio.map(|f| f.as_raw_fd());
        if let Err(e) = self
            .send(
                &ToInit::Spawn {
                    id,
                    argv,
                    env,
                    cwd,
                    stdin: false,
                    tty,
                },
                &fds,
            )
            .await
        {
            if let Ok(mut p) = self.pending.lock() {
                p.remove(&id);
            }
            return Err(e);
        }
        Ok((id, rx))
    }

    /// Signals the command's whole process group.
    pub async fn signal(&self, id: u64, signal: i32) {
        let _ = self.send(&ToInit::Signal { id, signal }, &[]).await;
    }

    /// Asks pid 1 to connect to `port` inside the agent and dial the ports socket back.
    pub async fn connect(&self, id: u64, port: u16) -> io::Result<()> {
        self.send(&ToInit::Connect { id, port }, &[]).await
    }

    /// Stops or continues every process of the agent except pid 1.
    pub async fn freeze(&self, frozen: bool) -> io::Result<()> {
        self.send(&ToInit::Freeze { frozen }, &[]).await
    }
}
