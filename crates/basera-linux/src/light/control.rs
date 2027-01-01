//! The daemon's end of an agent's control socket: sends `Spawn` and `Signal` requests to the
//! agent's pid 1 and routes its replies to whichever command they belong to.

use basera_platform::TraceEvent;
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
    trace: Option<Tracer>,
}

/// Reports what pid 1 runs: each command's program when it starts, its code when it exits.
struct Tracer {
    tx: mpsc::Sender<TraceEvent>,
    /// Argv by command id until it starts, then its pid until it exits.
    running: Mutex<HashMap<u64, Result<i32, Vec<String>>>>,
    /// Events a full channel refused, reported as one `Dropped` once there is room.
    dropped: AtomicU64,
}

impl Tracer {
    fn send(&self, ev: TraceEvent) {
        let lost = self.dropped.swap(0, Ordering::Relaxed);
        if lost > 0
            && self
                .tx
                .try_send(TraceEvent::Dropped { count: lost })
                .is_err()
        {
            self.dropped.fetch_add(lost + 1, Ordering::Relaxed);
            return;
        }
        if self.tx.try_send(ev).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn saw(&self, ev: &FromInit) {
        let Ok(mut r) = self.running.lock() else {
            return;
        };
        let out = match ev {
            FromInit::Started { id, pid } => match r.insert(*id, Ok(*pid)) {
                Some(Err(mut argv)) if !argv.is_empty() => Some(TraceEvent::Exec {
                    pid: *pid,
                    program: argv.remove(0),
                    args: argv,
                }),
                _ => None,
            },
            FromInit::Exited { id, code, .. } => match r.remove(id) {
                Some(Ok(pid)) => Some(TraceEvent::Exit {
                    pid,
                    exit_code: *code,
                }),
                _ => None,
            },
            FromInit::Failed { id, .. } => {
                r.remove(id);
                None
            }
            FromInit::Output { .. } | FromInit::Reclaimed { .. } => None,
        };
        drop(r);
        if let Some(ev) = out {
            self.send(ev);
        }
    }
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
    /// Takes the daemon's end of the socket and starts routing replies; with `trace`, also
    /// reports every command's start and exit there.
    pub fn start(fd: OwnedFd, trace: Option<mpsc::Sender<TraceEvent>>) -> io::Result<Arc<Self>> {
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
            trace: trace.map(|tx| Tracer {
                tx,
                running: Mutex::default(),
                dropped: AtomicU64::new(0),
            }),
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
                    if let Some(t) = &me.trace {
                        t.saw(&ev);
                    }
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
        self.spawn_with(argv, env, cwd, stdio, None, false).await
    }

    /// Like [`Control::spawn`], but `Started` comes only once the program is exec'd, so a
    /// missing or refused one is `Failed` first.
    pub async fn spawn_confirmed(
        &self,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: std::path::PathBuf,
        stdio: [&OwnedFd; 3],
    ) -> io::Result<(u64, Events)> {
        self.spawn_with(argv, env, cwd, stdio, None, true).await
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
        self.spawn_with(argv, env, cwd, [slave, slave, slave], Some(size), false)
            .await
    }

    async fn spawn_with(
        &self,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: std::path::PathBuf,
        stdio: [&OwnedFd; 3],
        tty: Option<TtySize>,
        confirm: bool,
    ) -> io::Result<(u64, Events)> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::unbounded_channel();
        self.pending
            .lock()
            .map_err(|_| io::Error::other("control table poisoned"))?
            .insert(id, tx);
        if let Some(t) = &self.trace
            && let Ok(mut r) = t.running.lock()
        {
            r.insert(id, Err(argv.clone()));
        }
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
                    streams: None,
                    confirm,
                    root: None,
                    window: None,
                },
                &fds,
            )
            .await
        {
            if let Ok(mut p) = self.pending.lock() {
                p.remove(&id);
            }
            if let Some(t) = &self.trace
                && let Ok(mut r) = t.running.lock()
            {
                r.remove(&id);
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
    pub async fn connect(&self, id: u64, port: u16, nonce: String) -> io::Result<()> {
        self.send(&ToInit::Connect { id, port, nonce }, &[]).await
    }

    /// Stops or continues every process of the agent except pid 1.
    pub async fn freeze(&self, frozen: bool) -> io::Result<()> {
        self.send(&ToInit::Freeze { frozen }, &[]).await
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use basera_platform::TraceEvent;

    fn reply(fd: &OwnedFd, ev: serde_json::Value) {
        fdpass::send(fd.as_raw_fd(), ev.to_string().as_bytes(), &[]).unwrap();
    }

    async fn next(rx: &mut mpsc::Receiver<TraceEvent>) -> TraceEvent {
        tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn every_command_pid_1_runs_is_traced_as_an_exec_and_an_exit() {
        let (ours, theirs) = fdpass::pair().unwrap();
        let (tx, mut trace) = mpsc::channel(16);
        let c = Control::start(ours, Some(tx)).unwrap();
        let null: OwnedFd = std::fs::File::open("/dev/null").unwrap().into();
        let argv = vec!["python3".into(), "-c".into(), "print(1)".into()];
        let (id, mut events) = c
            .spawn(argv, vec![], "/workspace".into(), [&null, &null, &null])
            .await
            .unwrap();
        reply(
            &theirs,
            serde_json::json!({"event": "started", "id": id, "pid": 42}),
        );
        reply(
            &theirs,
            serde_json::json!({"event": "exited", "id": id, "code": 3}),
        );
        assert_eq!(
            next(&mut trace).await,
            TraceEvent::Exec {
                pid: 42,
                program: "python3".into(),
                args: vec!["-c".into(), "print(1)".into()],
            }
        );
        assert_eq!(
            next(&mut trace).await,
            TraceEvent::Exit {
                pid: 42,
                exit_code: 3
            }
        );
        // The command's own caller still sees its replies.
        assert!(matches!(
            events.recv().await,
            Some(FromInit::Started { pid: 42, .. })
        ));
        assert!(matches!(
            events.recv().await,
            Some(FromInit::Exited { code: 3, .. })
        ));
    }
}
