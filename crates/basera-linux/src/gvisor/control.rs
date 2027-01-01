//! The daemon's end of a gVisor agent's control socket: framed requests out, framed replies
//! routed to the command they belong to.

use basera_policy::wire::{self, FromInit, Reconnect, ToInit, TtySize};
use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::unix::OwnedWriteHalf;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;

pub type Events = mpsc::UnboundedReceiver<FromInit>;

/// How long a connection to a restored sandbox has to prove it is pid 1.
const HELLO_WAIT: Duration = Duration::from_secs(1);
/// Connections still to prove themselves beyond which more are closed unread, so a process
/// that floods the socket can't hold the daemon's memory.
const MAX_UNPROVEN: usize = 8;
/// A hello is one short line; anything longer is not one, and isn't read.
const MAX_HELLO: usize = 512;

/// Which connection becomes the control channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Accept {
    /// The first, given a token: a fresh start, where pid 1 is the only process.
    First,
    /// The first, given nothing: a checkpoint whose pid 1 may predate tokens.
    Legacy,
    /// The first whose hello carries one of these tokens, given a new one: a restore.
    Proven(Vec<String>),
}

fn token() -> io::Result<String> {
    let mut b = [0u8; 16];
    // SAFETY: getrandom fills our buffer of the length passed.
    if unsafe { libc::getrandom(b.as_mut_ptr().cast(), b.len(), 0) } != b.len() as isize {
        return Err(io::Error::last_os_error());
    }
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}

async fn read_body(reader: &mut (impl AsyncReadExt + Unpin)) -> io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    reader.read_exact(&mut len).await?;
    let n = u32::from_be_bytes(len) as usize;
    if n > wire::MAX_MESSAGE * 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut body = vec![0u8; n];
    reader.read_exact(&mut body).await?;
    Ok(body)
}

/// After a restore every process in the sandbox may be dialling: only a first frame that is a
/// hello with `token` wins, and every other connection is closed.
async fn read_hello(stream: &mut UnixStream) -> Option<Reconnect> {
    let mut len = [0u8; 4];
    stream.read_exact(&mut len).await.ok()?;
    let n = u32::from_be_bytes(len) as usize;
    if n > MAX_HELLO {
        return None;
    }
    let mut body = vec![0u8; n];
    stream.read_exact(&mut body).await.ok()?;
    serde_json::from_slice(&body).ok()
}

/// Returns the connection and the token it proved itself with.
async fn proven(listener: &UnixListener, tokens: &[String]) -> io::Result<(UnixStream, String)> {
    let mut unproven = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                // Out of descriptors, say: try again until the caller's wait runs out.
                let Ok((mut stream, _)) = accepted else {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                };
                if unproven.len() >= MAX_UNPROVEN {
                    continue;
                }
                let tokens = tokens.to_vec();
                unproven.spawn(async move {
                    let Reconnect::Hello { token } =
                        tokio::time::timeout(HELLO_WAIT, read_hello(&mut stream)).await.ok()??;
                    // Not `any`: every comparison runs, so timing says nothing either.
                    let ok = tokens.iter().fold(false, |ok, t| ok | same(&token, t));
                    ok.then_some((stream, token))
                });
            }
            Some(done) = unproven.join_next() => {
                if let Ok(Some(won)) = done {
                    return Ok(won);
                }
            }
        }
    }
}

/// Constant time, so how long a wrong guess takes says nothing about the token.
fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |d, (x, y)| d | (x ^ y)) == 0
}

type Routes = Arc<Mutex<HashMap<u64, mpsc::UnboundedSender<FromInit>>>>;

pub struct FramedControl {
    writer: Arc<tokio::sync::Mutex<OwnedWriteHalf>>,
    /// The writer, held from `expect_reconnect` until the connection is settled: sends wait
    /// for pid 1's new connection instead of going to one a checkpoint is closing.
    held: std::sync::Mutex<Option<tokio::sync::OwnedMutexGuard<OwnedWriteHalf>>>,
    /// True once the sandbox's pid 1 has gone (crashed, killed or checkpointed).
    closed: tokio::sync::watch::Sender<bool>,
    pending: Routes,
    next: AtomicU64,
    /// Which connection's end counts: bumped when a new one is expected, so the end of the old
    /// one, which a checkpoint that keeps the sandbox causes, is not its death.
    connection: Arc<AtomicU64>,
    /// The last connection whose end its reader saw.
    ended: Arc<AtomicU64>,
}

impl std::fmt::Debug for FramedControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FramedControl").finish()
    }
}

impl FramedControl {
    /// Waits for the zygote to connect, then routes its replies. `next_id` continues the id
    /// sequence of a restored sandbox, whose commands kept their ids. Returns the tokens a
    /// checkpoint's pid 1 may hold from now on: the new one, and the one it proved itself with,
    /// since a checkpoint may catch it before it reads the new one.
    pub async fn accept(
        listener: &UnixListener,
        wait: Duration,
        next_id: u64,
        how: Accept,
    ) -> io::Result<(Arc<Self>, Vec<String>)> {
        let (stream, proved) = tokio::time::timeout(wait, async {
            match &how {
                Accept::Proven(tokens) => proven(listener, tokens).await.map(|(s, t)| (s, Some(t))),
                Accept::First | Accept::Legacy => Ok((listener.accept().await?.0, None)),
            }
        })
        .await
        .map_err(|_| {
            let why = match how {
                Accept::Proven(_) => "no connection proved it was the restored pid 1",
                _ => "the sandbox did not connect",
            };
            io::Error::new(io::ErrorKind::TimedOut, why)
        })??;
        let control = Self::adopt(stream, next_id);
        if matches!(how, Accept::Legacy) {
            return Ok((control, Vec::new()));
        }
        let token = token()?;
        control
            .send(&ToInit::Token {
                token: token.clone(),
            })
            .await?;
        Ok((control, std::iter::once(token).chain(proved).collect()))
    }

    fn adopt(stream: UnixStream, next_id: u64) -> Arc<Self> {
        let (reader, writer) = stream.into_split();
        let (closed, _) = tokio::sync::watch::channel(false);
        let control = Arc::new(Self {
            writer: Arc::new(tokio::sync::Mutex::new(writer)),
            held: std::sync::Mutex::default(),
            closed,
            pending: Arc::default(),
            next: AtomicU64::new(next_id),
            connection: Arc::default(),
            ended: Arc::new(AtomicU64::new(u64::MAX)),
        });
        control.read(reader, 0);
        control
    }

    fn read(&self, mut reader: tokio::net::unix::OwnedReadHalf, connection: u64) {
        let routes = self.pending.clone();
        let gone = self.closed.clone();
        let current = self.connection.clone();
        let ended = self.ended.clone();
        tokio::spawn(async move {
            while let Ok(body) = read_body(&mut reader).await {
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
            ended.store(connection, Ordering::SeqCst);
            if current.load(Ordering::SeqCst) != connection {
                return;
            }
            // The sandbox is gone or was checkpointed: every waiting command sees its channel end.
            Self::end(&routes, &gone);
        });
    }

    fn end(routes: &Routes, gone: &tokio::sync::watch::Sender<bool>) {
        if let Ok(mut p) = routes.lock() {
            p.clear();
        }
        gone.send_replace(true);
    }

    /// The connection is about to end with the sandbox kept (a checkpoint that leaves it
    /// running): until `rejoin` or `give_up`, its end isn't the sandbox's death, and sends wait.
    pub async fn expect_reconnect(&self) {
        let writer = self.writer.clone().lock_owned().await;
        self.connection.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut h) = self.held.lock() {
            *h = Some(writer);
        }
    }

    fn release(&self) -> Option<tokio::sync::OwnedMutexGuard<OwnedWriteHalf>> {
        self.held.lock().ok().and_then(|mut h| h.take())
    }

    /// The checkpoint failed: if the connection is still open, its end counts again. Answers
    /// whether it was; if not, pid 1 is reconnecting and `rejoin` takes it.
    pub fn cancel_reconnect(&self) -> bool {
        let now = self.connection.load(Ordering::SeqCst);
        let open = self.ended.load(Ordering::SeqCst) != now.wrapping_sub(1);
        if open {
            self.connection.store(now.wrapping_sub(1), Ordering::SeqCst);
            self.release();
            // Its end may have come in between: then it is reported now.
            if self.ended.load(Ordering::SeqCst) == now.wrapping_sub(1) {
                Self::end(&self.pending, &self.closed);
            }
        }
        open
    }

    /// Takes pid 1's new connection, proved with one of `tokens`, on the same routes and id
    /// sequence, so every session carries on. Returns the tokens it may hold from now on.
    pub async fn rejoin(
        &self,
        listener: &UnixListener,
        wait: Duration,
        tokens: &[String],
    ) -> io::Result<Vec<String>> {
        let (stream, proved) = tokio::time::timeout(wait, proven(listener, tokens))
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "pid 1 did not come back after the checkpoint",
                )
            })??;
        let (reader, writer) = stream.into_split();
        match self.release() {
            Some(mut held) => *held = writer,
            None => *self.writer.lock().await = writer,
        }
        self.read(reader, self.connection.load(Ordering::SeqCst));
        let token = token()?;
        self.send(&ToInit::Token {
            token: token.clone(),
        })
        .await?;
        Ok(vec![token, proved])
    }

    /// Pid 1 didn't come back: every session ends, as with its death.
    pub fn give_up(&self) {
        self.connection.fetch_add(1, Ordering::SeqCst);
        Self::end(&self.pending, &self.closed);
        self.release();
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
        self.spawn_with(argv, env, cwd, stdin, None, None, false, None)
            .await
    }

    /// [`spawn`](Self::spawn), with pid 1 holding the command's output once `window` bytes of
    /// it are sent and not [`consumed`](Self::consumed). Only for a pid 1 that has windows.
    pub async fn spawn_windowed(
        &self,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: std::path::PathBuf,
        stdin: bool,
        window: u32,
    ) -> io::Result<(u64, Events)> {
        self.spawn_with(argv, env, cwd, stdin, None, None, false, Some(window))
            .await
    }

    /// Tells pid 1 that `bytes` more of a windowed command's output were passed on.
    pub async fn consumed(&self, id: u64, bytes: u32) {
        let _ = self.send(&ToInit::Consumed { id, bytes }).await;
    }

    /// Starts the display controller with piped stdin, which pid 1 runs chrooted into the
    /// display bundle.
    pub async fn spawn_display(
        &self,
        argv: Vec<String>,
        env: Vec<(String, String)>,
    ) -> io::Result<(u64, Events)> {
        self.spawn_with(argv, env, "/".into(), true, None, None, true, None)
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
        self.spawn_with(argv, env, cwd, false, None, Some(streams), false, None)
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
        self.spawn_with(argv, env, cwd, false, Some(size), None, false, None)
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
        window: Option<u32>,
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
                window,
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

    /// Asks pid 1 to kill the agent's largest process, for memory; answers what it killed,
    /// `None` when it found nothing to. Only for a pid 1 that has [`ToInit::Reclaim`].
    pub async fn reclaim(&self, wait: Duration) -> io::Result<Option<(i32, String, u64)>> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let mut rx = self.subscribe(id)?;
        // The send is bounded too: while a checkpoint holds the connection it waits, and a
        // request sent only after that would kill what no longer needs killing.
        let got = tokio::time::timeout(wait, async {
            self.send(&ToInit::Reclaim { id }).await?;
            Ok::<_, io::Error>(rx.recv().await)
        })
        .await;
        if let Ok(mut p) = self.pending.lock() {
            p.remove(&id);
        }
        match got {
            Ok(Ok(Some(FromInit::Reclaimed {
                pid, comm, rss_kb, ..
            }))) => Ok((pid > 0).then_some((pid, comm, rss_kb))),
            Ok(Err(e)) => Err(e),
            _ => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "pid 1 did not answer the reclaim",
            )),
        }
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

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use std::time::Instant;

    fn bind() -> (tempfile::TempDir, std::path::PathBuf, UnixListener) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.sock");
        let listener = UnixListener::bind(&path).unwrap();
        (dir, path, listener)
    }

    fn serve(
        listener: UnixListener,
        how: Accept,
    ) -> tokio::task::JoinHandle<io::Result<(Arc<FramedControl>, Vec<String>)>> {
        tokio::spawn(async move {
            FramedControl::accept(&listener, Duration::from_secs(5), 1, how).await
        })
    }

    async fn send(s: &mut UnixStream, msg: &impl serde::Serialize) {
        let mut b = vec![];
        wire::write_frame(&mut b, msg).unwrap();
        s.write_all(&b).await.unwrap();
    }

    async fn recv(s: &mut UnixStream) -> ToInit {
        serde_json::from_slice(&read_body(s).await.unwrap()).unwrap()
    }

    async fn closed(s: &mut UnixStream) -> bool {
        let mut b = [0u8; 1];
        matches!(
            tokio::time::timeout(Duration::from_secs(3), s.read(&mut b)).await,
            Ok(Ok(0) | Err(_))
        )
    }

    fn hello(token: &str) -> Reconnect {
        Reconnect::Hello {
            token: token.into(),
        }
    }

    #[tokio::test]
    async fn a_fresh_start_adopts_the_first_connection_and_gives_it_a_token() {
        let (_d, path, listener) = bind();
        let server = serve(listener, Accept::First);
        let mut pid1 = UnixStream::connect(&path).await.unwrap();
        let (control, tokens) = server.await.unwrap().unwrap();
        assert_eq!(tokens.len(), 1);
        let token = tokens[0].clone();
        assert_eq!(token.len(), 32);
        assert_eq!(recv(&mut pid1).await, ToInit::Token { token });
        let mut events = control.subscribe(1).unwrap();
        send(&mut pid1, &hello("ignored")).await;
        send(&mut pid1, &FromInit::Started { id: 1, pid: 7 }).await;
        assert_eq!(
            events.recv().await,
            Some(FromInit::Started { id: 1, pid: 7 }),
            "a hello is skipped"
        );
    }

    #[tokio::test]
    async fn a_legacy_restore_adopts_the_first_connection_and_sends_no_token() {
        let (_d, path, listener) = bind();
        let server = serve(listener, Accept::Legacy);
        let mut pid1 = UnixStream::connect(&path).await.unwrap();
        let (control, tokens) = server.await.unwrap().unwrap();
        assert!(tokens.is_empty());
        control.signal(3, 9).await;
        assert_eq!(recv(&mut pid1).await, ToInit::Signal { id: 3, signal: 9 });
    }

    #[tokio::test]
    async fn a_restore_adopts_only_the_connection_with_the_token_and_rotates_it() {
        let (_d, path, listener) = bind();
        let server = serve(listener, Accept::Proven(vec!["new".into(), "old".into()]));
        let mut wrong = UnixStream::connect(&path).await.unwrap();
        send(&mut wrong, &hello("guess")).await;
        let mut other = UnixStream::connect(&path).await.unwrap();
        send(&mut other, &FromInit::Started { id: 1, pid: 7 }).await;
        assert!(closed(&mut wrong).await, "a wrong token");
        assert!(closed(&mut other).await, "a first frame that is no hello");
        let mut pid1 = UnixStream::connect(&path).await.unwrap();
        send(&mut pid1, &hello("old")).await;
        let (_control, tokens) = server.await.unwrap().unwrap();
        let token = tokens[0].clone();
        assert_ne!(token, "old");
        assert_eq!(
            tokens[1], "old",
            "kept, for a checkpoint taken before pid 1 reads the new one"
        );
        assert_eq!(recv(&mut pid1).await, ToInit::Token { token });
    }

    #[tokio::test]
    async fn a_silent_connection_is_closed_after_a_second() {
        let (_d, path, listener) = bind();
        let server = serve(listener, Accept::Proven(vec!["t".into()]));
        let at = Instant::now();
        let mut silent = UnixStream::connect(&path).await.unwrap();
        assert!(closed(&mut silent).await);
        assert!(at.elapsed() >= HELLO_WAIT, "{:?}", at.elapsed());
        assert!(!server.is_finished());
        server.abort();
    }

    #[tokio::test]
    async fn connections_past_the_cap_are_closed_at_once() {
        let (_d, path, listener) = bind();
        let server = serve(listener, Accept::Proven(vec!["t".into()]));
        let mut silent = vec![];
        for _ in 0..MAX_UNPROVEN {
            silent.push(UnixStream::connect(&path).await.unwrap());
        }
        let at = Instant::now();
        let mut extra = UnixStream::connect(&path).await.unwrap();
        send(&mut extra, &hello("t")).await;
        assert!(closed(&mut extra).await);
        assert!(at.elapsed() < HELLO_WAIT, "{:?}", at.elapsed());
        // Once the silent ones time out, pid 1 gets through.
        tokio::time::sleep(HELLO_WAIT + Duration::from_millis(200)).await;
        let mut pid1 = UnixStream::connect(&path).await.unwrap();
        send(&mut pid1, &hello("t")).await;
        assert_eq!(server.await.unwrap().unwrap().1.len(), 2);
    }

    #[tokio::test]
    async fn no_proof_in_time_fails_the_accept() {
        let (_d, _path, listener) = bind();
        let err = FramedControl::accept(
            &listener,
            Duration::from_millis(50),
            1,
            Accept::Proven(vec!["t".into()]),
        )
        .await
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn an_oversized_hello_is_not_read() {
        let (_d, path, listener) = bind();
        let server = serve(listener, Accept::Proven(vec!["t".into()]));
        let mut big = UnixStream::connect(&path).await.unwrap();
        big.write_all(&(MAX_HELLO as u32 + 1).to_be_bytes())
            .await
            .unwrap();
        assert!(closed(&mut big).await);
        assert!(!server.is_finished());
        server.abort();
    }

    /// A control channel on a fresh listener, and the "pid 1" end of it.
    async fn adopted() -> (
        tempfile::TempDir,
        std::path::PathBuf,
        Arc<FramedControl>,
        UnixStream,
    ) {
        let (d, path, listener) = bind();
        let server = serve(listener, Accept::Legacy);
        let pid1 = UnixStream::connect(&path).await.unwrap();
        let (control, _) = server.await.unwrap().unwrap();
        (d, path, control, pid1)
    }

    #[tokio::test]
    async fn sessions_carry_on_over_the_connection_pid_1_comes_back_on() {
        let (_d, path, control, old) = adopted().await;
        let mut events = control.subscribe(4).unwrap();
        let closed = control.closed();
        control.expect_reconnect().await;
        drop(old);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!*closed.borrow(), "the old connection's end is no death");
        let typing = control.clone();
        let typed = tokio::spawn(async move { typing.input(4, b"ls\n").await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!typed.is_finished(), "input waits for the new connection");
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let dial = path.clone();
        let pid1 = tokio::spawn(async move {
            let mut s = UnixStream::connect(&dial).await.unwrap();
            send(&mut s, &hello("held")).await;
            s
        });
        let tokens = control
            .rejoin(&listener, Duration::from_secs(5), &["held".into()])
            .await
            .unwrap();
        let mut new = pid1.await.unwrap();
        assert_eq!(tokens.len(), 2);
        assert_eq!(tokens[1], "held");
        typed.await.unwrap().unwrap();
        let got = [recv(&mut new).await, recv(&mut new).await];
        assert!(got.contains(&ToInit::Token {
            token: tokens[0].clone()
        }));
        assert!(got.contains(&ToInit::Input {
            id: 4,
            data: "bHMK".into()
        }));
        send(&mut new, &FromInit::Started { id: 4, pid: 9 }).await;
        assert_eq!(
            events.recv().await,
            Some(FromInit::Started { id: 4, pid: 9 })
        );
        control.signal(4, 15).await;
        assert_eq!(recv(&mut new).await, ToInit::Signal { id: 4, signal: 15 });
        drop(new);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            *closed.borrow(),
            "the new connection's end is its death again"
        );
        assert_eq!(events.recv().await, None);
    }

    #[tokio::test]
    async fn giving_up_ends_every_session() {
        let (_d, _path, control, _old) = adopted().await;
        let mut events = control.subscribe(1).unwrap();
        control.expect_reconnect().await;
        control.give_up();
        assert!(*control.closed().borrow());
        assert_eq!(events.recv().await, None);
    }

    #[tokio::test]
    async fn a_cancelled_reconnect_counts_the_open_connection_again() {
        let (_d, _path, control, mut old) = adopted().await;
        let closed = control.closed();
        control.expect_reconnect().await;
        let typing = control.clone();
        let typed = tokio::spawn(async move { typing.input(2, b"ls\n").await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(control.cancel_reconnect(), "still open");
        typed.await.unwrap().unwrap();
        assert_eq!(
            recv(&mut old).await,
            ToInit::Input {
                id: 2,
                data: "bHMK".into()
            }
        );
        drop(old);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(*closed.borrow());
    }

    #[tokio::test]
    async fn a_cancel_after_the_end_leaves_pid_1_to_reconnect() {
        let (_d, _path, control, old) = adopted().await;
        control.expect_reconnect().await;
        drop(old);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!control.cancel_reconnect(), "ended: pid 1 is reconnecting");
        assert!(!*control.closed().borrow());
    }

    #[tokio::test]
    async fn a_rejoin_nobody_answers_times_out() {
        let (_d, path, control, _old) = adopted().await;
        control.expect_reconnect().await;
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let e = control
            .rejoin(&listener, Duration::from_millis(50), &["t".into()])
            .await
            .unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn a_reclaim_reports_what_pid_1_killed() {
        let (_d, _path, control, mut pid1) = adopted().await;
        let asked = control.clone();
        let reclaim = tokio::spawn(async move { asked.reclaim(Duration::from_secs(5)).await });
        let ToInit::Reclaim { id } = recv(&mut pid1).await else {
            panic!("not a reclaim");
        };
        send(
            &mut pid1,
            &FromInit::Reclaimed {
                id,
                pid: 42,
                comm: "python3".into(),
                rss_kb: 900,
            },
        )
        .await;
        assert_eq!(
            reclaim.await.unwrap().unwrap(),
            Some((42, "python3".to_string(), 900))
        );
        // Nothing to kill, and no answer at all.
        let asked = control.clone();
        let reclaim = tokio::spawn(async move { asked.reclaim(Duration::from_secs(5)).await });
        let ToInit::Reclaim { id } = recv(&mut pid1).await else {
            panic!("not a reclaim");
        };
        send(
            &mut pid1,
            &FromInit::Reclaimed {
                id,
                pid: 0,
                comm: String::new(),
                rss_kb: 0,
            },
        )
        .await;
        assert_eq!(reclaim.await.unwrap().unwrap(), None);
        let e = control
            .reclaim(Duration::from_millis(50))
            .await
            .unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn a_reclaim_held_by_a_checkpoint_times_out_and_is_never_sent() {
        let (_d, _path, control, mut pid1) = adopted().await;
        control.expect_reconnect().await;
        let e = control
            .reclaim(Duration::from_millis(50))
            .await
            .unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);
        assert!(control.cancel_reconnect(), "still open");
        let late = tokio::time::timeout(Duration::from_millis(200), async {
            let mut len = [0u8; 4];
            pid1.read_exact(&mut len).await
        })
        .await;
        assert!(late.is_err(), "nothing reached pid 1 after the checkpoint");
    }

    #[test]
    fn tokens_compare_whole() {
        assert!(same("ab", "ab"));
        assert!(!same("ab", "ac"));
        assert!(!same("ab", "abc"));
        assert_ne!(token().unwrap(), token().unwrap());
    }
}
