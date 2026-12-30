//! A gVisor agent's workspace changes, made by its pid 1: the change goes out on the control
//! socket, and a child of pid 1 dials the ports socket back to answer and, for a write, take
//! the bytes. Streamed, so a large upload is never held whole in memory.

use super::control::FramedControl;
use crate::ingress::{Dialed, Ingress, read_line};
use async_trait::async_trait;
use basera_platform::{FileWriter, PlatformError, WorkspaceFiles, WriteAt};
use basera_policy::wire::{FileChange, FileReply};
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

/// How long a file change may go without progress. Its child runs as the agent's user, so the
/// agent can stop it; that must not hold the call, and keep the agent awake, forever.
pub(crate) const STALL: Duration = Duration::from_secs(30);
/// How long a checkpoint waits for changes in flight before it cuts them.
pub(super) const CHECKPOINT_WAIT: Duration = Duration::from_secs(5);

pub(super) struct SandboxFiles {
    pub control: Arc<FramedControl>,
    pub ingress: Arc<Ingress>,
    /// Held for reading while a change is in flight; a checkpoint takes it for writing.
    pub changes: Arc<RwLock<()>>,
    pub stall: Duration,
}

fn stopped() -> PlatformError {
    PlatformError::Driver("the agent's sandbox stopped".into())
}

fn stalled(after: Duration) -> PlatformError {
    PlatformError::Timeout(format!(
        "the agent's sandbox made no progress on the file change for {}s",
        after.as_secs()
    ))
}

impl SandboxFiles {
    /// Sends `change`; the connection its child dialled back on, its first answer, and the hold
    /// that keeps a checkpoint waiting until the change is done.
    async fn start(
        &self,
        change: FileChange,
    ) -> Result<(UnixStream, FileReply, OwnedRwLockReadGuard<()>), PlatformError> {
        let hold = self.changes.clone().read_owned().await;
        let control = self.control.clone();
        let dialed = self
            .ingress
            .dial(true, |id, nonce| async move {
                control.file(id, nonce, change).await
            })
            .await;
        let mut stream = dialed_back(dialed, "file change")?;
        let reply = answer(&mut stream, self.stall).await?;
        Ok((stream, reply, hold))
    }
}

/// The connection a child of pid 1 dialled back with, for a request of `what`.
pub(super) fn dialed_back(
    dialed: Result<Dialed, PlatformError>,
    what: &str,
) -> Result<UnixStream, PlatformError> {
    match dialed {
        Ok(Dialed::Stream(s)) => Ok(s),
        Ok(Dialed::Refused(why)) => Err(PlatformError::Driver(why)),
        // The control socket is gone: the sandbox was checkpointed or stopped meanwhile.
        Ok(Dialed::Gone) | Err(PlatformError::Io(_)) => Err(stopped()),
        Ok(Dialed::Late) => Err(PlatformError::Timeout(format!(
            "the agent's sandbox did not take the {what}"
        ))),
        Err(e) => Err(e),
    }
}

/// One answer, its failure as the error the host's filesystem would have given. Empty lines
/// are a long change's progress.
pub(crate) async fn answer(
    stream: &mut UnixStream,
    stall: Duration,
) -> Result<FileReply, PlatformError> {
    let line = loop {
        let line = tokio::time::timeout(stall, read_line(stream))
            .await
            .map_err(|_| stalled(stall))?
            .map_err(|_| stopped())?;
        if !line.is_empty() {
            break line;
        }
    };
    let reply: FileReply = serde_json::from_slice(&line)
        .map_err(|e| PlatformError::Driver(format!("the sandbox's answer: {e}")))?;
    match reply.error {
        None => Ok(reply),
        Some(f) if f.outside => Err(PlatformError::OutsideWorkspace(f.message)),
        Some(f) => Err(PlatformError::Io(io::Error::new(
            io::Error::from_raw_os_error(f.errno).kind(),
            f.message,
        ))),
    }
}

#[async_trait]
impl WorkspaceFiles for SandboxFiles {
    async fn write(&self, path: &Path, at: WriteAt) -> Result<Box<dyn FileWriter>, PlatformError> {
        let (stream, opened, hold) = self
            .start(FileChange::Write {
                path: path.to_path_buf(),
                offset: at.offset,
                create: at.create,
                truncate: at.truncate,
                sync: at.sync,
            })
            .await?;
        Ok(Box::new(Writer {
            stream,
            size: opened.size,
            stall: self.stall,
            stalled: false,
            _hold: hold,
        }))
    }

    async fn set_len(&self, path: &Path, len: u64) -> Result<(), PlatformError> {
        let path = path.to_path_buf();
        self.start(FileChange::SetLen { path, len }).await?;
        Ok(())
    }

    async fn remove(&self, path: &Path, recursive: bool) -> Result<bool, PlatformError> {
        let path = path.to_path_buf();
        let (_, done, _) = self.start(FileChange::Remove { path, recursive }).await?;
        Ok(done.existed)
    }

    async fn rename(&self, from: &Path, to: &Path) -> Result<(), PlatformError> {
        let (from, to) = (from.to_path_buf(), to.to_path_buf());
        self.start(FileChange::Rename { from, to }).await?;
        Ok(())
    }
}

/// Dropped with the call, which closes the connection: a child the agent stopped is left to
/// find it closed when it runs again.
struct Writer {
    stream: UnixStream,
    size: u64,
    stall: Duration,
    stalled: bool,
    _hold: OwnedRwLockReadGuard<()>,
}

#[async_trait]
impl FileWriter for Writer {
    fn size(&self) -> u64 {
        self.size
    }

    async fn write(&mut self, bytes: &[u8]) -> Result<(), PlatformError> {
        match tokio::time::timeout(self.stall, self.stream.write_all(bytes)).await {
            Ok(r) => r.map_err(|_| stopped()),
            Err(_) => {
                self.stalled = true;
                Err(stalled(self.stall))
            }
        }
    }

    async fn finish(mut self: Box<Self>) -> Result<u64, PlatformError> {
        if self.stalled {
            return Err(stalled(self.stall));
        }
        // Fails only when the child has already answered and gone.
        let _ = self.stream.shutdown().await;
        Ok(answer(&mut self.stream, self.stall).await?.written)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::*;
    use basera_policy::wire::{self, FileFailure, IngressHello, ToInit};
    use std::io::{Read, Write};
    use std::path::PathBuf;
    use std::time::Duration;

    fn line(s: &mut std::os::unix::net::UnixStream, reply: &FileReply) {
        let mut l = serde_json::to_vec(reply).unwrap();
        l.push(b'\n');
        s.write_all(&l).unwrap();
    }

    fn failure(errno: i32, message: &str, outside: bool) -> FileReply {
        FileReply {
            error: Some(FileFailure {
                errno,
                message: message.into(),
                outside,
            }),
            ..Default::default()
        }
    }

    /// Plays pid 1 and its children: a write of `full` takes 4 bytes and then fails, `gone`
    /// stops answering, `stuck` stops making progress (an agent stopped it), `slow` is a long
    /// removal that reports progress, `link` leads outside, and other writes keep what they're
    /// sent.
    fn zygote(control: PathBuf, ports: PathBuf, got: std::sync::mpsc::Sender<Vec<u8>>) {
        std::thread::spawn(move || {
            let mut ctl = std::os::unix::net::UnixStream::connect(&control).unwrap();
            while let Ok(ToInit::File { id, nonce, change }) = wire::read_frame::<ToInit>(&mut ctl)
            {
                let (ports, got) = (ports.clone(), got.clone());
                std::thread::spawn(move || child(id, nonce, change, &ports, &got));
            }
        });
    }

    fn child(
        id: u64,
        nonce: String,
        change: FileChange,
        ports: &Path,
        got: &std::sync::mpsc::Sender<Vec<u8>>,
    ) {
        let mut back = std::os::unix::net::UnixStream::connect(ports).unwrap();
        let hello = IngressHello {
            id,
            nonce,
            error: None,
        };
        let mut hello = serde_json::to_vec(&hello).unwrap();
        hello.push(b'\n');
        back.write_all(&hello).unwrap();
        let path = match &change {
            FileChange::Write { path, .. }
            | FileChange::SetLen { path, .. }
            | FileChange::Remove { path, .. } => path.clone(),
            FileChange::Rename { from, .. } => from.clone(),
        };
        match (change, path.to_str().unwrap()) {
            (_, "gone") => {}
            (FileChange::Write { .. }, "stuck") => {
                line(&mut back, &FileReply::default());
                std::thread::sleep(Duration::from_secs(5));
            }
            (FileChange::Remove { .. }, "slow") => {
                for _ in 0..6 {
                    std::thread::sleep(Duration::from_millis(100));
                    back.write_all(b"\n").unwrap();
                }
                line(&mut back, &FileReply::default());
            }
            (_, "link") => line(&mut back, &failure(18, "out", true)),
            (FileChange::Write { .. }, "full") => {
                line(&mut back, &FileReply::default());
                let mut four = [0u8; 4];
                back.read_exact(&mut four).unwrap();
                line(&mut back, &failure(28, "No space left on device", false));
            }
            (FileChange::Write { offset, .. }, _) => {
                line(
                    &mut back,
                    &FileReply {
                        size: offset,
                        ..Default::default()
                    },
                );
                let mut body = vec![];
                back.read_to_end(&mut body).unwrap();
                let written = body.len() as u64;
                got.send(body).unwrap();
                line(
                    &mut back,
                    &FileReply {
                        written,
                        ..Default::default()
                    },
                );
            }
            (FileChange::Remove { .. }, _) => line(
                &mut back,
                &FileReply {
                    existed: true,
                    ..Default::default()
                },
            ),
            (_, _) => line(&mut back, &FileReply::default()),
        }
    }

    #[tokio::test]
    async fn changes_go_to_the_sandbox_and_its_failures_come_back_as_the_hosts() {
        let dir = tempfile::tempdir().unwrap();
        let (control, ports) = (
            dir.path().join("control.sock"),
            dir.path().join("ports.sock"),
        );
        let listener = tokio::net::UnixListener::bind(&control).unwrap();
        let ingress = Ingress::bind(&ports).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        zygote(control, ports, tx);
        let (control, _) = FramedControl::accept(
            &listener,
            Duration::from_secs(5),
            1,
            crate::gvisor::control::Accept::Legacy,
        )
        .await
        .unwrap();
        let files = SandboxFiles {
            control,
            ingress,
            changes: Arc::default(),
            stall: Duration::from_millis(300),
        };
        let at = WriteAt {
            offset: 7,
            create: true,
            truncate: false,
            sync: false,
        };

        let mut w = files.write(Path::new("a/b"), at).await.unwrap();
        assert_eq!(w.size(), 7, "the length when opened");
        assert!(
            files.changes.try_write().is_err(),
            "a checkpoint waits for the write"
        );
        let big = vec![b'x'; 3 << 20];
        for part in big.chunks(64 << 10) {
            w.write(part).await.unwrap();
        }
        assert_eq!(w.finish().await.unwrap(), big.len() as u64);
        assert_eq!(rx.recv().unwrap(), big);
        assert!(
            files.changes.try_write().is_ok(),
            "and no longer once it's done"
        );

        let mut w = files.write(Path::new("full"), at).await.unwrap();
        let mut failed = Ok(());
        for _ in 0..64 {
            failed = w.write(&[0u8; 64 << 10]).await;
            if failed.is_err() {
                break;
            }
        }
        assert!(failed.is_err(), "the child stopped reading");
        match w.finish().await {
            Err(PlatformError::Io(e)) => {
                assert_eq!(e.kind(), io::ErrorKind::StorageFull, "{e}")
            }
            other => panic!("{other:?}"),
        }

        assert!(files.remove(Path::new("x"), true).await.unwrap());
        files.rename(Path::new("x"), Path::new("y")).await.unwrap();
        files.set_len(Path::new("x"), 0).await.unwrap();
        assert!(matches!(
            files.remove(Path::new("link"), false).await,
            Err(PlatformError::OutsideWorkspace(m)) if m == "out"
        ));
        assert!(
            matches!(
                files.set_len(Path::new("gone"), 0).await,
                Err(PlatformError::Driver(_))
            ),
            "a child that ends without answering is a stopped sandbox"
        );

        // A child that stops making progress gives the call up, however much it was sent.
        let mut w = files.write(Path::new("stuck"), at).await.unwrap();
        let started = std::time::Instant::now();
        let mut failed = Ok(());
        while failed.is_ok() && started.elapsed() < Duration::from_secs(3) {
            failed = w.write(&[0u8; 1 << 20]).await;
        }
        assert!(
            matches!(failed, Err(PlatformError::Timeout(_))),
            "{failed:?}"
        );
        assert!(matches!(w.finish().await, Err(PlatformError::Timeout(_))));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        // One that reports progress may take longer than the deadline.
        files.remove(Path::new("slow"), true).await.unwrap();
    }
}
