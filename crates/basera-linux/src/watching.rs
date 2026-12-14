//! The daemon's end of a watch (`POST files/watch`), for both tiers: the watch's first answer,
//! then its lines (`basera_policy::watch`) as [`WatchEvent`]s on a channel.

use crate::gvisor::files::{STALL, answer};
use basera_platform::{PlatformError, WatchEnd, WatchEvent};
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::{OwnedRwLockReadGuard, mpsc, watch};

/// A line carries one path of up to `PATH_MAX`, escaped.
const MAX_LINE: usize = 16 << 10;
/// Events read ahead of the caller.
const BUFFER: usize = 256;
/// How long a watch has to close its end once the daemon hangs up.
pub(crate) const HANG_UP: Duration = Duration::from_secs(5);

/// Follows the watch of `prefix` answering on `stream`. Once `stop` is true it hangs up, waits
/// for the watch to close its end (a checkpoint must find no connection open in the sandbox),
/// lets `hold` go and ends with `stopped_as`, if any.
pub(crate) async fn follow(
    mut stream: UnixStream,
    prefix: PathBuf,
    mut stop: watch::Receiver<bool>,
    stopped_as: Option<WatchEnd>,
    hold: Option<OwnedRwLockReadGuard<()>>,
) -> Result<mpsc::Receiver<WatchEvent>, PlatformError> {
    answer(&mut stream, STALL).await?;
    let (tx, rx) = mpsc::channel(BUFFER);
    tokio::spawn(async move {
        let (rd, mut wr) = stream.into_split();
        let mut rd = BufReader::new(rd);
        let mut line = Vec::new();
        loop {
            let ev = tokio::select! {
                got = next_line(&mut rd, &mut line) => match got {
                    Ok(true) => parse(&line, &prefix),
                    // Longer than any path it may report: what it said is lost.
                    Err(e) if e.kind() == io::ErrorKind::InvalidData => Some(overflow()),
                    // The watch is gone with its sandbox.
                    _ => return,
                },
                _ = stop.wait_for(|s| *s) => break,
                _ = tx.closed() => return,
            };
            let Some(ev) = ev else { continue };
            let last = matches!(ev, WatchEvent::End { .. });
            tokio::select! {
                sent = tx.send(ev) => if sent.is_err() || last { return },
                _ = stop.wait_for(|s| *s) => break,
            }
        }
        let _ = wr.shutdown().await;
        let _ = tokio::time::timeout(HANG_UP, async {
            let mut sink = [0u8; 4096];
            while matches!(rd.read(&mut sink).await, Ok(n) if n > 0) {}
        })
        .await;
        drop(hold);
        if let Some(reason) = stopped_as {
            let _ = tx.send(WatchEvent::End { reason }).await;
        }
    });
    Ok(rx)
}

/// The next line into `line`; false at the end of the stream.
async fn next_line(
    rd: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    line: &mut Vec<u8>,
) -> io::Result<bool> {
    line.clear();
    loop {
        let buf = rd.fill_buf().await?;
        if buf.is_empty() {
            return Ok(false);
        }
        let (took, done) = match buf.iter().position(|b| *b == b'\n') {
            Some(i) => {
                line.extend_from_slice(&buf[..i]);
                (i + 1, true)
            }
            None => {
                line.extend_from_slice(buf);
                (buf.len(), false)
            }
        };
        rd.consume(took);
        if line.len() > MAX_LINE {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "line too long"));
        }
        if done {
            return Ok(true);
        }
    }
}

fn overflow() -> WatchEvent {
    WatchEvent::End {
        reason: WatchEnd::Overflow,
    }
}

/// A line the watch may send: a change under `prefix`, an overflow, or that `prefix` itself
/// went. A root agent can reach its watch child, so nothing else is passed on, and a path too
/// long to report is a change lost.
fn parse(line: &[u8], prefix: &Path) -> Option<WatchEvent> {
    let ev: WatchEvent = serde_json::from_slice(line).ok()?;
    match &ev {
        WatchEvent::End { reason } => {
            matches!(reason, WatchEnd::Overflow | WatchEnd::Stopped).then_some(ev)
        }
        WatchEvent::Create(c)
        | WatchEvent::Write(c)
        | WatchEvent::Remove(c)
        | WatchEvent::Rename(c)
        | WatchEvent::Chmod(c) => {
            if c.path.len() > basera_policy::watch::MAX_PATH {
                return Some(overflow());
            }
            basera_policy::watch::plain(&c.path, prefix).then_some(ev)
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::*;
    use tokio::io::AsyncWriteExt;

    async fn watch_on(
        lines: &[u8],
        stopped_as: Option<WatchEnd>,
    ) -> (mpsc::Receiver<WatchEvent>, watch::Sender<bool>, UnixStream) {
        let (ours, mut theirs) = UnixStream::pair().unwrap();
        theirs.write_all(b"{}\n").await.unwrap();
        theirs.write_all(lines).await.unwrap();
        let (stop, rx) = watch::channel(false);
        let events = follow(ours, PathBuf::from("src"), rx, stopped_as, None)
            .await
            .unwrap();
        (events, stop, theirs)
    }

    #[tokio::test]
    async fn lines_become_events_and_only_plain_paths_pass() {
        let (mut events, _stop, theirs) = watch_on(
            b"{\"type\":\"create\",\"path\":\"src/a\",\"is_dir\":false}\n\
              {\"type\":\"write\",\"path\":\"src/../etc/passwd\",\"is_dir\":false}\n\
              {\"type\":\"write\",\"path\":\"/etc/passwd\",\"is_dir\":false}\n\
              {\"type\":\"end\",\"reason\":\"timeout\"}\n\
              not json\n\
              {\"type\":\"remove\",\"path\":\"src\",\"is_dir\":true}\n\
              {\"type\":\"end\",\"reason\":\"overflow\"}\n",
            None,
        )
        .await;
        let mut got = vec![];
        while let Some(ev) = events.recv().await {
            got.push(ev);
        }
        assert_eq!(
            got,
            [
                WatchEvent::Create(basera_platform::WatchChange {
                    path: "src/a".into(),
                    is_dir: false
                }),
                WatchEvent::Remove(basera_platform::WatchChange {
                    path: "src".into(),
                    is_dir: true
                }),
                WatchEvent::End {
                    reason: WatchEnd::Overflow
                },
            ]
        );
        drop(theirs);
    }

    #[tokio::test]
    async fn a_stop_hangs_up_waits_for_the_watch_and_ends_as_told() {
        let (mut events, stop, mut theirs) = watch_on(b"", Some(WatchEnd::Suspended)).await;
        stop.send_replace(true);
        // The watch sees the daemon hang up, as the child's poll would, and closes its end.
        let mut buf = [0u8; 8];
        assert_eq!(theirs.read(&mut buf).await.unwrap(), 0);
        drop(theirs);
        assert_eq!(
            events.recv().await,
            Some(WatchEvent::End {
                reason: WatchEnd::Suspended
            })
        );
        assert_eq!(events.recv().await, None);

        // A watch whose sandbox went away just closes the channel.
        let (mut events, _stop, theirs) = watch_on(b"", Some(WatchEnd::Suspended)).await;
        drop(theirs);
        assert_eq!(events.recv().await, None);
    }

    #[tokio::test]
    async fn what_is_too_long_to_pass_on_is_an_overflow_and_a_gone_directory_stops() {
        // A line longer than any line a watch writes.
        let (ours, mut theirs) = UnixStream::pair().unwrap();
        theirs.write_all(b"{}\n").await.unwrap();
        let (_stop, rx) = watch::channel(false);
        let mut events = follow(ours, PathBuf::new(), rx, None, None).await.unwrap();
        let long = vec![b'x'; MAX_LINE * 2];
        let _ = theirs.write_all(&long).await;
        assert_eq!(events.recv().await, Some(overflow()));
        assert_eq!(events.recv().await, None);

        // A path longer than any it may report.
        let path = format!("src/{}", "p".repeat(basera_policy::watch::MAX_PATH));
        let line = format!("{{\"type\":\"create\",\"path\":\"{path}\",\"is_dir\":false}}\n");
        let (mut events, _stop, theirs) = watch_on(line.as_bytes(), None).await;
        assert_eq!(events.recv().await, Some(overflow()));
        assert_eq!(events.recv().await, None);
        drop(theirs);

        // The watched directory went: its watch says so and stops.
        let (mut events, _stop, theirs) = watch_on(
            b"{\"type\":\"remove\",\"path\":\"src\",\"is_dir\":true}\n\
              {\"type\":\"end\",\"reason\":\"stopped\"}\n",
            None,
        )
        .await;
        assert!(matches!(events.recv().await, Some(WatchEvent::Remove(_))));
        let stopped = WatchEvent::End {
            reason: WatchEnd::Stopped,
        };
        assert_eq!(events.recv().await, Some(stopped));
        assert_eq!(events.recv().await, None);
        drop(theirs);
    }

    #[tokio::test]
    async fn a_watch_that_cant_start_fails_as_a_file_change_would() {
        let (ours, mut theirs) = UnixStream::pair().unwrap();
        theirs
            .write_all(b"{\"error\":{\"errno\":20,\"message\":\"not a directory\"}}\n")
            .await
            .unwrap();
        let (_stop, rx) = watch::channel(false);
        match follow(ours, PathBuf::new(), rx, None, None).await {
            Err(PlatformError::Io(e)) => assert_eq!(e.kind(), io::ErrorKind::NotADirectory),
            other => panic!("{other:?}"),
        }
    }
}
