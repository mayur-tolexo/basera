//! Background processes (`process_*` tools): long-running programs whose output is kept in a
//! bounded log a client reads with a cursor.

use basera_platform::{Chunk, Signal};
use serde::Serialize;
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{mpsc, watch};

/// Log bytes kept per process; older entries are dropped and reported as such.
pub const LOG_CAP: usize = 4 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Running,
    Exited,
    /// Ended after process_kill, or because the agent was parked.
    Killed,
    /// Never started: the sandbox refused or could not run it.
    Failed,
}

#[derive(Debug, Clone, Serialize)]
pub struct Entry {
    pub stream: &'static str,
    pub data: String,
}

#[derive(Debug, Default)]
struct Log {
    // (byte offset of the entry's first byte, entry)
    entries: VecDeque<(u64, Entry)>,
    next: u64,
    bytes: usize,
}

#[derive(Debug)]
pub struct Proc {
    pub id: String,
    pub name: String,
    pub args: Vec<String>,
    pub cwd: String,
    pub started_at: i64,
    state: watch::Sender<(State, Option<i32>)>,
    log: Mutex<Log>,
    pub signals: mpsc::Sender<Signal>,
    /// Set by process_kill, so the exit is reported as killed.
    pub kill_requested: std::sync::atomic::AtomicBool,
}

impl Proc {
    pub fn state(&self) -> (State, Option<i32>) {
        *self.state.borrow()
    }

    pub fn push(&self, chunk: Chunk) {
        let (stream, data) = match chunk {
            Chunk::Stdout(d) => ("stdout", d),
            Chunk::Stderr(d) => ("stderr", d),
        };
        let Ok(mut log) = self.log.lock() else { return };
        let offset = log.next;
        log.next += data.len() as u64;
        log.bytes += data.len();
        log.entries.push_back((
            offset,
            Entry {
                stream,
                data: String::from_utf8_lossy(&data).into_owned(),
            },
        ));
        while log.bytes > LOG_CAP {
            match log.entries.pop_front() {
                Some((_, e)) => log.bytes -= e.data.len(),
                None => break,
            }
        }
    }

    pub fn finish(&self, state: State, code: Option<i32>) {
        // send() leaves the value unchanged when nobody is waiting; the state must change anyway.
        self.state.send_replace((state, code));
    }

    /// Entries at or after `cursor`, the cursor to pass next time, and whether entries before
    /// `cursor` were dropped because the log was full.
    pub fn read(&self, cursor: u64) -> (Vec<Entry>, u64, bool) {
        let Ok(log) = self.log.lock() else {
            return (vec![], cursor, false);
        };
        let oldest = log.entries.front().map(|(o, _)| *o).unwrap_or(log.next);
        let dropped = cursor < oldest;
        let entries = log
            .entries
            .iter()
            .filter(|(o, e)| o + e.data.len() as u64 > cursor)
            .map(|(_, e)| e.clone())
            .collect();
        (entries, log.next, dropped)
    }

    pub async fn wait(&self) -> (State, Option<i32>) {
        let mut rx = self.state.subscribe();
        loop {
            let s = *rx.borrow_and_update();
            if s.0 != State::Running {
                return s;
            }
            if rx.changed().await.is_err() {
                return s;
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct Table {
    procs: Mutex<HashMap<String, std::sync::Arc<Proc>>>,
    next: AtomicU64,
}

impl Table {
    pub fn insert(
        &self,
        name: String,
        args: Vec<String>,
        cwd: String,
        signals: mpsc::Sender<Signal>,
    ) -> std::sync::Arc<Proc> {
        let id = format!("proc-{}", self.next.fetch_add(1, Ordering::SeqCst) + 1);
        let (state, _) = watch::channel((State::Running, None));
        let p = std::sync::Arc::new(Proc {
            id: id.clone(),
            name,
            args,
            cwd,
            started_at: chrono::Utc::now().timestamp_millis(),
            state,
            log: Mutex::default(),
            signals,
            kill_requested: Default::default(),
        });
        if let Ok(mut t) = self.procs.lock() {
            t.insert(id, p.clone());
        }
        p
    }

    pub fn get(&self, id: &str) -> Option<std::sync::Arc<Proc>> {
        self.procs.lock().ok()?.get(id).cloned()
    }

    pub fn all(&self) -> Vec<std::sync::Arc<Proc>> {
        let mut v: Vec<_> = self
            .procs
            .lock()
            .map(|t| t.values().cloned().collect())
            .unwrap_or_default();
        v.sort_by_key(|p| p.started_at);
        v
    }

    pub fn running(&self) -> usize {
        self.all()
            .iter()
            .filter(|p| p.state().0 == State::Running)
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_cursor_and_drop() {
        let (tx, _rx) = mpsc::channel(1);
        let t = Table::default();
        let p = t.insert("sh".into(), vec![], "/workspace".into(), tx);
        p.push(Chunk::Stdout(b"hello ".to_vec()));
        p.push(Chunk::Stderr(b"oops".to_vec()));
        let (e, next, dropped) = p.read(0);
        assert_eq!(e.len(), 2);
        assert_eq!((next, dropped), (10, false));
        let (e, _, _) = p.read(next);
        assert!(e.is_empty());
        p.push(Chunk::Stdout(vec![b'x'; LOG_CAP]));
        let (_, _, dropped) = p.read(0);
        assert!(dropped, "the first entries were pushed out");
        assert_eq!(t.running(), 1);
        p.finish(State::Exited, Some(0));
        assert_eq!(t.running(), 0);
    }
}
