//! Background processes (`process_*` tools): long-running programs whose output is kept in a
//! bounded log a client reads with a cursor.

use basera_platform::{Chunk, Signal};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{mpsc, watch};

/// Log bytes kept per process; older entries are dropped and reported as such.
pub const LOG_CAP: usize = 4 << 20;
/// Log bytes a checkpoint keeps per process, so a reader's cursor carries over.
const SAVED_LOG: usize = 256 << 10;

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
    /// The runtime's id for the running command (0 until it starts), to reattach after a
    /// checkpoint.
    pub cmd: AtomicU64,
    /// Set while the agent is checkpointed: the command lives on, so its end isn't reported.
    pub parking: std::sync::atomic::AtomicBool,
    /// The agent's `spec.command`: like a container's main process, it doesn't keep the agent awake.
    pub spec_command: bool,
    /// It was killed for the sandbox's memory, inside it: the sandbox runs on.
    pub oom_killed: std::sync::atomic::AtomicBool,
}

/// A running process as a checkpoint keeps it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Saved {
    pub id: String,
    pub name: String,
    pub args: Vec<String>,
    pub cwd: String,
    pub started_at: i64,
    pub cmd: u64,
    /// `None` from a checkpoint written before processes were marked.
    #[serde(default)]
    spec_command: Option<bool>,
    /// The end of its log as (offset, stream, data), and the offset after it.
    log: Vec<(u64, String, String)>,
    next: u64,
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

    /// What a checkpoint keeps of this process: running, with a command to reattach to.
    pub fn save(&self) -> Option<Saved> {
        let cmd = self.cmd.load(Ordering::SeqCst);
        if self.state().0 != State::Running || cmd == 0 {
            return None;
        }
        let log = self.log.lock().ok()?;
        let mut kept = 0;
        let mut tail: Vec<(u64, String, String)> = log
            .entries
            .iter()
            .rev()
            .take_while(|(_, e)| {
                kept += e.data.len();
                kept <= SAVED_LOG
            })
            .map(|(o, e)| (*o, e.stream.to_owned(), e.data.clone()))
            .collect();
        tail.reverse();
        Some(Saved {
            id: self.id.clone(),
            name: self.name.clone(),
            args: self.args.clone(),
            cwd: self.cwd.clone(),
            started_at: self.started_at,
            cmd,
            spec_command: Some(self.spec_command),
            log: tail,
            next: log.next,
        })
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
        spec_command: bool,
    ) -> std::sync::Arc<Proc> {
        let id = format!("proc-{}", self.next.fetch_add(1, Ordering::SeqCst) + 1);
        self.add(Proc {
            id,
            name,
            args,
            cwd,
            started_at: chrono::Utc::now().timestamp_millis(),
            state: watch::channel((State::Running, None)).0,
            log: Mutex::default(),
            signals,
            kill_requested: Default::default(),
            cmd: AtomicU64::new(0),
            parking: Default::default(),
            spec_command,
            oom_killed: Default::default(),
        })
    }

    /// A process kept by a checkpoint, under its own id, its log continuing where it was. One
    /// saved unmarked is the agent's command when it runs `command`.
    pub fn restore(
        &self,
        saved: Saved,
        signals: mpsc::Sender<Signal>,
        command: &[String],
    ) -> std::sync::Arc<Proc> {
        let spec_command = saved
            .spec_command
            .unwrap_or_else(|| command.split_first() == Some((&saved.name, saved.args.as_slice())));
        if let Some(n) = saved
            .id
            .strip_prefix("proc-")
            .and_then(|n| n.parse::<u64>().ok())
        {
            self.next.fetch_max(n, Ordering::SeqCst);
        }
        let entries: VecDeque<(u64, Entry)> = saved
            .log
            .into_iter()
            .map(|(o, stream, data)| {
                let stream = if stream == "stderr" {
                    "stderr"
                } else {
                    "stdout"
                };
                (o, Entry { stream, data })
            })
            .collect();
        let bytes = entries.iter().map(|(_, e)| e.data.len()).sum();
        self.add(Proc {
            id: saved.id,
            name: saved.name,
            args: saved.args,
            cwd: saved.cwd,
            started_at: saved.started_at,
            state: watch::channel((State::Running, None)).0,
            log: Mutex::new(Log {
                entries,
                next: saved.next,
                bytes,
            }),
            signals,
            kill_requested: Default::default(),
            cmd: AtomicU64::new(saved.cmd),
            parking: Default::default(),
            spec_command,
            oom_killed: Default::default(),
        })
    }

    fn add(&self, p: Proc) -> std::sync::Arc<Proc> {
        let p = std::sync::Arc::new(p);
        if let Ok(mut t) = self.procs.lock() {
            t.insert(p.id.clone(), p.clone());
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

    /// Running processes that keep the agent awake.
    pub fn busy(&self) -> usize {
        self.all()
            .iter()
            .filter(|p| p.state().0 == State::Running && !p.spec_command)
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_saved_process_comes_back_with_its_id_and_log() {
        let (tx, _rx) = mpsc::channel(1);
        let t = Table::default();
        let p = t.insert(
            "serve".into(),
            vec!["-p".into()],
            "/workspace".into(),
            tx.clone(),
            true,
        );
        assert!(p.save().is_none(), "no command to reattach to yet");
        p.cmd.store(7, Ordering::SeqCst);
        p.push(Chunk::Stdout(b"listening\n".to_vec()));
        let saved = p.save().unwrap();
        let back = Table::default();
        let q = back.restore(saved, tx.clone(), &[]);
        assert_eq!((q.id.as_str(), q.cmd.load(Ordering::SeqCst)), ("proc-1", 7));
        assert!(q.spec_command, "still the agent's command");
        let (e, next, _) = q.read(0);
        assert_eq!(
            (e[0].data.as_str(), next),
            ("listening\n", 10),
            "the cursor carries over"
        );
        let r = back.insert("sh".into(), vec![], "/".into(), tx, false);
        assert_eq!(r.id, "proc-2", "new ids follow the restored ones");
        q.finish(State::Exited, Some(0));
        assert!(q.save().is_none(), "an ended process isn't kept");
    }

    #[test]
    fn log_cursor_and_drop() {
        let (tx, _rx) = mpsc::channel(1);
        let t = Table::default();
        let p = t.insert("sh".into(), vec![], "/workspace".into(), tx.clone(), false);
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
        assert_eq!(t.busy(), 1);
        p.finish(State::Exited, Some(0));
        assert_eq!(t.busy(), 0);
    }

    #[test]
    fn an_unmarked_saved_process_is_the_command_when_it_runs_it() {
        let (tx, _rx) = mpsc::channel(1);
        let old = |name: &str| -> Saved {
            serde_json::from_value(serde_json::json!({
                "id": "proc-1", "name": name, "args": ["-p", "80"], "cwd": "/workspace",
                "started_at": 0, "cmd": 7, "log": [], "next": 0
            }))
            .unwrap()
        };
        let command = ["serve".to_owned(), "-p".to_owned(), "80".to_owned()];
        let t = Table::default();
        assert!(t.restore(old("serve"), tx.clone(), &command).spec_command);
        assert!(!t.restore(old("other"), tx.clone(), &command).spec_command);
        assert!(!t.restore(old("serve"), tx, &[]).spec_command);
    }

    #[test]
    fn the_agents_command_is_not_busy() {
        let (tx, _rx) = mpsc::channel(1);
        let t = Table::default();
        t.insert(
            "serve".into(),
            vec![],
            "/workspace".into(),
            tx.clone(),
            true,
        );
        assert_eq!(t.busy(), 0);
        assert_eq!(t.all().len(), 1, "still listed");
        t.insert("sh".into(), vec![], "/workspace".into(), tx, false);
        assert_eq!(t.busy(), 1);
    }
}
