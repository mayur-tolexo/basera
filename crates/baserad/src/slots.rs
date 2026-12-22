//! State slots: node-local state directories that chunks on a node take turns using. A chunk
//! claims the first free slot under a root with a file lock that dies with its process, so a
//! replacement reuses its predecessor's directory, image cache included, and a node never holds
//! more slots than chunks it ran at once.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::io::AsRawFd as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// Most slots one root holds; more chunks on a node than this is a misconfiguration.
const MAX_SLOTS: usize = 64;
const LOCK: &str = ".lock";
/// The chunk that last held the slot.
const OWNER: &str = ".owner";
/// What a slot keeps from the chunk before it: the image cache, which nothing else indexes.
const KEPT: &str = "images";

/// A claimed slot. Dropping it, or the process exiting, frees the slot for the next chunk.
#[derive(Debug)]
pub struct Slot {
    pub dir: PathBuf,
    /// The slot was this chunk's before: a restart of the same chunk, whose agents are still here.
    pub own: bool,
    _lock: File,
}

/// Claims a free `slot-N` under `root` for chunk `owner`: the one it held before if it is free,
/// else the first free one, making one when every slot is held.
pub fn claim(root: &Path, owner: &str) -> io::Result<Slot> {
    std::fs::create_dir_all(root)?;
    let dirs: Vec<PathBuf> = (0..MAX_SLOTS)
        .map(|n| root.join(format!("slot-{n}")))
        .collect();
    // An unnamed daemon has no slot of its own: it must never keep another's agents.
    let mine = |d: &Path| {
        !owner.is_empty() && std::fs::read_to_string(d.join(OWNER)).is_ok_and(|o| o == owner)
    };
    for (own, dir) in dirs
        .iter()
        .filter(|d| mine(d))
        .map(|d| (true, d))
        .chain(dirs.iter().map(|d| (false, d)))
    {
        if let Some(lock) = try_lock(dir)? {
            let own = own || mine(dir);
            std::fs::write(dir.join(OWNER), owner)?;
            return Ok(Slot {
                dir: dir.clone(),
                own,
                _lock: lock,
            });
        }
    }
    Err(io::Error::other(format!(
        "all {MAX_SLOTS} state slots under {} are held",
        root.display()
    )))
}

/// The slot's lock if no other process holds it.
fn try_lock(dir: &Path) -> io::Result<Option<File>> {
    std::fs::create_dir_all(dir)?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(LOCK))?;
    // SAFETY: an open file descriptor; LOCK_NB returns at once if another process holds it.
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(Some(lock));
    }
    let e = io::Error::last_os_error();
    if e.raw_os_error() == Some(libc::EWOULDBLOCK) {
        return Ok(None);
    }
    Err(e)
}

/// Clears what another chunk left in the slot, keeping its image cache: that chunk handed its
/// agents on before it stopped. A slot that was this chunk's keeps everything, agents included.
pub fn reset(slot: &Slot) {
    if slot.own {
        return;
    }
    let state = slot.dir.join("state");
    for (parent, keep) in [(&slot.dir, KEPT), (&state, KEPT)] {
        let Ok(entries) = std::fs::read_dir(parent) else {
            continue;
        };
        for e in entries.flatten() {
            let name = e.file_name();
            let top = parent == &slot.dir;
            if name == keep || (top && (name == "state" || name == LOCK || name == OWNER)) {
                continue;
            }
            remove(&e.path());
        }
    }
}

/// Removes state directories left by chunks from before slots: a directory under `root` that
/// holds a daemon's store, isn't a slot, whose daemon no longer answers on its socket and that
/// hasn't changed for `idle`. Returns how many were removed.
pub fn sweep_legacy(root: &Path, idle: Duration) -> usize {
    let Ok(entries) = std::fs::read_dir(root) else {
        return 0;
    };
    let mut removed = 0;
    for e in entries.flatten() {
        let path = e.path();
        let name = e.file_name().to_string_lossy().into_owned();
        // Only what is plainly a daemon's state: anything else under the root isn't ours.
        if !path.is_dir()
            || path.is_symlink()
            || is_slot(&name)
            || !path.join("state/basera.db").is_file()
        {
            continue;
        }
        if answers(&path.join("run/basera.sock")) || changed_within(&path, idle) {
            continue;
        }
        tracing::info!(dir = %path.display(), "removing state a stopped chunk left");
        if remove(&path) {
            removed += 1;
        }
    }
    removed
}

fn is_slot(name: &str) -> bool {
    name.strip_prefix("slot-")
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// Whether a daemon still listens on `socket`: a live chunk from before slots keeps its state.
fn answers(socket: &Path) -> bool {
    std::os::unix::net::UnixStream::connect(socket).is_ok()
}

/// Whether anything a daemon keeps writing changed within `idle`.
fn changed_within(dir: &Path, idle: Duration) -> bool {
    let cutoff = SystemTime::now()
        .checked_sub(idle)
        .unwrap_or(SystemTime::UNIX_EPOCH);
    [
        dir.to_path_buf(),
        dir.join("state"),
        dir.join("state/basera.db-wal"),
        dir.join("state/basera.db"),
    ]
    .iter()
    .filter_map(|p| std::fs::symlink_metadata(p).and_then(|m| m.modified()).ok())
    .any(|t| t > cutoff)
}

fn remove(path: &Path) -> bool {
    let r = if path.is_dir() && !path.is_symlink() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    };
    if let Err(e) = &r {
        // A mount a dead chunk left would refuse this; the node's next reboot clears it.
        tracing::warn!(path = %path.display(), error = %e, "could not remove");
    }
    r.is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_chunk_takes_the_first_free_slot_and_frees_it_on_drop() {
        let root = tempfile::tempdir().unwrap();
        let a = claim(root.path(), "chunk-a").unwrap();
        let b = claim(root.path(), "chunk-b").unwrap();
        assert_eq!(a.dir, root.path().join("slot-0"));
        assert_eq!(
            b.dir,
            root.path().join("slot-1"),
            "a held slot isn't shared"
        );
        assert!(!a.own && !b.own);
        drop(a);
        let c = claim(root.path(), "chunk-c").unwrap();
        assert_eq!(c.dir, root.path().join("slot-0"), "a freed slot is reused");
        assert!(!c.own, "another chunk's slot");
        drop((b, c));
        assert_eq!(
            std::fs::read_dir(root.path()).unwrap().count(),
            2,
            "no more slots than chunks at once"
        );
    }

    #[test]
    fn a_reused_slot_keeps_only_its_image_cache() {
        let root = tempfile::tempdir().unwrap();
        let slot = claim(root.path(), "chunk-new").unwrap();
        let state = slot.dir.join("state");
        for d in [
            "images/sha256-x/rootfs",
            "gvisor/agents/a",
            "disks/t",
            "overlays/t",
        ] {
            std::fs::create_dir_all(state.join(d)).unwrap();
        }
        std::fs::write(state.join("basera.db"), b"old").unwrap();
        std::fs::create_dir_all(slot.dir.join("run")).unwrap();
        reset(&slot);
        let mut left: Vec<String> = std::fs::read_dir(&state)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        left.sort();
        assert_eq!(left, ["images"]);
        assert!(state.join("images/sha256-x/rootfs").is_dir());
        assert!(!slot.dir.join("run").exists());
        assert!(slot.dir.join(LOCK).exists(), "the lock stays");
    }

    #[test]
    fn a_restarted_chunk_gets_its_own_slot_back_with_its_agents() {
        let root = tempfile::tempdir().unwrap();
        let first = claim(root.path(), "chunk-a").unwrap();
        let _other = claim(root.path(), "chunk-b").unwrap();
        let agents = first.dir.join("state/agents/t/agent-1");
        std::fs::create_dir_all(&agents).unwrap();
        drop(first);
        // Another chunk is waiting for a slot too, but slot-0 was chunk-a's.
        let again = claim(root.path(), "chunk-a").unwrap();
        assert_eq!(again.dir, root.path().join("slot-0"));
        assert!(again.own);
        reset(&again);
        assert!(agents.is_dir(), "a restart keeps its agents");
        drop(again);
        let next = claim(root.path(), "chunk-z").unwrap();
        assert!(!next.own);
        reset(&next);
        assert!(!agents.exists(), "a new chunk starts clean");
    }

    #[test]
    fn only_stopped_chunks_from_before_slots_are_swept() {
        let root = tempfile::tempdir().unwrap();
        let _slot = claim(root.path(), "chunk-a").unwrap();
        let daemon_state = |d: &Path| {
            std::fs::create_dir_all(d.join("state/images")).unwrap();
            std::fs::write(d.join("state/basera.db"), b"").unwrap();
        };
        let old = root.path().join("chunk-abc12");
        daemon_state(&old);
        let fresh = root.path().join("chunk-def34");
        daemon_state(&fresh);
        let live = root.path().join("chunk-ghi56");
        daemon_state(&live);
        std::fs::create_dir_all(live.join("run")).unwrap();
        let unrelated = root.path().join("someone-elses");
        std::fs::create_dir_all(unrelated.join("data")).unwrap();
        let _listener =
            std::os::unix::net::UnixListener::bind(live.join("run/basera.sock")).unwrap();
        // Everything just changed: nothing is old enough yet.
        assert_eq!(sweep_legacy(root.path(), Duration::from_secs(600)), 0);
        // With no idle wait, the stopped ones go; the slot and the one still answering stay.
        assert_eq!(sweep_legacy(root.path(), Duration::ZERO), 2);
        assert!(!old.exists() && !fresh.exists());
        assert!(live.exists(), "a chunk still answering keeps its state");
        assert!(
            unrelated.exists(),
            "a directory that isn't a daemon's state is never touched"
        );
        assert!(root.path().join("slot-0").exists());
    }

    #[test]
    fn an_unnamed_daemon_never_takes_a_slot_as_its_own() {
        let root = tempfile::tempdir().unwrap();
        let first = claim(root.path(), "").unwrap();
        std::fs::create_dir_all(first.dir.join("state/agents/a")).unwrap();
        drop(first);
        let next = claim(root.path(), "").unwrap();
        assert!(!next.own);
        reset(&next);
        assert!(!next.dir.join("state/agents").exists());
    }

    #[test]
    fn slot_names_are_exact() {
        assert!(is_slot("slot-0") && is_slot("slot-12"));
        for n in ["slot-", "slot-x", "slot-1a", "basera-chunk-slot-1", "slots"] {
            assert!(!is_slot(n), "{n}");
        }
    }
}
