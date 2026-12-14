//! A workspace directory watched with inotify (`POST files/watch`), its changes written as
//! [`WatchEvent`] lines. A gVisor sandbox's watch child runs it inside, as the agent's user, and
//! the daemon runs it for the Light tier, whose agents share the host's kernel. Each directory
//! is opened a component at a time without following symlinks and watched through that
//! descriptor ([`Via`]), never by a path, which could be swapped for a symlink in between.

use crate::fsat;
use crate::wire::{FileFailure, FileReply, WatchChange, WatchEnd, WatchEvent};
use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::{OsStr, OsString};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixStream;
use std::path::{Component, Path, PathBuf};

/// Directories one watch follows; a bigger tree ends it with `overflow`.
const MAX_DIRS: usize = 8192;
/// How deep under the watched directory a recursive watch goes unless told otherwise; deeper
/// ends it with `overflow`.
pub const MAX_DEPTH: usize = 256;
/// The longest path a watch reports; a longer one ends it with `overflow`.
pub const MAX_PATH: usize = libc::PATH_MAX as usize;
/// Events the daemon hasn't taken yet; more end the watch with `overflow`, as the kernel's own
/// queue does at its default size.
const MAX_PENDING: usize = 16384;
/// How often a quiet watch checks that its directory is still there.
const GONE_CHECK_MS: i32 = 1000;

const MASK: u32 = libc::IN_CREATE
    | libc::IN_MODIFY
    | libc::IN_ATTRIB
    | libc::IN_DELETE
    | libc::IN_MOVED_FROM
    | libc::IN_MOVED_TO
    | libc::IN_DELETE_SELF
    | libc::IN_MOVE_SELF
    | libc::IN_ONLYDIR;

/// How a directory the watch holds open is named to `inotify_add_watch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Via {
    /// `.` after `fchdir` to it, which moves the working directory: for a process of its own,
    /// such as a child that took an unprivileged user and so can't use `/proc/self/fd`.
    Cwd,
    /// `/proc/self/fd/N`, which leads to the directory itself: for the daemon, whose threads
    /// share one working directory.
    Proc,
}

/// Why a watch can't start, as a file change's failure reads.
fn failure(e: &io::Error) -> FileFailure {
    let errno = e.raw_os_error().unwrap_or(libc::EIO);
    let outside = errno == libc::EXDEV;
    let message = match errno {
        libc::EXDEV => "the path leads out of /workspace".to_owned(),
        // Short: the daemon reads the answer as one short line, and names the path itself.
        libc::ENOTDIR => "not a directory".to_owned(),
        _ => e.to_string(),
    };
    FileFailure {
        errno,
        message,
        outside,
    }
}

/// `rel` as the API writes paths.
fn slash(rel: &Path) -> String {
    rel.components()
        .map(|c| c.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

/// A watched directory, by its parent and name: a deep tree costs a name per directory, not a
/// whole path each.
#[derive(Debug)]
struct Dir {
    parent: Option<i32>,
    name: OsString,
    depth: usize,
    /// Bytes of its path under the watched directory.
    len: usize,
}

/// A directory's device and inode.
fn stat(fd: &OwnedFd) -> Option<(u64, u64)> {
    // SAFETY: a zeroed stat is a valid buffer for fstat to fill.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: fstat on a descriptor we hold, into our buffer.
    (unsafe { libc::fstat(fd.as_raw_fd(), &mut st) } == 0).then_some((st.st_dev, st.st_ino))
}

/// What [`Tree::add`] did.
enum Added {
    New(i32),
    /// Already watched: moved here from where it was, and not walked again, so a loop can't
    /// recurse.
    Known,
    /// A limit was reached; the watch has lost changes.
    Full,
}

/// The directories a watch follows, by inotify watch descriptor.
#[derive(Debug)]
struct Tree {
    inotify: OwnedFd,
    /// The watched directory, which subdirectories are opened from.
    root: OwnedFd,
    /// The workspace, to tell whether the watched directory is still at its path.
    workspace: OwnedFd,
    /// Its path as the caller named it, relative to the workspace: every event's prefix.
    prefix: PathBuf,
    recursive: bool,
    via: Via,
    max_dirs: usize,
    max_depth: usize,
    dirs: HashMap<i32, Dir>,
    /// Each directory's watched subdirectories, by name.
    children: HashMap<i32, HashMap<OsString, i32>>,
    /// Changes were lost: the kernel's queue overflowed, or a limit was reached.
    lost: bool,
    /// The watched directory was removed or moved away.
    gone: bool,
    buf: Vec<u8>,
}

impl Tree {
    /// Watches `rel` beneath `workspace`, and every directory under it, `max_depth` deep, when
    /// `recursive`.
    fn new(
        workspace: &OwnedFd,
        rel: &Path,
        recursive: bool,
        max_depth: usize,
        via: Via,
    ) -> io::Result<Self> {
        Self::with_limit(workspace, rel, recursive, max_depth, via, MAX_DIRS)
    }

    fn with_limit(
        workspace: &OwnedFd,
        rel: &Path,
        recursive: bool,
        max_depth: usize,
        via: Via,
        max_dirs: usize,
    ) -> io::Result<Self> {
        let root = fsat::beneath(workspace, rel, libc::O_RDONLY | libc::O_DIRECTORY, 0)?;
        // SAFETY: inotify_init1 with valid flags.
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let mut t = Self {
            // SAFETY: just created, owned by nobody else.
            inotify: unsafe { OwnedFd::from_raw_fd(fd) },
            root,
            workspace: workspace.try_clone()?,
            prefix: rel.to_path_buf(),
            recursive,
            via,
            max_dirs,
            max_depth,
            dirs: HashMap::new(),
            children: HashMap::new(),
            lost: false,
            gone: false,
            buf: vec![0u8; 64 << 10],
        };
        let root = t.dup_root()?;
        if let Added::New(wd) = t.add(&root, None, OsString::new())?
            && recursive
        {
            t.walk(wd, None);
        }
        Ok(t)
    }

    /// The inotify descriptor, to poll.
    fn fd(&self) -> i32 {
        self.inotify.as_raw_fd()
    }

    fn dup_root(&self) -> io::Result<OwnedFd> {
        // SAFETY: duplicates a descriptor we hold.
        let fd = unsafe { libc::fcntl(self.root.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: just duplicated, owned by nobody else.
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }

    /// The names from the watched directory down to `wd`.
    fn names(&self, wd: i32) -> Vec<&OsStr> {
        let mut names = vec![];
        let mut at = Some(wd);
        while let Some(d) = at.and_then(|w| self.dirs.get(&w)) {
            if d.parent.is_some() {
                names.push(d.name.as_os_str());
            }
            at = d.parent;
        }
        names.reverse();
        names
    }

    /// Opens `wd`'s directory from the watched one a component at a time, never through a
    /// symlink.
    fn reopen(&self, wd: i32) -> io::Result<OwnedFd> {
        let mut dir = self.dup_root()?;
        for name in self.names(wd) {
            dir = fsat::subdir(&dir, &fsat::cstr(Path::new(name))?)?;
        }
        Ok(dir)
    }

    /// `name` in `wd`'s directory (`wd` itself without one) as the API reports it; `None`, and
    /// the watch lost, when the path is too long to report.
    fn change(&mut self, wd: i32, name: Option<&OsStr>, is_dir: bool) -> Option<WatchChange> {
        let mut p = self.prefix.clone();
        p.extend(self.names(wd));
        if let Some(n) = name {
            p.push(n);
        }
        let path = slash(&p);
        if path.len() > MAX_PATH {
            self.lost = true;
            return None;
        }
        Some(WatchChange { path, is_dir })
    }

    /// Watches `dir`, `name` in `parent`'s directory.
    fn add(&mut self, dir: &OwnedFd, parent: Option<i32>, name: OsString) -> io::Result<Added> {
        let (depth, len) = match parent.and_then(|p| self.dirs.get(&p)) {
            Some(p) => (p.depth + 1, p.len + 1 + name.len()),
            None => (0, 0),
        };
        let path_len = self.prefix.as_os_str().len() + 1 + len;
        if self.dirs.len() >= self.max_dirs || depth > self.max_depth || path_len > MAX_PATH {
            self.lost = true;
            return Ok(Added::Full);
        }
        let wd = match self.via {
            Via::Cwd => {
                // SAFETY: changes this process's working directory to a directory we hold.
                if unsafe { libc::fchdir(dir.as_raw_fd()) } < 0 {
                    return Err(io::Error::last_os_error());
                }
                // SAFETY: inotify_add_watch on our descriptor with a NUL-terminated path.
                unsafe { libc::inotify_add_watch(self.fd(), c".".as_ptr(), MASK) }
            }
            Via::Proc => {
                let path = fsat::cstr(Path::new(&format!("/proc/self/fd/{}", dir.as_raw_fd())))?;
                // SAFETY: inotify_add_watch on our descriptor with a NUL-terminated path.
                unsafe { libc::inotify_add_watch(self.fd(), path.as_ptr(), MASK) }
            }
        };
        if wd < 0 {
            let e = io::Error::last_os_error();
            // The user's inotify watches ran out.
            if e.raw_os_error() == Some(libc::ENOSPC) {
                self.lost = true;
                return Ok(Added::Full);
            }
            return Err(e);
        }
        if self.dirs.contains_key(&wd) {
            self.moved(wd, parent, name);
            return Ok(Added::Known);
        }
        if let Some(p) = parent {
            self.children.entry(p).or_default().insert(name.clone(), wd);
        }
        let d = Dir {
            parent,
            name,
            depth,
            len,
        };
        self.dirs.insert(wd, d);
        Ok(Added::New(wd))
    }

    /// Watches the directories under `top`, a list of them at a time rather than a call per
    /// level, so no tree is too deep for the stack; with `out`, reports what is there as
    /// created, for a directory that appeared after its parent was read. A directory that
    /// vanishes or can't be read meanwhile is skipped.
    fn walk(&mut self, top: i32, mut out: Option<&mut Vec<WatchEvent>>) {
        let mut todo = vec![top];
        while let Some(wd) = todo.pop() {
            let Ok(dir) = self.reopen(wd) else { continue };
            let Ok(names) = fsat::entries(&dir) else {
                continue;
            };
            for name in names {
                let Ok(is_dir) = fsat::is_dir(&dir, &name) else {
                    continue;
                };
                let os = OsStr::from_bytes(name.to_bytes()).to_os_string();
                if let Some(out) = out.as_deref_mut() {
                    match self.change(wd, Some(&os), is_dir) {
                        Some(c) => out.push(WatchEvent::Create(c)),
                        None => return,
                    }
                }
                if !is_dir {
                    continue;
                }
                let Ok(sub) = fsat::subdir(&dir, &name) else {
                    continue;
                };
                match self.add(&sub, Some(wd), os) {
                    Ok(Added::New(w)) => todo.push(w),
                    Ok(Added::Full) => return,
                    Ok(Added::Known) | Err(_) => {}
                }
            }
        }
    }

    /// A directory already watched, found as `name` in `parent`: it moved there before its old
    /// parent's IN_MOVED_FROM was read, so it is the same directory under a new name, with
    /// everything under it. Moving it again when that event comes would lose it.
    fn moved(&mut self, wd: i32, parent: Option<i32>, name: OsString) {
        let Some(old) = self.dirs.get(&wd) else {
            return;
        };
        let into_itself = parent.is_some_and(|p| self.lineage(p).contains(&wd));
        if old.parent.is_none() || into_itself || (old.parent == parent && old.name == name) {
            return;
        }
        if let Some(p) = old.parent
            && let Some(siblings) = self.children.get_mut(&p)
        {
            siblings.retain(|_, w| *w != wd);
        }
        if let Some(p) = parent {
            self.children.entry(p).or_default().insert(name.clone(), wd);
        }
        if let Some(d) = self.dirs.get_mut(&wd) {
            d.parent = parent;
            d.name = name;
        }
        // Its depth and path length, and those of everything under it, follow; past a limit
        // the watch has lost what it can no longer follow.
        let room = MAX_PATH.saturating_sub(self.prefix.as_os_str().len() + 1);
        let mut todo = vec![wd];
        while let Some(w) = todo.pop() {
            let above = self
                .dirs
                .get(&w)
                .and_then(|d| d.parent)
                .and_then(|p| self.dirs.get(&p))
                .map(|p| (p.depth, p.len));
            if let (Some((depth, len)), Some(d)) = (above, self.dirs.get_mut(&w)) {
                d.depth = depth + 1;
                d.len = len + 1 + d.name.len();
                if d.depth > self.max_depth || d.len > room {
                    self.lost = true;
                }
            }
            todo.extend(self.children.get(&w).into_iter().flat_map(|c| c.values()));
        }
    }

    /// `wd` and the directories above it, up to the watched one.
    fn lineage(&self, wd: i32) -> Vec<i32> {
        let mut up = vec![];
        let mut at = Some(wd);
        while let Some(w) = at.filter(|w| !up.contains(w)) {
            up.push(w);
            at = self.dirs.get(&w).and_then(|d| d.parent);
        }
        up
    }

    /// Whether the watched directory was removed or moved away: its path no longer leads to
    /// it. Its IN_DELETE_SELF comes only once nothing holds it open, and this watch does.
    fn missing(&self) -> bool {
        let here = stat(&self.root);
        match fsat::beneath(
            &self.workspace,
            &self.prefix,
            libc::O_RDONLY | libc::O_DIRECTORY,
            0,
        ) {
            Ok(now) => here.is_some() && stat(&now) != here,
            Err(e) => matches!(e.raw_os_error(), Some(libc::ENOENT | libc::ENOTDIR)),
        }
    }

    /// The watched directory was removed or moved away: nothing under its path is watched now.
    fn went(&mut self, out: &mut Vec<WatchEvent>) {
        self.gone = true;
        let Some(root) = self
            .dirs
            .iter()
            .find(|(_, d)| d.parent.is_none())
            .map(|(w, _)| *w)
        else {
            return;
        };
        if let Some(c) = self.change(root, None, true) {
            out.push(WatchEvent::Remove(c));
        }
        self.forget(root);
    }

    /// Stops watching `wd` and everything under it: it moved or went, and its new name (if
    /// still watched) is watched anew.
    fn forget(&mut self, wd: i32) {
        if let Some(p) = self.dirs.get(&wd).and_then(|d| d.parent)
            && let Some(siblings) = self.children.get_mut(&p)
        {
            siblings.retain(|_, w| *w != wd);
        }
        let mut todo = vec![wd];
        while let Some(w) = todo.pop() {
            // SAFETY: removes a watch from our inotify descriptor.
            unsafe { libc::inotify_rm_watch(self.fd(), w) };
            self.dirs.remove(&w);
            todo.extend(
                self.children
                    .remove(&w)
                    .into_iter()
                    .flat_map(|c| c.into_values()),
            );
        }
    }

    /// Reads a buffer of what the kernel has queued, without waiting, into `out`; once, so a
    /// steady stream of changes still lets them be sent.
    fn read(&mut self, out: &mut Vec<WatchEvent>) -> io::Result<()> {
        // Taken while the events it holds change the tree.
        let mut buf = std::mem::take(&mut self.buf);
        let read = self.read_into(&mut buf, out);
        self.buf = buf;
        read
    }

    fn read_into(&mut self, buf: &mut [u8], out: &mut Vec<WatchEvent>) -> io::Result<()> {
        const HEADER: usize = std::mem::size_of::<libc::inotify_event>();
        loop {
            // SAFETY: reads into our buffer of the length passed.
            let n = unsafe { libc::read(self.fd(), buf.as_mut_ptr().cast(), buf.len()) };
            if n < 0 {
                let e = io::Error::last_os_error();
                return match e.kind() {
                    io::ErrorKind::WouldBlock => Ok(()),
                    io::ErrorKind::Interrupted => continue,
                    _ => Err(e),
                };
            }
            let n = n as usize;
            let mut at = 0;
            while at + HEADER <= n {
                // SAFETY: the kernel wrote a whole event header here; read unaligned from bytes.
                let ev: libc::inotify_event =
                    unsafe { std::ptr::read_unaligned(buf[at..].as_ptr().cast()) };
                let end = (at + HEADER + ev.len as usize).min(n);
                let name = &buf[at + HEADER..end];
                let name = name.split(|b| *b == 0).next().unwrap_or_default();
                at = end;
                self.event(ev.wd, ev.mask, OsStr::from_bytes(name), out);
            }
            return Ok(());
        }
    }

    fn event(&mut self, wd: i32, mask: u32, name: &OsStr, out: &mut Vec<WatchEvent>) {
        if mask & libc::IN_Q_OVERFLOW != 0 {
            self.lost = true;
            return;
        }
        if mask & libc::IN_IGNORED != 0 {
            if self.dirs.contains_key(&wd) {
                self.forget(wd);
            }
            return;
        }
        let Some(dir) = self.dirs.get(&wd) else {
            return;
        };
        if name.is_empty() {
            // About a directory itself: a subdirectory's parent reports it, and the watched
            // directory has none here.
            if dir.parent.is_some() {
                return;
            }
            if mask & (libc::IN_DELETE_SELF | libc::IN_MOVE_SELF) != 0 {
                self.went(out);
            } else if mask & libc::IN_ATTRIB != 0
                && let Some(c) = self.change(wd, None, true)
            {
                out.push(WatchEvent::Chmod(c));
            }
            return;
        }
        let is_dir = mask & libc::IN_ISDIR != 0;
        let Some(change) = self.change(wd, Some(name), is_dir) else {
            return;
        };
        if mask & (libc::IN_CREATE | libc::IN_MOVED_TO) != 0 {
            out.push(WatchEvent::Create(change));
            if is_dir && self.recursive {
                // Files made in it before its watch was added are reported here.
                let sub = self
                    .reopen(wd)
                    .and_then(|d| fsat::subdir(&d, &fsat::cstr(Path::new(name))?));
                if let Ok(sub) = sub
                    && let Ok(Added::New(w)) = self.add(&sub, Some(wd), name.to_os_string())
                {
                    self.walk(w, Some(out));
                }
            }
        } else if mask & libc::IN_MODIFY != 0 {
            out.push(WatchEvent::Write(change));
        } else if mask & libc::IN_ATTRIB != 0 {
            out.push(WatchEvent::Chmod(change));
        } else if mask & libc::IN_DELETE != 0 {
            out.push(WatchEvent::Remove(change));
        } else if mask & libc::IN_MOVED_FROM != 0 {
            out.push(WatchEvent::Rename(change));
            if let Some(&sub) = self.children.get(&wd).and_then(|c| c.get(name)) {
                self.forget(sub);
            }
        }
    }
}

/// Lines waiting for the daemon. A write to a path already waiting is the same news.
#[derive(Debug, Default)]
struct Outbox {
    queue: VecDeque<WatchEvent>,
    writes: HashSet<String>,
    /// The line being written, and how much of it is out.
    head: Vec<u8>,
    at: usize,
    ending: bool,
    max: usize,
}

impl Outbox {
    fn push(&mut self, ev: WatchEvent) {
        if self.ending {
            return;
        }
        if let WatchEvent::Write(c) = &ev
            && !self.writes.insert(c.path.clone())
        {
            return;
        }
        if self.queue.len() >= self.max {
            return self.end(WatchEnd::Overflow);
        }
        self.queue.push_back(ev);
    }

    /// Drops what waits (a line half written is finished) and ends with `reason`.
    fn end(&mut self, reason: WatchEnd) {
        self.queue.clear();
        self.writes.clear();
        self.finish(reason);
    }

    /// Ends with `reason` after what waits.
    fn finish(&mut self, reason: WatchEnd) {
        self.queue.push_back(WatchEvent::End { reason });
        self.ending = true;
    }

    fn waiting(&self) -> bool {
        self.at < self.head.len() || !self.queue.is_empty()
    }

    /// Writes what the socket takes now.
    fn flush(&mut self, sock: &mut UnixStream) -> io::Result<()> {
        loop {
            if self.at == self.head.len() {
                let Some(ev) = self.queue.pop_front() else {
                    return Ok(());
                };
                if let WatchEvent::Write(c) = &ev {
                    self.writes.remove(&c.path);
                }
                self.head = serde_json::to_vec(&ev).map_err(io::Error::other)?;
                self.head.push(b'\n');
                self.at = 0;
            }
            match sock.write(&self.head[self.at..]) {
                Ok(n) => self.at += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
    }
}

fn line(sock: &mut UnixStream, reply: &FileReply) -> io::Result<()> {
    let mut l = serde_json::to_vec(reply).map_err(io::Error::other)?;
    l.push(b'\n');
    sock.write_all(&l)
}

/// Answers on `sock` that the watch can't start.
pub fn refuse(sock: &mut UnixStream, e: &io::Error) {
    let reply = FileReply {
        error: Some(failure(e)),
        ..Default::default()
    };
    let _ = line(sock, &reply);
}

/// Watches `rel` beneath `workspace` (`max_depth` deep when `recursive`), answering on `sock`
/// with a [`FileReply`] line, then writing a [`WatchEvent`] line per change until the daemon
/// hangs up. It ends by itself, with an end line, on `overflow`, or `stopped` once `rel` itself
/// is removed or moved away. `done` runs once it watches no more, before that line goes out, so
/// a client that watches again on reading it finds the watch's place free.
pub fn serve(
    sock: &mut UnixStream,
    workspace: &OwnedFd,
    rel: &Path,
    recursive: bool,
    max_depth: usize,
    via: Via,
    done: impl FnOnce(),
) {
    let tree = Tree::new(workspace, rel, recursive, max_depth, via);
    serve_with(sock, tree, MAX_PENDING, done);
}

fn serve_with(sock: &mut UnixStream, tree: io::Result<Tree>, max: usize, done: impl FnOnce()) {
    let tree = match tree {
        Ok(t) => t,
        Err(e) => {
            done();
            return refuse(sock, &e);
        }
    };
    if line(sock, &FileReply::default()).is_err() || sock.set_nonblocking(true).is_err() {
        return;
    }
    let mut out = Outbox {
        max,
        ..Default::default()
    };
    let mut batch = Vec::new();
    let mut watching = Some(tree);
    let mut done = Some(done);
    loop {
        if let Some(t) = &watching {
            if t.lost && !out.ending {
                out.end(WatchEnd::Overflow);
            }
            if t.gone && !out.ending {
                out.finish(WatchEnd::Stopped);
            }
        }
        if out.ending && watching.is_some() {
            // Closing an inotify instance with many watches takes a while: done first.
            watching = None;
            if let Some(d) = done.take() {
                d();
            }
        }
        if out.waiting() && out.flush(sock).is_err() {
            return;
        }
        if out.ending && !out.waiting() {
            return;
        }
        let mut fds = [
            libc::pollfd {
                // poll skips a negative descriptor.
                fd: watching.as_ref().map_or(-1, Tree::fd),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: sock.as_raw_fd(),
                events: libc::POLLIN | if out.waiting() { libc::POLLOUT } else { 0 },
                revents: 0,
            },
        ];
        // SAFETY: polls two descriptors we hold.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), 2, GONE_CHECK_MS) };
        if ready < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return;
        }
        // The daemon sends nothing: readable means it hung up.
        if fds[1].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR) != 0 {
            let mut b = [0u8; 64];
            match sock.read(&mut b) {
                Ok(0) => return,
                Err(e) if e.kind() != io::ErrorKind::WouldBlock => return,
                _ => {}
            }
        }
        let Some(tree) = watching.as_mut() else {
            continue;
        };
        if ready == 0 && !tree.gone && tree.missing() {
            tree.went(&mut batch);
        }
        if fds[0].revents & libc::POLLIN != 0 && tree.read(&mut batch).is_err() {
            tree.lost = true;
        }
        for ev in batch.drain(..) {
            out.push(ev);
        }
    }
}

/// Whether `path` is one a watch of `prefix` could report: relative, with no `..`, under it.
pub fn plain(path: &str, prefix: &Path) -> bool {
    let p = Path::new(path);
    p.components().all(|c| matches!(c, Component::Normal(_))) && p.starts_with(prefix)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::*;
    use std::time::{Duration, Instant};

    /// The tests' threads share a working directory, so a `Cwd` watch needs one of its own,
    /// which a container's seccomp profile may refuse.
    fn own_cwd() -> bool {
        // SAFETY: unshare with a valid flag, affecting only this thread.
        let own = unsafe { libc::unshare(libc::CLONE_FS) } == 0;
        if !own {
            eprintln!("SKIP: no working directory of this thread's own");
        }
        own
    }

    fn open(p: &Path) -> OwnedFd {
        let f = std::fs::File::open(p).unwrap();
        f.into()
    }

    fn change(path: &str, is_dir: bool) -> WatchChange {
        WatchChange {
            path: path.into(),
            is_dir,
        }
    }

    /// Reads until `want` has been seen or two seconds pass.
    fn until(tree: &mut Tree, want: &WatchEvent) -> Vec<WatchEvent> {
        let mut got = vec![];
        let deadline = Instant::now() + Duration::from_secs(2);
        while !got.contains(want) && Instant::now() < deadline {
            tree.read(&mut got).unwrap();
            std::thread::sleep(Duration::from_millis(10));
        }
        got
    }

    #[test]
    fn a_tree_reports_changes_with_their_paths_and_follows_new_directories() {
        reports_changes(Via::Proc);
        if own_cwd() {
            reports_changes(Via::Cwd);
        }
    }

    fn reports_changes(via: Via) {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("src/old")).unwrap();
        let ws = open(d.path());
        let mut t = Tree::new(&ws, Path::new("src"), true, MAX_DEPTH, via).unwrap();
        let src = d.path().join("src");
        std::fs::write(src.join("a.txt"), "1").unwrap();
        std::fs::write(src.join("old/b.txt"), "2").unwrap();
        std::fs::rename(src.join("a.txt"), src.join("c.txt")).unwrap();
        std::fs::set_permissions(
            src.join("c.txt"),
            std::os::unix::fs::PermissionsExt::from_mode(0o600),
        )
        .unwrap();
        std::fs::remove_file(src.join("c.txt")).unwrap();
        let got = until(&mut t, &WatchEvent::Remove(change("src/c.txt", false)));
        for want in [
            WatchEvent::Create(change("src/a.txt", false)),
            WatchEvent::Write(change("src/a.txt", false)),
            WatchEvent::Create(change("src/old/b.txt", false)),
            WatchEvent::Rename(change("src/a.txt", false)),
            WatchEvent::Create(change("src/c.txt", false)),
            WatchEvent::Chmod(change("src/c.txt", false)),
            WatchEvent::Remove(change("src/c.txt", false)),
        ] {
            assert!(got.contains(&want), "{want:?} missing from {got:?}");
        }

        // A new directory, and a file made in it before its watch could be added.
        std::fs::create_dir_all(src.join("new/deep")).unwrap();
        std::fs::write(src.join("new/deep/f"), "x").unwrap();
        let got = until(&mut t, &WatchEvent::Create(change("src/new/deep/f", false)));
        assert!(
            got.contains(&WatchEvent::Create(change("src/new", true))),
            "{got:?}"
        );
        std::fs::write(src.join("new/deep/g"), "y").unwrap();
        until(&mut t, &WatchEvent::Create(change("src/new/deep/g", false)));

        // A directory moved within the tree is watched under its new name only.
        std::fs::rename(src.join("new"), src.join("moved")).unwrap();
        let got = until(&mut t, &WatchEvent::Create(change("src/moved", true)));
        assert!(
            got.contains(&WatchEvent::Rename(change("src/new", true))),
            "{got:?}"
        );
        std::fs::write(src.join("moved/deep/h"), "z").unwrap();
        let got = until(
            &mut t,
            &WatchEvent::Create(change("src/moved/deep/h", false)),
        );
        assert!(
            !got.iter()
                .any(|e| matches!(e, WatchEvent::Create(c) if c.path.starts_with("src/new/"))),
            "{got:?}"
        );
        assert!(!t.lost);
    }

    #[test]
    fn symlinks_are_never_followed_out_and_a_plain_watch_stays_on_its_directory() {
        let d = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("sub")).unwrap();
        std::os::unix::fs::symlink(outside.path(), d.path().join("out")).unwrap();
        std::os::unix::fs::symlink("sub", d.path().join("in")).unwrap();
        let ws = open(d.path());

        let e = Tree::new(&ws, Path::new("out"), true, MAX_DEPTH, Via::Proc).unwrap_err();
        assert!(failure(&e).outside, "{e}");
        let e = Tree::new(&ws, Path::new("out/x"), true, MAX_DEPTH, Via::Proc).unwrap_err();
        assert!(failure(&e).outside, "{e}");
        std::fs::write(d.path().join("file"), "").unwrap();
        let e = Tree::new(&ws, Path::new("file"), false, MAX_DEPTH, Via::Proc).unwrap_err();
        let f = failure(&e);
        assert_eq!(
            (f.errno, f.message.as_str()),
            (libc::ENOTDIR, "not a directory")
        );
        let e = Tree::new(&ws, Path::new("nope"), false, MAX_DEPTH, Via::Proc).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::NotFound);

        // A link that stays inside is followed for the watched directory, named as asked.
        let mut t = Tree::new(&ws, Path::new("in"), false, MAX_DEPTH, Via::Proc).unwrap();
        std::fs::write(d.path().join("sub/f"), "").unwrap();
        until(&mut t, &WatchEvent::Create(change("in/f", false)));

        // From the workspace, recursive: the link out is a name, never a directory to watch.
        let mut t = Tree::new(&ws, Path::new(""), true, MAX_DEPTH, Via::Proc).unwrap();
        assert_eq!(t.dirs.len(), 2, "the workspace and sub: {:?}", t.dirs);
        std::fs::write(outside.path().join("secret"), "s").unwrap();
        std::fs::write(d.path().join("sub/g"), "").unwrap();
        let got = until(&mut t, &WatchEvent::Create(change("sub/g", false)));
        assert!(!format!("{got:?}").contains("secret"), "{got:?}");

        // Not recursive: a new directory is reported, what happens in it isn't.
        let mut t = Tree::new(&ws, Path::new(""), false, MAX_DEPTH, Via::Proc).unwrap();
        std::fs::create_dir(d.path().join("later")).unwrap();
        std::fs::write(d.path().join("later/x"), "").unwrap();
        std::fs::write(d.path().join("marker"), "").unwrap();
        let got = until(&mut t, &WatchEvent::Create(change("marker", false)));
        assert!(got.contains(&WatchEvent::Create(change("later", true))));
        assert!(!got.contains(&WatchEvent::Create(change("later/x", false))));
    }

    #[test]
    fn a_tree_too_big_or_a_daemon_too_slow_ends_with_overflow() {
        let d = tempfile::tempdir().unwrap();
        for i in 0..4 {
            std::fs::create_dir_all(d.path().join(format!("d{i}"))).unwrap();
        }
        let ws = open(d.path());
        let t = Tree::with_limit(&ws, Path::new(""), true, MAX_DEPTH, Via::Proc, 3).unwrap();
        assert!(t.lost, "five directories, room for three");

        // Watching and served: a daemon that doesn't read gets an overflow end once it does,
        // and the watch is given up before that line is written.
        let (ours, mut theirs) = UnixStream::pair().unwrap();
        let tree = Tree::new(&ws, Path::new(""), false, MAX_DEPTH, Via::Proc);
        let released = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done = {
            let released = released.clone();
            move || released.store(true, std::sync::atomic::Ordering::SeqCst)
        };
        let served = std::thread::spawn(move || serve_with(&mut theirs, tree, 8, done));
        let mut first = String::new();
        let mut r = std::io::BufReader::new(ours.try_clone().unwrap());
        std::io::BufRead::read_line(&mut r, &mut first).unwrap();
        let first: FileReply = serde_json::from_str(&first).unwrap();
        assert_eq!(first.error, None, "watching");
        for i in 0..20_000 {
            std::fs::write(d.path().join(format!("f{i}")), "").unwrap();
        }
        let mut last = String::new();
        let mut l = String::new();
        while std::io::BufRead::read_line(&mut r, &mut l).unwrap() > 0 {
            if l.contains("\"end\"") {
                assert!(
                    released.load(std::sync::atomic::Ordering::SeqCst),
                    "given up before its end line is out"
                );
            }
            last = std::mem::take(&mut l);
        }
        served.join().unwrap();
        assert_eq!(last.trim_end(), r#"{"type":"end","reason":"overflow"}"#);
    }

    #[test]
    fn serving_stops_when_the_daemon_hangs_up() {
        let d = tempfile::tempdir().unwrap();
        let ws = open(d.path());
        let (ours, mut theirs) = UnixStream::pair().unwrap();
        let tree = Tree::new(&ws, Path::new(""), false, MAX_DEPTH, Via::Proc);
        let served = std::thread::spawn(move || serve_with(&mut theirs, tree, MAX_PENDING, || {}));
        let mut r = std::io::BufReader::new(ours.try_clone().unwrap());
        let mut l = String::new();
        std::io::BufRead::read_line(&mut r, &mut l).unwrap();
        std::fs::write(d.path().join("done"), "").unwrap();
        l.clear();
        std::io::BufRead::read_line(&mut r, &mut l).unwrap();
        assert_eq!(
            l,
            "{\"type\":\"create\",\"path\":\"done\",\"is_dir\":false}\n"
        );
        ours.shutdown(std::net::Shutdown::Both).unwrap();
        served.join().unwrap();

        // The watch can't start: the only answer says why.
        let (mut ours, mut theirs) = UnixStream::pair().unwrap();
        serve(
            &mut theirs,
            &ws,
            Path::new("missing"),
            true,
            MAX_DEPTH,
            Via::Proc,
            || {},
        );
        drop(theirs);
        let mut all = String::new();
        ours.read_to_string(&mut all).unwrap();
        let reply: FileReply = serde_json::from_str(all.trim()).unwrap();
        assert_eq!(reply.error.unwrap().errno, libc::ENOENT);
    }

    #[test]
    fn writes_waiting_to_be_sent_are_one_and_too_many_waiting_overflow() {
        let mut out = Outbox {
            max: 4,
            ..Default::default()
        };
        let write = |p: &str| WatchEvent::Write(change(p, false));
        for _ in 0..10 {
            out.push(write("a"));
        }
        out.push(write("b"));
        assert_eq!(out.queue, [write("a"), write("b")]);
        let (mut ours, theirs) = UnixStream::pair().unwrap();
        ours.set_nonblocking(true).unwrap();
        out.flush(&mut ours).unwrap();
        assert!(!out.waiting());
        out.push(write("a"));
        assert_eq!(out.queue, [write("a")], "news again once sent");
        for i in 0..4 {
            out.push(WatchEvent::Create(change(&format!("f{i}"), false)));
        }
        let overflow = WatchEvent::End {
            reason: WatchEnd::Overflow,
        };
        assert_eq!(out.queue, [overflow]);
        out.push(write("late"));
        assert_eq!(out.queue.len(), 1, "nothing after the end");
        drop(theirs);
    }

    /// `depth` directories named `name`, each in the one before, under `at`; made relative to
    /// the one before, as no path to the bottom would fit in `PATH_MAX`.
    fn chain(at: &Path, name: &str, depth: usize) -> OwnedFd {
        let name = std::ffi::CString::new(name).unwrap();
        let mut dir = open(at);
        for _ in 0..depth {
            // SAFETY: mkdirat relative to a directory we hold.
            assert_eq!(
                unsafe { libc::mkdirat(dir.as_raw_fd(), name.as_ptr(), 0o755) },
                0
            );
            dir = fsat::subdir(&dir, &name).unwrap();
        }
        dir
    }

    /// Removes the chain of `d` directories under `at` a level at a time, without recursing or
    /// holding a descriptor per level, as `remove_dir_all` would.
    fn unchain(at: &Path) {
        let root = open(at);
        let rename = |from: &OwnedFd, a: &std::ffi::CStr, to: &OwnedFd, b: &std::ffi::CStr| {
            // SAFETY: renameat between directories we hold.
            unsafe { libc::renameat(from.as_raw_fd(), a.as_ptr(), to.as_raw_fd(), b.as_ptr()) }
        };
        while let Ok(top) = fsat::subdir(&root, c"d") {
            let pulled = rename(&top, c"d", &root, c"next") == 0;
            // SAFETY: unlinkat relative to a directory we hold.
            unsafe { libc::unlinkat(root.as_raw_fd(), c"d".as_ptr(), libc::AT_REMOVEDIR) };
            if !pulled {
                return;
            }
            rename(&root, c"next", &root, c"d");
        }
    }

    /// The bytes a tree keeps per directory: its name, never its whole path.
    fn kept(t: &Tree) -> usize {
        t.dirs.values().map(|d| d.name.len()).sum()
    }

    #[test]
    fn a_tree_too_deep_ends_with_overflow_on_a_small_stack_in_little_memory() {
        let d = tempfile::tempdir().unwrap();
        for dir in ["deep", "later", "outside"] {
            std::fs::create_dir(d.path().join(dir)).unwrap();
        }
        chain(&d.path().join("deep"), "d", 10_000);
        chain(&d.path().join("outside"), "d", 10_000);
        let ws = open(d.path());
        let small = std::thread::Builder::new().stack_size(128 << 10);
        let ran = small
            .spawn(move || {
                let t = Tree::new(&ws, Path::new("deep"), true, MAX_DEPTH, Via::Proc).unwrap();
                assert!(t.lost, "deeper than {MAX_DEPTH}");
                assert!(t.dirs.len() <= MAX_DEPTH + 1, "{}", t.dirs.len());
                assert!(kept(&t) <= MAX_DEPTH, "{}", kept(&t));

                // One already open when a deep tree is moved in.
                let mut t = Tree::new(&ws, Path::new("later"), true, MAX_DEPTH, Via::Proc).unwrap();
                assert!(!t.lost);
                // SAFETY: renameat relative to the workspace we hold.
                let moved = unsafe {
                    libc::renameat(
                        ws.as_raw_fd(),
                        c"outside/d".as_ptr(),
                        ws.as_raw_fd(),
                        c"later/d".as_ptr(),
                    )
                };
                assert_eq!(moved, 0);
                t.read(&mut vec![]).unwrap();
                assert!(t.lost);
                assert!(kept(&t) <= MAX_DEPTH, "{}", kept(&t));

                // Served, it ends with overflow.
                let (mut ours, mut theirs) = UnixStream::pair().unwrap();
                serve(
                    &mut theirs,
                    &ws,
                    Path::new("deep"),
                    true,
                    MAX_DEPTH,
                    Via::Proc,
                    || {},
                );
                drop(theirs);
                let mut all = String::new();
                ours.read_to_string(&mut all).unwrap();
                assert_eq!(
                    all.lines().last(),
                    Some(r#"{"type":"end","reason":"overflow"}"#)
                );
            })
            .unwrap()
            .join();
        unchain(&d.path().join("deep"));
        unchain(&d.path().join("later"));
        assert!(ran.is_ok(), "the watch crashed its thread");
    }

    #[test]
    fn a_path_too_long_to_report_ends_with_overflow() {
        let d = tempfile::tempdir().unwrap();
        let ws = open(d.path());
        let long = "n".repeat(250);
        // 16 levels of 251 bytes fit in PATH_MAX; a 200-byte name under them doesn't.
        let bottom = chain(d.path(), &long, 16);
        let mut t = Tree::new(&ws, Path::new(""), true, MAX_DEPTH, Via::Proc).unwrap();
        assert!(!t.lost);
        let f = std::ffi::CString::new("f".repeat(200)).unwrap();
        // SAFETY: openat relative to a directory we hold; the descriptor is closed at once.
        let fd = unsafe {
            libc::openat(
                bottom.as_raw_fd(),
                f.as_ptr(),
                libc::O_CREAT | libc::O_WRONLY,
                0o644,
            )
        };
        assert!(fd >= 0);
        // SAFETY: closes the descriptor just opened.
        unsafe { libc::close(fd) };
        let mut got = vec![];
        t.read(&mut got).unwrap();
        assert!(got.is_empty() && t.lost, "{got:?}");

        // Seventeen levels don't fit at all: the watch can't follow the tree whole.
        // SAFETY: mkdirat relative to a directory we hold.
        let name = std::ffi::CString::new(long).unwrap();
        assert_eq!(
            unsafe { libc::mkdirat(bottom.as_raw_fd(), name.as_ptr(), 0o755) },
            0
        );
        let t = Tree::new(&ws, Path::new(""), true, MAX_DEPTH, Via::Proc).unwrap();
        assert!(t.lost);
    }

    #[test]
    fn a_watch_whose_directory_goes_reports_it_and_stops() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("w/sub")).unwrap();
        let ws = open(d.path());
        let (ours, mut theirs) = UnixStream::pair().unwrap();
        let tree = Tree::new(&ws, Path::new("w"), true, MAX_DEPTH, Via::Proc);
        let served = std::thread::spawn(move || serve_with(&mut theirs, tree, MAX_PENDING, || {}));
        let mut r = std::io::BufReader::new(ours);
        let mut first = String::new();
        std::io::BufRead::read_line(&mut r, &mut first).unwrap();
        std::fs::remove_dir_all(d.path().join("w")).unwrap();
        let mut rest = String::new();
        r.read_to_string(&mut rest).unwrap();
        served.join().unwrap();
        let lines: Vec<&str> = rest.lines().collect();
        assert_eq!(
            lines[lines.len() - 2..],
            [
                r#"{"type":"remove","path":"w","is_dir":true}"#,
                r#"{"type":"end","reason":"stopped"}"#
            ],
            "{rest}"
        );
    }

    #[test]
    fn a_directory_moved_before_its_old_parent_is_read_stays_watched() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("w/a/sub/deep")).unwrap();
        let ws = open(d.path());
        let mut t = Tree::new(&ws, Path::new("w"), true, MAX_DEPTH, Via::Proc).unwrap();
        let w = d.path().join("w");
        // Both before the watch reads anything: the walk of b finds sub already watched.
        std::fs::create_dir(w.join("b")).unwrap();
        std::fs::rename(w.join("a/sub"), w.join("b/sub")).unwrap();
        t.read(&mut vec![]).unwrap();
        std::fs::write(w.join("b/sub/f"), "x").unwrap();
        std::fs::write(w.join("b/sub/deep/g"), "y").unwrap();
        let got = until(&mut t, &WatchEvent::Write(change("w/b/sub/deep/g", false)));
        assert!(
            got.contains(&WatchEvent::Write(change("w/b/sub/f", false))),
            "{got:?}"
        );
        assert!(!t.lost);
        assert_eq!(t.dirs.len(), 5, "w, a, b, sub, deep: {:?}", t.dirs);

        // Moved out of the tree, it is forgotten with what is under it.
        std::fs::rename(w.join("b/sub"), d.path().join("away")).unwrap();
        t.read(&mut vec![]).unwrap();
        assert_eq!(t.dirs.len(), 3, "w, a, b: {:?}", t.dirs);
        std::fs::write(d.path().join("away/deep/h"), "z").unwrap();
        std::fs::write(w.join("marker"), "").unwrap();
        let got = until(&mut t, &WatchEvent::Create(change("w/marker", false)));
        assert!(!format!("{got:?}").contains("deep/h"), "{got:?}");
        assert!(!t.lost);
    }

    #[test]
    fn plain_paths_stay_under_the_watched_directory() {
        assert!(plain("src/a", Path::new("src")));
        assert!(plain("src", Path::new("src")));
        assert!(plain("a", Path::new("")));
        assert!(!plain("src/../etc", Path::new("src")));
        assert!(!plain("/etc/passwd", Path::new("")));
        assert!(!plain("other/a", Path::new("src")));
    }
}
