//! Workspace changes the daemon makes through pid 1 inside a gVisor sandbox (`ToInit::File`).
//! gVisor's inotify lives in its own kernel, so a file the daemon writes on the host wakes no
//! watcher inside; made here, as the agent's user, the change is the agent's own.

use basera_policy::wire::{FileChange, FileFailure, FileReply, IngressHello};
use std::ffi::{CStr, CString};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const WORKSPACE: &str = "/workspace";

/// How often a long removal tells the daemon it is still at work.
const HEARTBEAT: Duration = Duration::from_secs(1);

/// Forks a child that dials `socket` with `hello`, becomes `ids` under the commands' `seccomp`
/// and makes `change`, answering with [`FileReply`] lines. Forking keeps pid 1 single-threaded.
pub(crate) fn start(
    hello: IngressHello,
    change: FileChange,
    socket: &Path,
    ids: (u32, u32),
    seccomp: &[seccompiler::BpfProgram],
) {
    // SAFETY: called from pid 1, which is single-threaded.
    let pid = unsafe { libc::fork() };
    if pid != 0 {
        return;
    }
    super::detach_helper();
    // Dialled as root: the socket is the daemon's, which the agent's user can't open.
    let Ok(mut daemon) = UnixStream::connect(socket) else {
        std::process::exit(0)
    };
    if send(&mut daemon, serde_json::to_vec(&hello)).is_ok() {
        let root = become_user(ids, seccomp).and_then(|()| open_root(Path::new(WORKSPACE)));
        match root {
            Ok(root) => answer(&mut daemon, &root, change),
            Err(e) => {
                let _ = send(&mut daemon, serde_json::to_vec(&failed(e)));
            }
        }
    }
    std::process::exit(0)
}

fn send(daemon: &mut UnixStream, line: serde_json::Result<Vec<u8>>) -> io::Result<()> {
    let mut line = line.map_err(io::Error::other)?;
    line.push(b'\n');
    daemon.write_all(&line)
}

/// The agent's identity and restrictions as its commands get them, and the usual umask: what a
/// change creates is the agent's, 0644 or 0755.
fn become_user((uid, gid): (u32, u32), seccomp: &[seccompiler::BpfProgram]) -> Result<(), Failed> {
    // SAFETY: identity and prctl calls in a single-threaded child.
    unsafe {
        if uid != 0
            && (libc::setgroups(0, std::ptr::null()) != 0
                || libc::setgid(gid) != 0
                || libc::setuid(uid) != 0)
        {
            return Err(io::Error::last_os_error().into());
        }
        if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
            return Err(io::Error::last_os_error().into());
        }
        libc::umask(0o022);
    }
    for p in seccomp {
        seccompiler::apply_filter(p).map_err(io::Error::other)?;
    }
    Ok(())
}

fn answer(daemon: &mut UnixStream, root: &OwnedFd, change: FileChange) {
    let done = match change {
        FileChange::Write {
            path,
            offset,
            create,
            truncate,
            sync,
        } => {
            let (mut file, size) = match open_write(root, &path, offset, create, truncate) {
                Ok(f) => f,
                Err(e) => {
                    let _ = send(daemon, serde_json::to_vec(&failed(e)));
                    return;
                }
            };
            let opened = FileReply {
                size,
                ..Default::default()
            };
            if send(daemon, serde_json::to_vec(&opened)).is_err() {
                return;
            }
            copy(daemon, &mut file, sync).map(|written| FileReply {
                written,
                ..Default::default()
            })
        }
        FileChange::SetLen { path, len } => {
            set_len(root, &path, len).map(|()| FileReply::default())
        }
        FileChange::Remove { path, recursive } => {
            // An empty line is progress, which keeps the daemon from giving up on a big tree.
            let mut last = Instant::now();
            let mut beat = || {
                if last.elapsed() >= HEARTBEAT {
                    last = Instant::now();
                    let _ = daemon.write_all(b"\n");
                }
            };
            remove(root, &path, recursive, &mut beat).map(|existed| FileReply {
                existed,
                ..Default::default()
            })
        }
        FileChange::Rename { from, to } => rename(root, &from, &to).map(|()| FileReply::default()),
    };
    let _ = send(daemon, serde_json::to_vec(&done.unwrap_or_else(failed)));
}

/// Why a change failed; `outside` when its path resolved out of the workspace.
#[derive(Debug)]
struct Failed {
    e: io::Error,
    outside: bool,
}

impl From<io::Error> for Failed {
    fn from(e: io::Error) -> Self {
        Self { e, outside: false }
    }
}

fn failed(f: Failed) -> FileReply {
    let message = if f.outside {
        "the path leads out of /workspace".to_owned()
    } else {
        f.e.to_string()
    };
    FileReply {
        error: Some(FileFailure {
            errno: f.e.raw_os_error().unwrap_or(libc::EIO),
            message,
            outside: f.outside,
        }),
        ..Default::default()
    }
}

fn cstr(p: &Path) -> io::Result<CString> {
    let p = if p.as_os_str().is_empty() {
        Path::new(".")
    } else {
        p
    };
    CString::new(p.as_os_str().as_bytes()).map_err(|_| io::ErrorKind::InvalidInput.into())
}

fn open_root(at: &Path) -> Result<OwnedFd, Failed> {
    let path = cstr(at)?;
    // SAFETY: open with a valid path.
    let fd = unsafe {
        libc::open(
            path.as_ptr(),
            libc::O_PATH | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error().into());
    }
    // SAFETY: just opened, owned by nobody else.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// The kernel's `struct open_how` (libc's can't be built outside it).
#[repr(C)]
struct OpenHow {
    flags: u64,
    mode: u64,
    resolve: u64,
}

/// Opens `rel` under `root` with the kernel refusing any resolution (`..`, a symlink) that
/// would leave it, as the daemon's handle on the workspace does.
fn beneath(root: &OwnedFd, rel: &Path, flags: i32, mode: u32) -> Result<OwnedFd, Failed> {
    let path = cstr(rel)?;
    let how = OpenHow {
        flags: (flags | libc::O_CLOEXEC) as u64,
        mode: mode.into(),
        resolve: libc::RESOLVE_BENEATH,
    };
    // SAFETY: openat2 with a valid path and an open_how of the size passed.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            root.as_raw_fd(),
            path.as_ptr(),
            &how,
            std::mem::size_of::<OpenHow>(),
        )
    };
    if fd < 0 {
        let e = io::Error::last_os_error();
        let outside = e.raw_os_error() == Some(libc::EXDEV);
        return Err(Failed { e, outside });
    }
    // SAFETY: just opened, owned by nobody else.
    Ok(unsafe { OwnedFd::from_raw_fd(fd as i32) })
}

/// The directory holding `rel`, and its name in it.
fn parent(root: &OwnedFd, rel: &Path) -> Result<(OwnedFd, CString), Failed> {
    let name = rel
        .file_name()
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
    let dir = beneath(
        root,
        rel.parent().unwrap_or(Path::new("")),
        libc::O_PATH | libc::O_DIRECTORY,
        0,
    )?;
    Ok((dir, cstr(Path::new(name))?))
}

fn check(ret: libc::c_int) -> io::Result<()> {
    if ret < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn make_parents(root: &OwnedFd, rel: &Path) -> Result<(), Failed> {
    let Some(parents) = rel.parent() else {
        return Ok(());
    };
    let mut at = PathBuf::new();
    for c in parents.components() {
        at.push(c);
        let (dir, name) = parent(root, &at)?;
        // SAFETY: mkdirat relative to a directory we hold.
        if let Err(e) = check(unsafe { libc::mkdirat(dir.as_raw_fd(), name.as_ptr(), 0o777) })
            && e.kind() != io::ErrorKind::AlreadyExists
        {
            return Err(e.into());
        }
    }
    Ok(())
}

/// The file, positioned at `offset`, and its length when opened.
fn open_write(
    root: &OwnedFd,
    rel: &Path,
    offset: u64,
    create: bool,
    truncate: bool,
) -> Result<(File, u64), Failed> {
    // openat2 refuses a mode without O_CREAT.
    let (mut flags, mut mode) = (libc::O_WRONLY | libc::O_NONBLOCK, 0);
    if create {
        make_parents(root, rel)?;
        (flags, mode) = (flags | libc::O_CREAT, 0o666);
    }
    if truncate {
        flags |= libc::O_TRUNC;
    }
    let mut f = File::from(beneath(root, rel, flags, mode)?);
    let size = f.metadata()?.len();
    f.seek(SeekFrom::Start(offset))?;
    Ok((f, size))
}

/// Writes what the daemon sends until it half-closes; the bytes written.
fn copy(daemon: &mut UnixStream, file: &mut File, sync: bool) -> Result<u64, Failed> {
    let mut buf = vec![0u8; 256 << 10];
    let mut written = 0u64;
    loop {
        let n = match daemon.read(&mut buf) {
            Ok(0) if sync => return Ok(file.sync_all().map(|()| written)?),
            Ok(0) => return Ok(written),
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        };
        file.write_all(&buf[..n])?;
        written += n as u64;
    }
}

fn set_len(root: &OwnedFd, rel: &Path, len: u64) -> Result<(), Failed> {
    let f = File::from(beneath(root, rel, libc::O_WRONLY | libc::O_NONBLOCK, 0)?);
    Ok(f.set_len(len)?)
}

/// False when there was nothing at `rel`.
fn remove(
    root: &OwnedFd,
    rel: &Path,
    recursive: bool,
    beat: &mut dyn FnMut(),
) -> Result<bool, Failed> {
    let (dir, name) = match parent(root, rel) {
        Ok(p) => p,
        Err(f) if f.e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(f) => return Err(f),
    };
    let is_dir = match is_dir(&dir, &name) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        found => found?,
    };
    if !is_dir {
        unlink(&dir, &name, 0)?;
    } else if recursive {
        remove_all(&dir, &name, beat)?;
    } else {
        unlink(&dir, &name, libc::AT_REMOVEDIR)?;
    }
    Ok(true)
}

/// Whether `name` in `dir` is a directory itself, not a symlink to one.
fn is_dir(dir: &OwnedFd, name: &CStr) -> io::Result<bool> {
    // SAFETY: a zeroed stat is a valid buffer for fstatat to fill.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: fstatat relative to a directory we hold, into our buffer; a symlink is not followed.
    check(unsafe {
        libc::fstatat(
            dir.as_raw_fd(),
            name.as_ptr(),
            &mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    })?;
    Ok(st.st_mode & libc::S_IFMT == libc::S_IFDIR)
}

fn unlink(dir: &OwnedFd, name: &CStr, flags: libc::c_int) -> io::Result<()> {
    // SAFETY: unlinkat relative to a directory we hold.
    check(unsafe { libc::unlinkat(dir.as_raw_fd(), name.as_ptr(), flags) })
}

/// Removes the directory `name` in `dir` and everything beneath it, each level opened relative
/// to the one above with O_NOFOLLOW, so nothing outside is reached; `/proc/self/fd` would need
/// a dumpable process, which an unprivileged agent's child is not.
fn remove_all(dir: &OwnedFd, name: &CStr, beat: &mut dyn FnMut()) -> io::Result<()> {
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // SAFETY: openat relative to a directory we hold.
    let fd = unsafe { libc::openat(dir.as_raw_fd(), name.as_ptr(), flags) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: just opened, owned by nobody else.
    let sub = unsafe { OwnedFd::from_raw_fd(fd) };
    for entry in entries(&sub)? {
        beat();
        if is_dir(&sub, &entry)? {
            remove_all(&sub, &entry, beat)?;
        } else {
            unlink(&sub, &entry, 0)?;
        }
    }
    unlink(dir, name, libc::AT_REMOVEDIR)
}

/// The names in `dir`, without `.` and `..`.
fn entries(dir: &OwnedFd) -> io::Result<Vec<CString>> {
    // fdopendir takes the descriptor over; closedir closes this copy, not `dir`.
    // SAFETY: duplicates a descriptor we hold.
    let copy = unsafe { libc::fcntl(dir.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
    if copy < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fdopendir on the copy we own; on failure the copy is still ours to close.
    let d = unsafe { libc::fdopendir(copy) };
    if d.is_null() {
        let e = io::Error::last_os_error();
        // SAFETY: closes the copy fdopendir didn't take.
        unsafe { libc::close(copy) };
        return Err(e);
    }
    let mut out = vec![];
    let failed = loop {
        // SAFETY: errno is per thread; cleared so the end of the stream can be told from an error.
        unsafe { *libc::__errno_location() = 0 };
        // SAFETY: readdir on the stream we opened; the entry is copied before the next call.
        let e = unsafe { libc::readdir(d) };
        if e.is_null() {
            let err = io::Error::last_os_error();
            break (err.raw_os_error() != Some(0)).then_some(err);
        }
        // SAFETY: d_name is a NUL-terminated name inside the entry readdir returned.
        let name = unsafe { CStr::from_ptr((*e).d_name.as_ptr()) };
        if name.to_bytes() != b"." && name.to_bytes() != b".." {
            out.push(name.to_owned());
        }
    };
    // SAFETY: closes the stream, and with it the copy.
    unsafe { libc::closedir(d) };
    failed.map_or(Ok(out), Err)
}

fn rename(root: &OwnedFd, from: &Path, to: &Path) -> Result<(), Failed> {
    make_parents(root, to)?;
    let (src, src_name) = parent(root, from)?;
    let (dst, dst_name) = parent(root, to)?;
    // SAFETY: renameat between two directories we hold.
    check(unsafe {
        libc::renameat(
            src.as_raw_fd(),
            src_name.as_ptr(),
            dst.as_raw_fd(),
            dst_name.as_ptr(),
        )
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn ws() -> (tempfile::TempDir, OwnedFd) {
        let d = tempfile::tempdir().unwrap();
        let root = open_root(d.path()).unwrap();
        (d, root)
    }

    fn write(root: &OwnedFd, rel: &str, offset: u64, create: bool, data: &[u8]) -> u64 {
        let (mut f, size) = open_write(root, Path::new(rel), offset, create, offset == 0).unwrap();
        f.write_all(data).unwrap();
        size
    }

    #[test]
    fn writes_create_parents_and_keep_to_the_workspace() {
        let (d, root) = ws();
        // SAFETY: umask has no preconditions; the test process's umask is restored below.
        let old = unsafe { libc::umask(0o022) };
        assert_eq!(write(&root, "a/b/c.txt", 0, true, b"hello"), 0);
        assert_eq!(write(&root, "a/b/c.txt", 1, false, b"E"), 5);
        // SAFETY: as above.
        unsafe { libc::umask(old) };
        let p = d.path().join("a/b/c.txt");
        assert_eq!(std::fs::read_to_string(&p).unwrap(), "hEllo");
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!((mode(&p), mode(&d.path().join("a/b"))), (0o644, 0o755));
        let resume = open_write(&root, Path::new("missing"), 3, false, false).unwrap_err();
        assert_eq!(resume.e.kind(), io::ErrorKind::NotFound);
        assert!(!resume.outside);

        let outside = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), d.path().join("out")).unwrap();
        std::os::unix::fs::symlink("a/b", d.path().join("in")).unwrap();
        for rel in ["out/f", "out/new/f"] {
            let f = open_write(&root, Path::new(rel), 0, true, true).unwrap_err();
            assert!(f.outside, "{rel}: {:?}", f.e);
            assert_eq!(
                failed(f).error.unwrap().message,
                "the path leads out of /workspace"
            );
        }
        assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
        write(&root, "in/d.txt", 0, true, b"through a link inside");
        assert!(d.path().join("a/b/d.txt").is_file());
    }

    #[test]
    fn set_len_remove_and_rename() {
        let (d, root) = ws();
        write(&root, "f", 0, true, b"0123456789");
        set_len(&root, Path::new("f"), 4).unwrap();
        assert_eq!(std::fs::read(d.path().join("f")).unwrap(), b"0123");

        rename(&root, Path::new("f"), Path::new("x/y/g")).unwrap();
        assert!(d.path().join("x/y/g").is_file() && !d.path().join("f").exists());

        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("keep"), "k").unwrap();
        std::os::unix::fs::symlink(outside.path(), d.path().join("x/link")).unwrap();
        assert!(
            remove(&root, Path::new("x/link/keep"), false, &mut || {})
                .unwrap_err()
                .outside
        );
        let not_empty = remove(&root, Path::new("x"), false, &mut || {}).unwrap_err();
        assert_eq!(not_empty.e.raw_os_error(), Some(libc::ENOTEMPTY));
        let mut beats = 0;
        assert!(remove(&root, Path::new("x"), true, &mut || beats += 1).unwrap());
        assert!(beats >= 3, "one beat per entry: {beats}");
        assert!(!d.path().join("x").exists());
        assert!(
            outside.path().join("keep").is_file(),
            "a symlink is removed, never followed"
        );
        assert!(!remove(&root, Path::new("x"), true, &mut || {}).unwrap());
        assert!(!remove(&root, Path::new("no/such/thing"), false, &mut || {}).unwrap());
    }
}
