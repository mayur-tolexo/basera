//! Workspace paths opened relative to a directory the caller holds, so neither `..` nor a symlink
//! can lead out of it: for the changes and watches a sandbox makes for the daemon.

use std::ffi::{CStr, CString};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

/// `p` for a libc call; the empty path is `.`.
pub fn cstr(p: &Path) -> io::Result<CString> {
    let p = if p.as_os_str().is_empty() {
        Path::new(".")
    } else {
        p
    };
    CString::new(p.as_os_str().as_bytes()).map_err(|_| io::ErrorKind::InvalidInput.into())
}

/// The kernel's `struct open_how` (libc's can't be built outside it).
#[repr(C)]
struct OpenHow {
    flags: u64,
    mode: u64,
    resolve: u64,
}

/// Opens `rel` under `root` with the kernel refusing any resolution (`..`, a symlink) that would
/// leave it: `EXDEV` then.
pub fn beneath(root: &OwnedFd, rel: &Path, flags: i32, mode: u32) -> io::Result<OwnedFd> {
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
        return Err(io::Error::last_os_error());
    }
    // SAFETY: just opened, owned by nobody else.
    Ok(unsafe { OwnedFd::from_raw_fd(fd as i32) })
}

/// Opens the directory `name` in `dir` for reading, refusing a symlink.
pub fn subdir(dir: &OwnedFd, name: &CStr) -> io::Result<OwnedFd> {
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // SAFETY: openat relative to a directory we hold.
    let fd = unsafe { libc::openat(dir.as_raw_fd(), name.as_ptr(), flags) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: just opened, owned by nobody else.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Whether `name` in `dir` is a directory itself, not a symlink to one.
pub fn is_dir(dir: &OwnedFd, name: &CStr) -> io::Result<bool> {
    // SAFETY: a zeroed stat is a valid buffer for fstatat to fill.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: fstatat relative to a directory we hold, into our buffer; a symlink is not followed.
    if unsafe {
        libc::fstatat(
            dir.as_raw_fd(),
            name.as_ptr(),
            &mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(st.st_mode & libc::S_IFMT == libc::S_IFDIR)
}

/// The names in `dir`, without `.` and `..`.
pub fn entries(dir: &OwnedFd) -> io::Result<Vec<CString>> {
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
