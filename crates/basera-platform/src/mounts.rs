//! Mounts on the host for sandboxes' directories.

use std::io;
use std::path::Path;

/// Mounts a new tmpfs of at most `size` bytes at `at`, replacing what was mounted there.
#[cfg(target_os = "linux")]
pub fn tmpfs(at: &Path, size: u64, mode: u32) -> io::Result<()> {
    unmount(at)?;
    std::fs::create_dir_all(at)?;
    let target = c(at)?;
    let data = std::ffi::CString::new(format!("size={size},mode={mode:o}"))?;
    // SAFETY: valid C strings; the data is tmpfs's option string.
    let r = unsafe {
        libc::mount(
            c"tmpfs".as_ptr(),
            target.as_ptr(),
            c"tmpfs".as_ptr(),
            libc::MS_NOSUID | libc::MS_NODEV,
            data.as_ptr().cast(),
        )
    };
    match r {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

#[cfg(not(target_os = "linux"))]
pub fn tmpfs(_: &Path, _: u64, _: u32) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "tmpfs needs Linux",
    ))
}

/// Unmounts whatever is mounted at `at`; nothing there, or no such directory, is fine.
#[cfg(target_os = "linux")]
pub fn unmount(at: &Path) -> io::Result<()> {
    if !at.exists() {
        return Ok(());
    }
    let target = c(at)?;
    loop {
        // SAFETY: a valid path.
        if unsafe { libc::umount2(target.as_ptr(), libc::MNT_DETACH) } != 0 {
            let e = io::Error::last_os_error();
            // EINVAL: not a mount point (any more).
            return if e.raw_os_error() == Some(libc::EINVAL) {
                Ok(())
            } else {
                Err(e)
            };
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub fn unmount(_: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(target_os = "linux")]
fn c(p: &Path) -> io::Result<std::ffi::CString> {
    std::ffi::CString::new(p.as_os_str().as_encoded_bytes()).map_err(io::Error::other)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn size(p: &Path) -> u64 {
        let c = c(p).unwrap();
        let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: a valid path and a zeroed struct for the kernel to fill.
        assert_eq!(unsafe { libc::statvfs(c.as_ptr(), &mut s) }, 0);
        s.f_blocks * s.f_frsize
    }

    #[test]
    fn a_tmpfs_replaces_itself_and_unmounts() {
        // SAFETY: geteuid has no preconditions.
        if unsafe { libc::geteuid() } != 0 {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let at = dir.path().join("run");
        tmpfs(&at, 1 << 20, 0o755).unwrap();
        assert_eq!(size(&at), 1 << 20);
        std::fs::write(at.join("f"), b"x").unwrap();
        tmpfs(&at, 2 << 20, 0o755).unwrap();
        assert_eq!(size(&at), 2 << 20, "the old one is gone, not stacked");
        assert!(!at.join("f").exists());
        unmount(&at).unwrap();
        assert_ne!(size(&at), 2 << 20);
        unmount(&at).unwrap();
        unmount(&dir.path().join("missing")).unwrap();
    }
}
