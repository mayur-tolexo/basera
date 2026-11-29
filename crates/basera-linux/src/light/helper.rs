//! Starts `basera-exec` with its request on fd 3, a status pipe on fd 4 and the agent's
//! control socket on fd 5.

use basera_policy::wire::Request;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{FromRawFd, RawFd};
use std::path::Path;
use std::process::Stdio;

pub struct Spawned {
    pub child: tokio::process::Child,
    pub status: File,
}

impl Spawned {
    /// Everything the helper wrote to fd 4. Empty means the program started.
    pub async fn status(self) -> io::Result<(tokio::process::Child, Vec<u8>)> {
        let mut status = self.status;
        let buf = tokio::task::spawn_blocking(move || {
            let mut b = Vec::new();
            status.read_to_end(&mut b).map(|_| b)
        })
        .await
        .map_err(io::Error::other)??;
        Ok((self.child, buf))
    }
}

/// A close-on-exec pipe whose ends sit at fd 10 or above, so moving them to 3 and 4 in the
/// child can never overwrite one with the other.
fn high_pipe() -> io::Result<(RawFd, RawFd)> {
    let mut fds = [0; 2];
    // SAFETY: pipe2 fills a two-element array.
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut out = [0; 2];
    for (i, fd) in fds.iter().enumerate() {
        // SAFETY: duplicates a descriptor we own, then closes the original.
        let high = unsafe { libc::fcntl(*fd, libc::F_DUPFD_CLOEXEC, 10) };
        unsafe { libc::close(*fd) };
        if high < 0 {
            return Err(io::Error::last_os_error());
        }
        out[i] = high;
    }
    Ok((out[0], out[1]))
}

pub fn spawn(
    exe: &Path,
    req: &Request,
    control: RawFd,
    stdin: Stdio,
    stdout: Stdio,
    stderr: Stdio,
) -> io::Result<Spawned> {
    let body = serde_json::to_vec(req).map_err(io::Error::other)?;
    let (req_r, req_w) = high_pipe()?;
    let (st_r, st_w) = high_pipe()?;
    let mut cmd = tokio::process::Command::new(exe);
    cmd.stdin(stdin)
        .stdout(stdout)
        .stderr(stderr)
        .kill_on_drop(true);
    // The control socket may sit at a low number; lift it above 5 first so the dup2s below
    // cannot overwrite it before it is moved.
    // SAFETY: duplicates a descriptor we own; closed below once the child has its copy.
    let ctl = unsafe { libc::fcntl(control, libc::F_DUPFD_CLOEXEC, 10) };
    if ctl < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: only dup2 runs between fork and exec, which is async-signal-safe; dup2 clears
    // close-on-exec on the new descriptor, so exactly fds 3, 4 and 5 reach the helper.
    unsafe {
        cmd.pre_exec(move || {
            if libc::dup2(req_r, 3) < 0 || libc::dup2(st_w, 4) < 0 || libc::dup2(ctl, 5) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let spawned = cmd.spawn();
    // SAFETY: our copies of the child's ends; the child has its own after fork.
    unsafe {
        libc::close(req_r);
        libc::close(st_w);
        libc::close(ctl);
    }
    let child = match spawned {
        Ok(c) => c,
        Err(e) => {
            unsafe {
                libc::close(req_w);
                libc::close(st_r);
            }
            return Err(e);
        }
    };
    // SAFETY: we own req_w; the request is small, far below the pipe buffer.
    let mut w = unsafe { File::from_raw_fd(req_w) };
    w.write_all(&body)?;
    drop(w);
    // SAFETY: we own st_r.
    let status = unsafe { File::from_raw_fd(st_r) };
    Ok(Spawned { child, status })
}
