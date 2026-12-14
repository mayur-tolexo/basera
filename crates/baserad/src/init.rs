//! A minimal init for a daemon that is pid 1, as when a container's command replaces the
//! image's entrypoint (tini). Every process orphaned in the namespace is handed to pid 1, among
//! them the helpers an agent's sandbox leaves when it stops, and nothing else reaps them: they
//! pile up as zombies until forks fail.

use std::sync::atomic::{AtomicI32, Ordering};

static CHILD: AtomicI32 = AtomicI32::new(0);

extern "C" fn forward(sig: libc::c_int) {
    let pid = CHILD.load(Ordering::SeqCst);
    if pid > 0 {
        // SAFETY: kill is async-signal-safe.
        unsafe {
            libc::kill(pid, sig);
        }
    }
}

/// When this process is pid 1, forks: the child returns and runs the daemon, and this process
/// stays behind as its init, exiting as the child does. Call before any thread starts.
pub fn if_pid1() {
    if std::process::id() != 1 {
        return;
    }
    // SAFETY: no other thread exists yet, so the child may run anything.
    match unsafe { libc::fork() } {
        0 => {}
        // Can't fork: run without an init rather than not at all.
        c if c < 0 => {}
        c => std::process::exit(supervise(c)),
    }
}

/// Reaps every child, orphans included, and passes stop signals on to `child`, until `child`
/// exits. Its exit code, or 128 plus the signal that ended it.
pub fn supervise(child: libc::pid_t) -> i32 {
    CHILD.store(child, Ordering::SeqCst);
    for sig in [
        libc::SIGTERM,
        libc::SIGINT,
        libc::SIGHUP,
        libc::SIGQUIT,
        libc::SIGUSR1,
        libc::SIGUSR2,
    ] {
        // SAFETY: installs a handler that only calls kill.
        unsafe {
            libc::signal(sig, forward as *const () as libc::sighandler_t);
        }
    }
    loop {
        let mut st = 0;
        // SAFETY: waits for any child, with a valid status pointer.
        let pid = unsafe { libc::waitpid(-1, &mut st, 0) };
        if pid == child {
            if libc::WIFEXITED(st) {
                return libc::WEXITSTATUS(st);
            }
            return 128 + libc::WTERMSIG(st);
        }
        if pid < 0 && std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            return 1;
        }
    }
}
