#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]
//! Alone in its test binary: the init reaps every child of this process.

#[test]
fn init_reaps_orphans_and_exits_with_the_daemons_code() {
    // SAFETY: makes this process adopt its descendants' orphans, as pid 1 does.
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0
    );
    // The "daemon" leaves twenty orphans that exit before it does; supervise() reaps it.
    #[allow(clippy::zombie_processes)]
    let daemon = std::process::Command::new("sh")
        .args([
            "-c",
            "for i in $(seq 20); do (sh -c 'exit 0' &); done; sleep 0.5; exit 3",
        ])
        .spawn()
        .unwrap();
    let code = baserad::init::supervise(daemon.id() as libc::pid_t);
    assert_eq!(code, 3);
    // Nothing is left to reap: every orphan was.
    let mut st = 0;
    // SAFETY: a non-blocking wait with a valid status pointer.
    let left = unsafe { libc::waitpid(-1, &mut st, libc::WNOHANG) };
    assert_eq!(left, -1, "a child is left over");
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ECHILD)
    );
}
