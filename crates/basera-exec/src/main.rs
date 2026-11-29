//! `basera-exec`: the only code that runs between the daemon and an agent's program.
//!
//! The daemon is multi-threaded, and Landlock and `setns(CLONE_NEWUSER)` act only on a
//! single-threaded caller, so policy is applied here, in a fresh single-threaded process,
//! never in a `pre_exec` closure. The request arrives on fd 3 (never argv, which other users
//! can read in /proc), and setup failures are reported as JSON on fd 4.

#[cfg(target_os = "linux")]
mod linux;

#[cfg(target_os = "linux")]
fn main() {
    linux::main()
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("basera-exec runs on Linux only");
    std::process::exit(125);
}
