//! Linux backends. Everything is gated on `target_os = "linux"` so the workspace still builds
//! on macOS and Windows.

#[cfg(target_os = "linux")]
pub mod contexts;
#[cfg(target_os = "linux")]
pub mod gvisor;
#[cfg(target_os = "linux")]
pub mod ingress;
#[cfg(target_os = "linux")]
pub mod light;
#[cfg(target_os = "linux")]
pub mod probe;
#[cfg(target_os = "linux")]
mod watching;

/// Terminals get a terminal type unless the caller chose one.
#[cfg(target_os = "linux")]
pub(crate) fn tty_env(extra: &[String]) -> Vec<String> {
    let mut env = extra.to_vec();
    if !env.iter().any(|e| e.starts_with("TERM=")) {
        env.push("TERM=xterm-256color".into());
    }
    env
}

/// A command that never started, as the error a caller acts on: refused, missing, or broken.
#[cfg(target_os = "linux")]
pub(crate) fn setup_error(
    program: &str,
    f: basera_policy::wire::SetupFailure,
) -> basera_platform::PlatformError {
    use basera_platform::PlatformError;
    match f.errno {
        1 | 13 => PlatformError::PolicyDenied {
            action: "exec",
            target: program.to_owned(),
        },
        2 => PlatformError::NotFound(format!("{program}: {}", f.message)),
        _ => PlatformError::Driver(format!("{program} did not start: {}", f.message)),
    }
}
