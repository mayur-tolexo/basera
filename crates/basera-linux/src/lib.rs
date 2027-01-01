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

/// Waits for a command to start, so a caller learns "not found" or "refused" from the call.
#[cfg(target_os = "linux")]
pub(crate) async fn started(
    events: &mut tokio::sync::mpsc::UnboundedReceiver<basera_policy::wire::FromInit>,
    program: &str,
) -> Result<(), basera_platform::PlatformError> {
    use basera_platform::PlatformError;
    use basera_policy::wire::FromInit;
    loop {
        match events.recv().await {
            Some(FromInit::Started { .. }) => return Ok(()),
            Some(FromInit::Failed { failure, .. }) => return Err(setup_error(program, failure)),
            Some(FromInit::Output { .. } | FromInit::Reclaimed { .. }) => {}
            Some(FromInit::Exited { code, .. }) => {
                return Err(PlatformError::Driver(format!(
                    "{program} exited with {code} before it started"
                )));
            }
            None => return Err(PlatformError::Driver("the agent's sandbox stopped".into())),
        }
    }
}

/// Follows a started pipe command until it exits: `signals` reach its process group, and
/// their sender going away kills it, so a caller that drops its handle leaves nothing running.
/// `done` is an exit that came before the handle existed.
#[cfg(target_os = "linux")]
pub(crate) fn follow_pipe<S, Fut>(
    mut events: tokio::sync::mpsc::UnboundedReceiver<basera_policy::wire::FromInit>,
    mut signals: tokio::sync::mpsc::Receiver<basera_platform::Signal>,
    signal: S,
    done: Option<basera_platform::ExitStatus>,
) -> tokio::sync::oneshot::Receiver<basera_platform::ExitStatus>
where
    S: Fn(i32) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    use basera_platform::ExitStatus;
    use basera_policy::wire::FromInit;
    let (tx, rx) = tokio::sync::oneshot::channel();
    if let Some(status) = done {
        let _ = tx.send(status);
        return rx;
    }
    tokio::spawn(async move {
        let mut held = true;
        let status = loop {
            tokio::select! {
                ev = events.recv() => match ev {
                    Some(FromInit::Exited { code, signal, .. }) => break ExitStatus { code, signal },
                    Some(_) => {}
                    // The sandbox stopped, and the command with it.
                    None => break ExitStatus::killed(libc::SIGKILL),
                },
                s = signals.recv(), if held => match s {
                    Some(s) => signal(s.number()).await,
                    None => {
                        held = false;
                        signal(libc::SIGKILL).await;
                    }
                },
            }
        };
        let _ = tx.send(status);
    });
    rx
}
