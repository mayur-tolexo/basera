//! Terminals for the Light tier. The daemon opens the pty on the host and hands pid 1 the
//! slave end as the command's stdio; the master stays here, so output, input and resizing never
//! cross the control socket.

use super::control::{Control, Events};
use basera_platform::{PlatformError, PtyHandle, PtyInput, PtySize, Signal};
use basera_policy::wire::FromInit;
use std::ffi::CStr;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::Arc;
use tokio::io::unix::AsyncFd;
use tokio::sync::{mpsc, oneshot};

/// Opens a pty pair: the master (non-blocking, for the relay) and the slave.
pub fn open(size: PtySize) -> io::Result<(OwnedFd, OwnedFd)> {
    // SAFETY: posix_openpt/grantpt/unlockpt/ptsname_r/open on descriptors opened here.
    unsafe {
        let m =
            libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC | libc::O_NONBLOCK);
        if m < 0 {
            return Err(io::Error::last_os_error());
        }
        let master = OwnedFd::from_raw_fd(m);
        if libc::grantpt(m) != 0 || libc::unlockpt(m) != 0 {
            return Err(io::Error::last_os_error());
        }
        let mut name = [0 as libc::c_char; 128];
        if libc::ptsname_r(m, name.as_mut_ptr(), name.len()) != 0 {
            return Err(io::Error::last_os_error());
        }
        let s = libc::open(
            CStr::from_ptr(name.as_ptr()).as_ptr(),
            libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC,
        );
        if s < 0 {
            return Err(io::Error::last_os_error());
        }
        resize(m, size);
        Ok((master, OwnedFd::from_raw_fd(s)))
    }
}

fn resize(fd: i32, size: PtySize) {
    let ws = libc::winsize {
        ws_row: size.rows,
        ws_col: size.cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: TIOCSWINSZ on a pty descriptor with a valid winsize.
    unsafe { libc::ioctl(fd, libc::TIOCSWINSZ, &ws) };
}

fn signal_number(s: Signal) -> i32 {
    match s {
        Signal::Term => libc::SIGTERM,
        Signal::Int => libc::SIGINT,
        Signal::Kill => libc::SIGKILL,
    }
}

/// Waits for pid 1 to start the command, then relays the master. A command that never started
/// is an error, so a caller learns "not found" or "refused" before a terminal opens.
pub async fn start(
    master: OwnedFd,
    control: Arc<Control>,
    id: u64,
    mut events: Events,
    program: &str,
) -> Result<PtyHandle, PlatformError> {
    loop {
        match events.recv().await {
            Some(FromInit::Started { .. }) => break,
            Some(FromInit::Failed { failure, .. }) => {
                return Err(crate::setup_error(program, failure));
            }
            Some(FromInit::Output { .. }) => {}
            Some(FromInit::Exited { code, .. }) => {
                return Err(PlatformError::Driver(format!(
                    "{program} exited with {code} before it started"
                )));
            }
            None => return Err(PlatformError::Driver("the agent's sandbox stopped".into())),
        }
    }
    // SAFETY: the AsyncFd owns the master, so it stays open while registered and closes when
    // the last relay task drops it.
    let master =
        Arc::new(unsafe { AsyncFd::register(master) }.map_err(|e| PlatformError::Io(e.into()))?);
    let (out_tx, output) = mpsc::channel(64);
    let (input, mut in_rx) = mpsc::channel::<PtyInput>(64);
    let (exit_tx, exit) = oneshot::channel();
    let reader = master.clone();
    tokio::spawn(async move {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            let Ok(mut guard) = reader.readable().await else {
                return;
            };
            // SAFETY: reads into our buffer from the master we own.
            let r = guard.try_io(|fd| {
                let n = unsafe { libc::read(fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
                if n < 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(n as usize)
                }
            });
            match r {
                Ok(Ok(0)) => return,
                Ok(Ok(n)) => {
                    if out_tx.send(buf[..n].to_vec()).await.is_err() {
                        return;
                    }
                }
                // EIO: every holder of the slave has gone.
                Ok(Err(_)) => return,
                Err(_would_block) => continue,
            }
        }
    });
    let writer = master.clone();
    let signals = control.clone();
    tokio::spawn(async move {
        while let Some(msg) = in_rx.recv().await {
            match msg {
                PtyInput::Data(mut data) => {
                    while !data.is_empty() {
                        let Ok(mut guard) = writer.writable().await else {
                            return;
                        };
                        // SAFETY: writes our bytes to the master we own.
                        let r = guard.try_io(|fd| {
                            let n = unsafe {
                                libc::write(fd.as_raw_fd(), data.as_ptr().cast(), data.len())
                            };
                            if n < 0 {
                                Err(io::Error::last_os_error())
                            } else {
                                Ok(n as usize)
                            }
                        });
                        match r {
                            Ok(Ok(n)) => {
                                data.drain(..n);
                            }
                            Ok(Err(_)) => return,
                            Err(_would_block) => continue,
                        }
                    }
                }
                PtyInput::Resize(size) => resize(writer.get_ref().as_raw_fd(), size),
                PtyInput::Signal(s) => signals.signal(id, signal_number(s)).await,
            }
        }
        // The client went away: hang the session up, as closing a terminal does.
        signals.signal(id, libc::SIGHUP).await;
    });
    tokio::spawn(async move {
        let code = loop {
            match events.recv().await {
                Some(FromInit::Exited { code, .. }) => break code,
                Some(_) => {}
                None => break 128 + libc::SIGKILL,
            }
        };
        let _ = exit_tx.send(code);
    });
    Ok(PtyHandle {
        output,
        input,
        exit,
    })
}
