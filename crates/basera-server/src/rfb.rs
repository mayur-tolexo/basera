//! What a live view's client sends over RFB, message by message: which bytes go on to the
//! display's VNC server, and which carry a person's input. The server's side is passed as is.

/// The client half of an RFB connection after the handshake has been read through.
#[derive(Debug)]
pub struct ClientFilter {
    state: State,
    buf: Vec<u8>,
    /// Bytes of a dropped message still to come, discarded as they arrive.
    skip: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// `RFB 003.00x\n`.
    Version,
    /// The security type the client picked (3.7 and later).
    Security {
        v33: bool,
    },
    /// The 16-byte answer to VNC authentication.
    VncAuth,
    /// The shared flag.
    ClientInit,
    Messages,
}

/// What one chunk from the client comes to.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Filtered {
    /// Bytes to pass to the server, in order.
    pub forward: Vec<u8>,
    /// The client sent key or pointer events (forwarded only when `input` was allowed).
    pub input: bool,
}

/// Bytes a client sent that no RFB client sends: the view must close.
#[derive(Debug, PartialEq, Eq)]
pub struct Refused(pub String);

/// The longest message passed on; a dropped one of any size is discarded as it arrives.
const MAX_BUFFERED: usize = 64 << 10;

impl Default for ClientFilter {
    fn default() -> Self {
        Self {
            state: State::Version,
            buf: Vec::new(),
            skip: 0,
        }
    }
}

impl ClientFilter {
    /// Takes the next chunk from the client. Key and pointer events pass only with `input`;
    /// clipboard text and desktop resizes never do.
    pub fn feed(&mut self, data: &[u8], input: bool) -> Result<Filtered, Refused> {
        self.buf.extend_from_slice(data);
        let mut out = Filtered::default();
        loop {
            if self.skip > 0 {
                let n = self.skip.min(self.buf.len());
                self.buf.drain(..n);
                self.skip -= n;
                if self.skip > 0 {
                    return Ok(out);
                }
            }
            let need = match self.state {
                State::Version => 12,
                State::Security { v33: true } => {
                    self.state = State::ClientInit;
                    continue;
                }
                State::Security { v33: false } => 1,
                State::VncAuth => 16,
                State::ClientInit => 1,
                State::Messages => match message_len(&self.buf)? {
                    // Clipboard text and desktop resizes stay with the viewer, whatever their
                    // size.
                    Some(n) if matches!(self.buf[0], 6 | 251) => {
                        self.skip = n;
                        continue;
                    }
                    Some(n) if n > MAX_BUFFERED => {
                        return Err(Refused("a client message too large to relay".into()));
                    }
                    Some(n) => n,
                    None => return Ok(out),
                },
            };
            if self.buf.len() < need {
                return Ok(out);
            }
            let msg: Vec<u8> = self.buf.drain(..need).collect();
            match self.state {
                State::Version => {
                    if !msg.starts_with(b"RFB 003.") || msg[11] != b'\n' {
                        return Err(Refused("not an RFB client".into()));
                    }
                    let v33 = msg[8..11] < b"007"[..];
                    self.state = State::Security { v33 };
                    out.forward.extend_from_slice(&msg);
                }
                State::Security { .. } => {
                    self.state = match msg[0] {
                        1 => State::ClientInit,
                        2 => State::VncAuth,
                        t => return Err(Refused(format!("security type {t}"))),
                    };
                    out.forward.extend_from_slice(&msg);
                }
                State::VncAuth => {
                    self.state = State::ClientInit;
                    out.forward.extend_from_slice(&msg);
                }
                State::ClientInit => {
                    self.state = State::Messages;
                    out.forward.extend_from_slice(&msg);
                }
                State::Messages => match msg[0] {
                    // Key and pointer events, and QEMU's extended key event.
                    4 | 5 | 255 => {
                        out.input = true;
                        if input {
                            out.forward.extend_from_slice(&msg);
                        }
                    }
                    _ => out.forward.extend_from_slice(&msg),
                },
            }
        }
    }
}

/// The length of the client message at the start of `b`, once enough of it is there to say;
/// an unknown type is refused, since nothing after it could be found.
fn message_len(b: &[u8]) -> Result<Option<usize>, Refused> {
    let Some(&t) = b.first() else {
        return Ok(None);
    };
    let at = |i: usize| b.get(i).copied();
    let u16_at = |i: usize| Some(u16::from_be_bytes([at(i)?, at(i + 1)?]) as usize);
    let u32_at = |i: usize| {
        Some(u32::from_be_bytes([
            at(i)?,
            at(i + 1)?,
            at(i + 2)?,
            at(i + 3)?,
        ]))
    };
    Ok(match t {
        0 => Some(20),
        2 => u16_at(2).map(|n| 4 + 4 * n),
        3 => Some(10),
        4 => Some(8),
        5 => Some(6),
        // A negative length is extended clipboard data of its absolute size.
        6 => u32_at(4).map(|n| 8 + (n as i32).unsigned_abs() as usize),
        150 => Some(10),
        248 => at(8).map(|n| 9 + n as usize),
        250 => Some(4),
        251 => at(6).map(|n| 8 + 16 * n as usize),
        255 => match at(1) {
            None => None,
            Some(0) => Some(12),
            Some(s) => return Err(Refused(format!("QEMU message {s}"))),
        },
        t => return Err(Refused(format!("client message type {t}"))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opened() -> ClientFilter {
        let mut f = ClientFilter::default();
        let r = f.feed(b"RFB 003.008\n\x01\x00", true).unwrap();
        assert_eq!(r.forward, b"RFB 003.008\n\x01\x00");
        f
    }

    const KEY: [u8; 8] = [4, 1, 0, 0, 0, 0, 0, 0x61];
    const POINTER: [u8; 6] = [5, 1, 0, 10, 0, 20];
    const UPDATE: [u8; 10] = [3, 1, 0, 0, 0, 0, 4, 0, 3, 0];

    #[test]
    fn the_handshake_passes_and_input_follows_the_holder() {
        let mut f = opened();
        let mut msgs = UPDATE.to_vec();
        msgs.extend(KEY);
        msgs.extend(POINTER);
        let r = f.feed(&msgs, false).unwrap();
        assert!(r.input);
        assert_eq!(r.forward, UPDATE, "view only: input dropped, updates kept");
        let r = f.feed(&KEY, true).unwrap();
        assert_eq!((r.forward.as_slice(), r.input), (KEY.as_slice(), true));
    }

    #[test]
    fn messages_split_across_chunks_are_put_back_together() {
        let mut f = opened();
        let mut enc = vec![2, 0, 0, 2];
        enc.extend([0, 0, 0, 7, 0xff, 0xff, 0xff, 0x21]);
        let mut all = enc.clone();
        all.extend(POINTER);
        let mut forwarded = Vec::new();
        for b in &all {
            forwarded.extend(f.feed(std::slice::from_ref(b), true).unwrap().forward);
        }
        assert_eq!(forwarded, all);
    }

    #[test]
    fn clipboard_and_resizes_never_reach_the_agent() {
        let mut f = opened();
        let mut cut = vec![6, 0, 0, 0, 0, 0, 0, 5];
        cut.extend(b"hello");
        let mut ext = vec![6, 0, 0, 0, 0xff, 0xff, 0xff, 0xfc];
        ext.extend([1, 2, 3, 4]);
        let mut resize = vec![251, 0, 0x04, 0, 0x03, 0, 1, 0];
        resize.extend([0; 16]);
        for m in [cut, ext, resize] {
            let mut with = m.clone();
            with.extend(UPDATE);
            assert_eq!(f.feed(&with, true).unwrap().forward, UPDATE, "{m:?}");
        }
    }

    #[test]
    fn a_huge_clipboard_is_discarded_as_it_arrives() {
        let mut f = opened();
        let n: u32 = 10 << 20;
        let mut head = vec![6, 0, 0, 0];
        head.extend(n.to_be_bytes());
        assert!(f.feed(&head, true).unwrap().forward.is_empty());
        let chunk = vec![b'x'; 1 << 20];
        for _ in 0..10 {
            assert!(f.feed(&chunk, true).unwrap().forward.is_empty());
            assert!(f.buf.len() < MAX_BUFFERED, "never held");
        }
        assert_eq!(f.feed(&UPDATE, true).unwrap().forward, UPDATE);
    }

    #[test]
    fn what_no_client_sends_closes_the_view() {
        assert!(
            ClientFilter::default()
                .feed(b"GET / HTTP/1.1\r\n", true)
                .is_err()
        );
        assert!(opened().feed(&[99, 0, 0], true).is_err());
        assert!(opened().feed(&[255, 1, 0, 0], true).is_err());
        let mut f = ClientFilter::default();
        assert!(
            f.feed(b"RFB 003.008\n\x10", true).is_err(),
            "only none or VNC auth"
        );
    }

    #[test]
    fn an_old_client_sends_no_security_choice() {
        let mut f = ClientFilter::default();
        let r = f.feed(b"RFB 003.003\n\x00", true).unwrap();
        assert_eq!(r.forward, b"RFB 003.003\n\x00");
        assert_eq!(f.feed(&POINTER, true).unwrap().forward, POINTER);
    }
}
