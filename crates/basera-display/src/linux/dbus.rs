//! Just enough of a D-Bus client to read an accessibility bus: method calls sent back to back
//! and their replies matched by serial, little-endian only, no signals.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixStream};
use std::time::{Duration, Instant};

/// A reply over this is a program flooding the bus, not an answer.
const MAX_MESSAGE: usize = 8 << 20;

#[derive(Debug, Clone, PartialEq)]
pub enum V {
    U8(u8),
    Bool(bool),
    I16(i16),
    U16(u16),
    I32(i32),
    U32(u32),
    I64(i64),
    U64(u64),
    F64(f64),
    Str(String),
    Variant(Box<V>),
    Array(Vec<V>),
    Struct(Vec<V>),
}

impl V {
    pub fn str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s),
            Self::Variant(v) => v.str(),
            _ => None,
        }
    }

    pub fn u32(&self) -> Option<u32> {
        match self {
            Self::U32(n) => Some(*n),
            _ => None,
        }
    }

    pub fn i32(&self) -> Option<i32> {
        match self {
            Self::I32(n) => Some(*n),
            _ => None,
        }
    }

    pub fn bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn items(&self) -> &[V] {
        match self {
            Self::Array(v) | Self::Struct(v) => v,
            _ => &[],
        }
    }
}

/// An argument of a call: the few types AT-SPI's methods take.
#[derive(Debug, Clone)]
pub enum Arg<'a> {
    Str(&'a str),
    U32(u32),
    I32(i32),
}

/// What a call answered: its values, or the error's name and message.
pub type Answer = Result<Vec<V>, String>;

pub struct Bus {
    sock: UnixStream,
    serial: u32,
    buf: Vec<u8>,
    pending: HashMap<u32, Answer>,
}

fn pad(out: &mut Vec<u8>, align: usize) {
    while !out.len().is_multiple_of(align) {
        out.push(0);
    }
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    pad(out, 4);
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
    out.push(0);
}

fn put_sig(out: &mut Vec<u8>, s: &str) {
    out.push(s.len() as u8);
    out.extend_from_slice(s.as_bytes());
    out.push(0);
}

/// A header field: its code, then a variant of the given signature.
fn put_field(out: &mut Vec<u8>, code: u8, sig: &str, value: &str) {
    pad(out, 8);
    out.push(code);
    put_sig(out, sig);
    match sig {
        "g" => put_sig(out, value),
        _ => put_str(out, value),
    }
}

fn message(
    serial: u32,
    dest: &str,
    path: &str,
    iface: &str,
    member: &str,
    args: &[Arg],
) -> Vec<u8> {
    let mut body = Vec::new();
    let mut sig = String::new();
    for a in args {
        match a {
            Arg::Str(s) => {
                sig.push('s');
                put_str(&mut body, s);
            }
            Arg::U32(n) => {
                sig.push('u');
                pad(&mut body, 4);
                body.extend_from_slice(&n.to_le_bytes());
            }
            Arg::I32(n) => {
                sig.push('i');
                pad(&mut body, 4);
                body.extend_from_slice(&n.to_le_bytes());
            }
        }
    }
    let mut fields = Vec::new();
    put_field(&mut fields, 1, "o", path);
    put_field(&mut fields, 2, "s", iface);
    put_field(&mut fields, 3, "s", member);
    put_field(&mut fields, 6, "s", dest);
    if !sig.is_empty() {
        put_field(&mut fields, 8, "g", &sig);
    }
    let mut out = vec![b'l', 1, 0, 1];
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&serial.to_le_bytes());
    out.extend_from_slice(&(fields.len() as u32).to_le_bytes());
    // Each field is 8-aligned within the message; they start at 16, so within `fields` too.
    out.extend_from_slice(&fields);
    pad(&mut out, 8);
    out.extend_from_slice(&body);
    out
}

/// Reads values of `sig` from `data`, aligned from its start.
struct Reader<'a> {
    data: &'a [u8],
    at: usize,
    depth: u32,
}

impl<'a> Reader<'a> {
    fn align(&mut self, n: usize) -> Result<(), String> {
        let to = self.at.next_multiple_of(n);
        if to > self.data.len() {
            return Err("short message".into());
        }
        self.at = to;
        Ok(())
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self.at.checked_add(n).filter(|e| *e <= self.data.len());
        let end = end.ok_or("short message")?;
        let s = &self.data[self.at..end];
        self.at = end;
        Ok(s)
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N], String> {
        self.align(N)?;
        let s = self.take(N)?;
        let mut b = [0u8; N];
        b.copy_from_slice(s);
        Ok(b)
    }

    fn string(&mut self, len_bytes: usize) -> Result<String, String> {
        let len = if len_bytes == 1 {
            usize::from(self.take(1)?[0])
        } else {
            u32::from_le_bytes(self.fixed::<4>()?) as usize
        };
        let s = self.take(len)?;
        self.take(1)?;
        Ok(String::from_utf8_lossy(s).into_owned())
    }

    /// One complete type at the start of `sig`, and the rest of `sig`.
    fn split(sig: &str) -> Result<(&str, &str), String> {
        let b = sig.as_bytes();
        let end = match b.first() {
            None => return Err("empty signature".into()),
            Some(b'a') => 1 + Self::split(&sig[1..])?.0.len(),
            Some(open @ (b'(' | b'{')) => {
                let close = if *open == b'(' { b')' } else { b'}' };
                let mut i = 1;
                while b.get(i) != Some(&close) {
                    if i >= b.len() {
                        return Err(format!("bad signature {sig}"));
                    }
                    i += Self::split(&sig[i..])?.0.len();
                }
                i + 1
            }
            Some(_) => 1,
        };
        Ok((&sig[..end], &sig[end..]))
    }

    fn all(&mut self, mut sig: &str) -> Result<Vec<V>, String> {
        let mut out = Vec::new();
        while !sig.is_empty() {
            let (one, rest) = Self::split(sig)?;
            out.push(self.value(one)?);
            sig = rest;
        }
        Ok(out)
    }

    fn value(&mut self, sig: &str) -> Result<V, String> {
        self.depth += 1;
        if self.depth > 64 {
            return Err("nested too deep".into());
        }
        let v = match sig.as_bytes()[0] {
            b'y' => V::U8(self.take(1)?[0]),
            b'b' => V::Bool(u32::from_le_bytes(self.fixed::<4>()?) != 0),
            b'n' => V::I16(i16::from_le_bytes(self.fixed::<2>()?)),
            b'q' => V::U16(u16::from_le_bytes(self.fixed::<2>()?)),
            b'i' => V::I32(i32::from_le_bytes(self.fixed::<4>()?)),
            b'u' | b'h' => V::U32(u32::from_le_bytes(self.fixed::<4>()?)),
            b'x' => V::I64(i64::from_le_bytes(self.fixed::<8>()?)),
            b't' => V::U64(u64::from_le_bytes(self.fixed::<8>()?)),
            b'd' => V::F64(f64::from_le_bytes(self.fixed::<8>()?)),
            b's' | b'o' => V::Str(self.string(4)?),
            b'g' => V::Str(self.string(1)?),
            b'v' => {
                let inner = self.string(1)?;
                let (one, rest) = Self::split(&inner)?;
                if !rest.is_empty() {
                    return Err("a variant of more than one type".into());
                }
                V::Variant(Box::new(self.value(one)?))
            }
            b'a' => {
                let len = u32::from_le_bytes(self.fixed::<4>()?) as usize;
                let elem = &sig[1..];
                let first = elem.as_bytes()[0];
                self.align(match first {
                    b'(' | b'{' | b'x' | b't' | b'd' => 8,
                    b'n' | b'q' => 2,
                    b'y' | b'g' | b'v' => 1,
                    _ => 4,
                })?;
                let end = self.at.checked_add(len).filter(|e| *e <= self.data.len());
                let end = end.ok_or("short array")?;
                let mut items = Vec::new();
                while self.at < end {
                    items.push(self.value(elem)?);
                }
                V::Array(items)
            }
            b'(' | b'{' => {
                self.align(8)?;
                V::Struct(self.all(&sig[1..sig.len() - 1])?)
            }
            other => return Err(format!("unknown type {}", other as char)),
        };
        self.depth -= 1;
        Ok(v)
    }
}

/// A parsed message: what it answers, if it is a reply, and its body.
struct Message {
    kind: u8,
    reply_to: Option<u32>,
    body: Answer,
}

fn parse(m: &[u8]) -> Result<Message, String> {
    if m.len() < 16 {
        return Err("short message".into());
    }
    if m[0] != b'l' {
        return Err("a big-endian message".into());
    }
    let kind = m[1];
    let body_len = u32::from_le_bytes([m[4], m[5], m[6], m[7]]) as usize;
    let mut r = Reader {
        data: m,
        at: 12,
        depth: 0,
    };
    let fields = r.value("a(yv)")?;
    r.align(8)?;
    let body_at = r.at;
    let (mut reply_to, mut error, mut sig) = (None, None, String::new());
    for f in fields.items() {
        let [V::U8(code), v] = f.items() else {
            continue;
        };
        let V::Variant(v) = v else { continue };
        match (code, v.as_ref()) {
            (4, V::Str(s)) => error = Some(s.clone()),
            (5, V::U32(n)) => reply_to = Some(*n),
            (8, V::Str(s)) => sig = s.clone(),
            _ => {}
        }
    }
    let body = m
        .get(body_at..body_at.saturating_add(body_len))
        .ok_or("short message")?;
    let mut b = Reader {
        data: body,
        at: 0,
        depth: 0,
    };
    let values = b.all(&sig);
    let body = match &error {
        Some(name) => {
            let msg = values
                .ok()
                .and_then(|v| v.first().and_then(|v| v.str().map(str::to_owned)));
            Err(match msg {
                Some(m) => format!("{name}: {m}"),
                None => name.clone(),
            })
        }
        None => values,
    };
    Ok(Message {
        kind,
        reply_to,
        body,
    })
}

/// The total length of the message at the start of `buf`, once its fixed header is in.
fn message_len(buf: &[u8]) -> Option<usize> {
    if buf.len() < 16 {
        return None;
    }
    let body = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;
    let fields = u32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]) as usize;
    Some((16 + fields).next_multiple_of(8) + body)
}

impl Bus {
    /// Connects to `unix:abstract=<name>` and says hello.
    pub fn connect(abstract_name: &str, timeout: Duration) -> Result<Self, String> {
        let addr =
            SocketAddr::from_abstract_name(abstract_name.as_bytes()).map_err(|e| e.to_string())?;
        let sock = UnixStream::connect_addr(&addr).map_err(|e| format!("connect: {e}"))?;
        sock.set_read_timeout(Some(timeout))
            .map_err(|e| e.to_string())?;
        // A bus that stops reading would otherwise hold the controller past every deadline.
        sock.set_write_timeout(Some(timeout))
            .map_err(|e| e.to_string())?;
        let mut bus = Self {
            sock,
            serial: 0,
            buf: Vec::new(),
            pending: HashMap::new(),
        };
        bus.auth()?;
        let deadline = Instant::now() + timeout;
        let s = bus.send(
            "org.freedesktop.DBus",
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
            "Hello",
            &[],
        )?;
        bus.wait(&[s], deadline)?;
        Ok(bus)
    }

    fn line(&mut self) -> Result<String, String> {
        let mut out = Vec::new();
        let mut b = [0u8; 1];
        while !out.ends_with(b"\r\n") {
            if out.len() > 512 {
                return Err("auth line too long".into());
            }
            self.sock
                .read_exact(&mut b)
                .map_err(|e| format!("auth: {e}"))?;
            out.push(b[0]);
        }
        Ok(String::from_utf8_lossy(&out).trim().to_owned())
    }

    fn auth(&mut self) -> Result<(), String> {
        // SAFETY: getuid has no preconditions.
        let uid = unsafe { libc::getuid() }.to_string();
        let hex: String = uid.bytes().map(|b| format!("{b:02x}")).collect();
        let w = |s: &mut UnixStream, l: &str| s.write_all(l.as_bytes()).map_err(|e| e.to_string());
        w(&mut self.sock, &format!("\0AUTH EXTERNAL {hex}\r\n"))?;
        if !self.line()?.starts_with("OK ") {
            // The uid in a user namespace may not be the one the bus sees.
            w(&mut self.sock, "AUTH ANONYMOUS\r\n")?;
            let l = self.line()?;
            if !l.starts_with("OK ") {
                return Err(format!("the bus refused us: {l}"));
            }
        }
        w(&mut self.sock, "BEGIN\r\n")
    }

    /// Sends a call without waiting; its answer comes from [`wait`](Self::wait) by serial.
    pub fn send(
        &mut self,
        dest: &str,
        path: &str,
        iface: &str,
        member: &str,
        args: &[Arg],
    ) -> Result<u32, String> {
        self.serial = self.serial.wrapping_add(1).max(1);
        let m = message(self.serial, dest, path, iface, member, args);
        self.sock.write_all(&m).map_err(|e| format!("send: {e}"))?;
        Ok(self.serial)
    }

    /// The answers to `serials`, read until each is in or `deadline` passes.
    pub fn wait(&mut self, serials: &[u32], deadline: Instant) -> Result<Vec<Answer>, String> {
        while serials.iter().any(|s| !self.pending.contains_key(s)) {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err("the accessibility bus didn't answer in time".into());
            }
            self.sock
                .set_read_timeout(Some(left))
                .map_err(|e| e.to_string())?;
            self.read_one()?;
        }
        Ok(serials
            .iter()
            .map(|s| self.pending.remove(s).unwrap_or_else(|| Err("lost".into())))
            .collect())
    }

    fn read_one(&mut self) -> Result<(), String> {
        loop {
            if let Some(len) = message_len(&self.buf) {
                if len > MAX_MESSAGE {
                    return Err("a message over 8 MiB".into());
                }
                if self.buf.len() >= len {
                    let rest = self.buf.split_off(len);
                    let m = std::mem::replace(&mut self.buf, rest);
                    let msg = parse(&m)?;
                    // Method returns (2) and errors (3) only; signals and calls to us are dropped.
                    if matches!(msg.kind, 2 | 3)
                        && let Some(s) = msg.reply_to
                    {
                        self.pending.insert(s, msg.body);
                    }
                    return Ok(());
                }
            }
            let mut chunk = [0u8; 64 << 10];
            let n = self.sock.read(&mut chunk).map_err(|e| match e.kind() {
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => {
                    "the accessibility bus didn't answer in time".to_owned()
                }
                _ => format!("read: {e}"),
            })?;
            if n == 0 {
                return Err("the accessibility bus closed".into());
            }
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn a_call_is_a_well_formed_message() {
        let m = message(
            7,
            ":1.5",
            "/org/a11y/atspi/accessible/root",
            "org.a11y.atspi.Component",
            "GetExtents",
            &[Arg::U32(0)],
        );
        assert_eq!(message_len(&m), Some(m.len()));
        let p = parse(&m).unwrap();
        assert_eq!(p.kind, 1);
        assert_eq!(p.body, Ok(vec![V::U32(0)]));
    }

    #[test]
    fn replies_of_nested_types_parse() {
        // a(so) with two entries, then (iiii): what GetChildren and GetExtents answer.
        let mut body = Vec::new();
        let mut arr = Vec::new();
        for (n, p) in [(":1.1", "/a"), (":1.22", "/org/x")] {
            pad(&mut arr, 8);
            // The array's data starts 8-aligned relative to the body: 4 bytes of length, then 4 of pad.
            put_str(&mut arr, n);
            put_str(&mut arr, p);
        }
        body.extend_from_slice(&(arr.len() as u32).to_le_bytes());
        body.extend_from_slice(&[0; 4]);
        body.extend_from_slice(&arr);
        let mut r = Reader {
            data: &body,
            at: 0,
            depth: 0,
        };
        let v = r.all("a(so)").unwrap();
        assert_eq!(
            v[0].items()[1].items(),
            &[V::Str(":1.22".into()), V::Str("/org/x".into())]
        );
        let mut ext = Vec::new();
        for n in [10i32, -2, 30, 40] {
            ext.extend_from_slice(&n.to_le_bytes());
        }
        let mut r = Reader {
            data: &ext,
            at: 0,
            depth: 0,
        };
        assert_eq!(
            r.all("(iiii)").unwrap(),
            vec![V::Struct(vec![
                V::I32(10),
                V::I32(-2),
                V::I32(30),
                V::I32(40)
            ])]
        );
    }

    #[test]
    fn signatures_split_into_whole_types() {
        assert_eq!(Reader::split("a(so)u").unwrap(), ("a(so)", "u"));
        assert_eq!(Reader::split("a{sv}").unwrap(), ("a{sv}", ""));
        assert_eq!(Reader::split("(i(ss))b").unwrap(), ("(i(ss))", "b"));
        assert!(Reader::split("(ii").is_err());
    }

    #[test]
    fn garbage_is_an_error_not_a_panic() {
        let huge = b"l\x02\x00\x01\xff\xff\xff\xff\x01\x00\x00\x00\xff\xff\xff\x00";
        for m in [
            &huge[..],
            b"B",
            b"l\x02\x00\x01\x00\x00\x00\x00\x01\x00\x00\x00\x04\x00\x00\x00",
        ] {
            assert!(parse(m).is_err(), "{m:?}");
        }
    }
}
