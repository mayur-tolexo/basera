//! ICMP for transparent links: an agent's echo requests are decided like its connections and
//! answered from the real host, and a denied datagram gets a port unreachable, as on a network.

use super::{Ctx, GATEWAY_V4};
use crate::agents::egress::internal;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddrV4};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

const ECHO_REPLY: u8 = 0;
const UNREACHABLE: u8 = 3;
const PORT_UNREACHABLE: u8 = 3;
const ECHO_REQUEST: u8 = 8;
const PENDING_FOR: Duration = Duration::from_secs(10);
/// Echoes awaiting a reply, chunk-wide: an agent can't hold every id.
const MAX_PENDING: usize = 4096;
const MAX_PENDING_PER_LINK: usize = 64;

/// A link's gateway context and reply mark, by the chunk-side interface's name.
type Links = Mutex<HashMap<String, (Ctx, u32)>>;

struct Pending {
    link: String,
    id: u16,
    dst: Ipv4Addr,
    at: Instant,
}

struct Responder {
    links: Links,
    pending: Mutex<HashMap<u16, Pending>>,
    next: Mutex<u16>,
    icmp: OwnedFd,
    // The mark is set and used in two calls, from more than one thread.
    raw: Mutex<OwnedFd>,
}

static RESPONDER: OnceLock<Option<Arc<Responder>>> = OnceLock::new();

fn responder() -> Option<Arc<Responder>> {
    RESPONDER
        .get_or_init(|| match Responder::open() {
            Ok(r) => {
                let r = Arc::new(r);
                let run = r.clone();
                std::thread::Builder::new()
                    .name("basera-icmp".into())
                    .spawn(move || run.serve())
                    .ok()?;
                Some(r)
            }
            Err(e) => {
                tracing::warn!(error = %e, "transparent egress: no ICMP (ping) for agents");
                None
            }
        })
        .clone()
}

/// Serves ICMP for the link named `link` until the returned guard drops.
pub fn register(link: String, ctx: Ctx, mark: u32) -> Option<impl Drop + Send + 'static> {
    let r = responder()?;
    r.links.lock().ok()?.insert(link.clone(), (ctx, mark));
    struct Guard(Arc<Responder>, String);
    impl Drop for Guard {
        fn drop(&mut self) {
            if let Ok(mut l) = self.0.links.lock() {
                l.remove(&self.1);
            }
        }
    }
    Some(Guard(r, link))
}

/// Answers a denied datagram from `to` (the agent) to `from` with a port unreachable.
pub fn unreachable(mark: u32, from: SocketAddrV4, to: SocketAddrV4, payload: &[u8]) {
    let Some(r) = responder() else { return };
    // The original IP header and the first 8 bytes of its datagram, as RFC 792 asks.
    let udp_len = (8 + payload.len()).min(u16::MAX as usize) as u16;
    let mut quoted = ipv4_header(*to.ip(), *from.ip(), 17, udp_len);
    quoted.extend_from_slice(&to.port().to_be_bytes());
    quoted.extend_from_slice(&from.port().to_be_bytes());
    quoted.extend_from_slice(&udp_len.to_be_bytes());
    quoted.extend_from_slice(&[0, 0]);
    let msg = icmp(UNREACHABLE, PORT_UNREACHABLE, [0; 4], &quoted);
    r.send_to_agent(mark, *from.ip(), &msg);
}

impl Responder {
    fn open() -> std::io::Result<Self> {
        let icmp = raw_socket(libc::IPPROTO_ICMP)?;
        let one: libc::c_int = 1;
        // SAFETY: an int option on a valid socket.
        if unsafe {
            libc::setsockopt(
                icmp.as_raw_fd(),
                libc::IPPROTO_IP,
                libc::IP_PKTINFO,
                (&one as *const libc::c_int).cast(),
                size_of::<libc::c_int>() as libc::socklen_t,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error());
        }
        let raw = raw_socket(libc::IPPROTO_RAW)?;
        Ok(Self {
            links: Mutex::default(),
            pending: Mutex::default(),
            next: Mutex::new(1),
            icmp,
            raw: Mutex::new(raw),
        })
    }

    fn serve(&self) {
        let mut buf = vec![0u8; 65536];
        loop {
            let Ok((n, ifindex)) = recv(self.icmp.as_raw_fd(), &mut buf) else {
                // A socket that keeps failing must not spin a core.
                std::thread::sleep(Duration::from_millis(100));
                continue;
            };
            let Some(p) = parse(&buf[..n]) else { continue };
            match p.kind {
                ECHO_REQUEST => self.request(ifindex, &p),
                ECHO_REPLY => self.reply(&p),
                _ => {}
            }
        }
    }

    fn request(&self, ifindex: u32, p: &Packet) {
        let Some(link) = if_name(ifindex) else { return };
        let Some((ctx, mark)) = self.links.lock().ok().and_then(|l| l.get(&link).cloned()) else {
            return;
        };
        let rest = &p.icmp[4..];
        if p.dst == GATEWAY_V4 {
            let msg = icmp(
                ECHO_REPLY,
                0,
                rest[..4].try_into().unwrap_or([0; 4]),
                &rest[4..],
            );
            self.send_to_agent(mark, p.dst, &msg);
            return;
        }
        let verdict = decide(&ctx, p.dst);
        let _ = ctx.decisions.try_send(crate::agents::egress::Decision {
            host: verdict.clone().unwrap_or_else(|_| p.dst.to_string()),
            port: 0,
            allowed: verdict.is_ok(),
            reason: match &verdict {
                Ok(_) => "ping".into(),
                Err(why) => why.clone(),
            },
            via: None,
        });
        if verdict.is_err() {
            return;
        }
        let Some(ours) = self.track(&link, u16::from_be_bytes([rest[0], rest[1]]), p.dst) else {
            return;
        };
        let mut ident = rest[..4].to_vec();
        ident[..2].copy_from_slice(&ours.to_be_bytes());
        let msg = icmp(
            ECHO_REQUEST,
            0,
            ident.try_into().unwrap_or([0; 4]),
            &rest[4..],
        );
        let sa = sockaddr(SocketAddrV4::new(p.dst, 0));
        // SAFETY: `msg` and `sa` are valid for the call.
        unsafe {
            libc::sendto(
                self.icmp.as_raw_fd(),
                msg.as_ptr().cast(),
                msg.len(),
                0,
                (&sa as *const libc::sockaddr_in).cast(),
                size_of::<libc::sockaddr_in>() as libc::socklen_t,
            );
        }
    }

    fn track(&self, link: &str, id: u16, dst: Ipv4Addr) -> Option<u16> {
        let mut pending = self.pending.lock().ok()?;
        pending.retain(|_, p| p.at.elapsed() < PENDING_FOR);
        if pending.len() >= MAX_PENDING
            || pending.values().filter(|p| p.link == link).count() >= MAX_PENDING_PER_LINK
        {
            return None;
        }
        let mut next = self.next.lock().ok()?;
        for _ in 0..u16::MAX {
            let ours = *next;
            *next = next.wrapping_add(1).max(1);
            if let std::collections::hash_map::Entry::Vacant(e) = pending.entry(ours) {
                e.insert(Pending {
                    link: link.to_owned(),
                    id,
                    dst,
                    at: Instant::now(),
                });
                return Some(ours);
            }
        }
        None
    }

    fn reply(&self, p: &Packet) {
        let rest = &p.icmp[4..];
        let ours = u16::from_be_bytes([rest[0], rest[1]]);
        let Some(pending) = self
            .pending
            .lock()
            .ok()
            .and_then(|mut m| m.remove_entry(&ours).map(|(_, v)| v))
        else {
            return;
        };
        if pending.dst != p.src {
            return;
        }
        let Some(mark) = self
            .links
            .lock()
            .ok()
            .and_then(|l| l.get(&pending.link).map(|(_, m)| *m))
        else {
            return;
        };
        let mut ident = rest[..4].to_vec();
        ident[..2].copy_from_slice(&pending.id.to_be_bytes());
        let msg = icmp(
            ECHO_REPLY,
            0,
            ident.try_into().unwrap_or([0; 4]),
            &rest[4..],
        );
        self.send_to_agent(mark, p.src, &msg);
    }

    /// Sends `msg` to the agent as if from `from`, out of the link its mark routes to.
    fn send_to_agent(&self, mark: u32, from: Ipv4Addr, msg: &[u8]) {
        let to = basera_platform::TransparentNet::ADDRESS;
        let mut pkt = ipv4_header(from, to, 1, msg.len() as u16);
        pkt.extend_from_slice(msg);
        let Ok(raw) = self.raw.lock() else { return };
        let fd = raw.as_raw_fd();
        let sa = sockaddr(SocketAddrV4::new(to, 0));
        // SAFETY: an int option, then a send of buffers valid for the call.
        unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_MARK,
                (&mark as *const u32).cast(),
                size_of::<u32>() as libc::socklen_t,
            );
            libc::sendto(
                fd,
                pkt.as_ptr().cast(),
                pkt.len(),
                0,
                (&sa as *const libc::sockaddr_in).cast(),
                size_of::<libc::sockaddr_in>() as libc::socklen_t,
            );
        }
    }
}

/// An echo to `dst` is allowed where some grant reaches the host: by a name the agent resolved
/// to it, or by the address itself. The name it was allowed by, or why not.
pub fn decide(ctx: &Ctx, dst: Ipv4Addr) -> Result<String, String> {
    if internal(IpAddr::V4(dst)) {
        return Err(format!("{dst} is an internal address"));
    }
    let granted = |host: &str| {
        ctx.grants
            .read()
            .is_ok_and(|net| basera_policy::name_granted(&net, host))
    };
    if let Some(name) = ctx
        .names
        .names(IpAddr::V4(dst))
        .into_iter()
        .find(|n| granted(n))
    {
        return Ok(name);
    }
    let literal = dst.to_string();
    if granted(&literal) {
        return Ok(literal);
    }
    Err(format!("{literal} is not in this agent's allowlist"))
}

struct Packet<'a> {
    src: Ipv4Addr,
    dst: Ipv4Addr,
    kind: u8,
    icmp: &'a [u8],
}

fn parse(buf: &[u8]) -> Option<Packet<'_>> {
    let ihl = usize::from(*buf.first()? & 0x0f) * 4;
    if buf.len() < ihl + 8 || buf[9] != 1 {
        return None;
    }
    Some(Packet {
        src: Ipv4Addr::new(buf[12], buf[13], buf[14], buf[15]),
        dst: Ipv4Addr::new(buf[16], buf[17], buf[18], buf[19]),
        kind: buf[ihl],
        icmp: &buf[ihl..],
    })
}

/// An ICMP message: type, code, the 4 bytes after the checksum, then `body`.
fn icmp(kind: u8, code: u8, rest: [u8; 4], body: &[u8]) -> Vec<u8> {
    let mut m = vec![kind, code, 0, 0];
    m.extend_from_slice(&rest);
    m.extend_from_slice(body);
    let sum = checksum(&m);
    m[2..4].copy_from_slice(&sum.to_be_bytes());
    m
}

/// An IPv4 header; the kernel fills in the checksum and length of what a raw socket sends.
fn ipv4_header(src: Ipv4Addr, dst: Ipv4Addr, proto: u8, payload: u16) -> Vec<u8> {
    let total = 20u16.saturating_add(payload);
    let mut h = vec![0x45, 0, 0, 0, 0, 0, 0x40, 0, 64, proto, 0, 0];
    h[2..4].copy_from_slice(&total.to_be_bytes());
    h.extend_from_slice(&src.octets());
    h.extend_from_slice(&dst.octets());
    let sum = checksum(&h);
    h[10..12].copy_from_slice(&sum.to_be_bytes());
    h
}

fn checksum(b: &[u8]) -> u16 {
    let mut sum: u32 = b
        .chunks(2)
        .map(|c| u32::from(u16::from_be_bytes([c[0], *c.get(1).unwrap_or(&0)])))
        .sum();
    while sum >> 16 != 0 {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    !(sum as u16)
}

fn raw_socket(proto: libc::c_int) -> std::io::Result<OwnedFd> {
    // SAFETY: plain socket creation; ownership passes to OwnedFd at once.
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_RAW | libc::SOCK_CLOEXEC, proto) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn sockaddr(a: SocketAddrV4) -> libc::sockaddr_in {
    let mut sa: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    sa.sin_family = libc::AF_INET as libc::sa_family_t;
    sa.sin_port = a.port().to_be();
    sa.sin_addr.s_addr = u32::from(*a.ip()).to_be();
    sa
}

/// One ICMP packet with its IP header, and the interface it came in on.
fn recv(fd: RawFd, buf: &mut [u8]) -> std::io::Result<(usize, u32)> {
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast(),
        iov_len: buf.len(),
    };
    let mut cmsg = [0u8; 128];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg.as_mut_ptr().cast();
    msg.msg_controllen = cmsg.len() as _;
    // SAFETY: every pointer in `msg` is to a live buffer of the stated size.
    let n = unsafe { libc::recvmsg(fd, &mut msg, 0) };
    if n < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let mut ifindex = 0;
    // SAFETY: walking the control messages the kernel just wrote into `cmsg`.
    unsafe {
        let mut c = libc::CMSG_FIRSTHDR(&msg);
        while !c.is_null() {
            if (*c).cmsg_level == libc::IPPROTO_IP && (*c).cmsg_type == libc::IP_PKTINFO {
                let info = libc::CMSG_DATA(c)
                    .cast::<libc::in_pktinfo>()
                    .read_unaligned();
                ifindex = info.ipi_ifindex as u32;
            }
            c = libc::CMSG_NXTHDR(&msg, c);
        }
    }
    Ok((n as usize, ifindex))
}

fn if_name(ifindex: u32) -> Option<String> {
    let mut name = [0 as libc::c_char; libc::IF_NAMESIZE];
    // SAFETY: `name` is IF_NAMESIZE bytes, as if_indextoname requires.
    let p = unsafe { libc::if_indextoname(ifindex, name.as_mut_ptr()) };
    if p.is_null() {
        return None;
    }
    // SAFETY: if_indextoname wrote a NUL-terminated name into `name`.
    let c = unsafe { std::ffi::CStr::from_ptr(name.as_ptr()) };
    Some(c.to_string_lossy().into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_checksummed_message_sums_to_zero() {
        let m = icmp(ECHO_REQUEST, 0, [0x12, 0x34, 0, 1], b"abc");
        assert_eq!(checksum(&m), 0);
        assert_eq!(
            checksum(&ipv4_header(GATEWAY_V4, Ipv4Addr::new(10, 64, 0, 2), 1, 11)),
            0
        );
    }

    #[test]
    fn parses_an_echo() {
        let msg = icmp(ECHO_REQUEST, 0, [0, 7, 0, 1], b"x");
        let mut pkt = ipv4_header(
            Ipv4Addr::new(10, 64, 0, 2),
            Ipv4Addr::new(8, 8, 8, 8),
            1,
            msg.len() as u16,
        );
        pkt.extend_from_slice(&msg);
        let p = parse(&pkt).unwrap();
        assert_eq!(
            (p.src, p.dst, p.kind),
            (
                Ipv4Addr::new(10, 64, 0, 2),
                Ipv4Addr::new(8, 8, 8, 8),
                ECHO_REQUEST
            )
        );
        let mut udp = pkt.clone();
        udp[9] = 17;
        assert!(parse(&udp).is_none());
    }
}
