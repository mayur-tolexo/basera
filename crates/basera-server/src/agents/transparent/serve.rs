//! An agent's transparent gateway on Linux: the TCP listener its connections are TPROXY'd to,
//! the UDP socket its datagrams are TPROXY'd to, and its resolver.

use super::{Ctx, GATEWAY_V4, dns};
use crate::agents::egress::{Counted, Direction};
use crate::agents::route::Via;
use basera_core::NetProto;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::Interest;
use tokio::net::{TcpListener, TcpStream, UdpSocket};

const IP_TRANSPARENT: libc::c_int = 19;
const IP_RECVORIGDSTADDR: libc::c_int = 20;
const IP_ORIGDSTADDR: libc::c_int = 20;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a connection's first bytes are waited for to name it; servers that speak first
/// (MySQL, SSH) send nothing, so the wait is short.
const PEEK_WAIT: Duration = Duration::from_millis(1000);
const PEEK_BYTES: usize = 4096;
const DNS_TIMEOUT: Duration = Duration::from_secs(3);
/// A UDP flow with nothing either way for this long is forgotten.
const UDP_IDLE: Duration = Duration::from_secs(60);
/// Open UDP flows per agent: each holds a socket, so one agent can't exhaust the chunk's.
const MAX_UDP_FLOWS: usize = 256;
const IP_FREEBIND: libc::c_int = 15;

/// The TCP listener an agent's connections are TPROXY'd to, on the link's chunk-side address
/// (which exists only once the link is made), with its port and the mark its replies carry.
pub fn bind_tcp() -> std::io::Result<(TcpListener, u16, u32)> {
    // SAFETY: plain socket creation; ownership passes to OwnedFd at once.
    let fd = unsafe {
        libc::socket(
            libc::AF_INET,
            libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            0,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    setopt(fd, libc::SOL_IP, IP_TRANSPARENT)?;
    setopt(fd, libc::SOL_IP, IP_FREEBIND)?;
    let sa = sockaddr(SocketAddrV4::new(GATEWAY_V4, 0));
    // SAFETY: `sa` is a sockaddr_in.
    if unsafe {
        libc::bind(
            fd,
            (&sa as *const libc::sockaddr_in).cast(),
            size_of::<libc::sockaddr_in>() as libc::socklen_t,
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error());
    }
    let std = std::net::TcpListener::from(owned);
    let port = std.local_addr()?.port();
    let mark = basera_platform::TransparentNet::mark(port);
    // Every agent has the same address: only the mark routes a reply to the right link. The
    // handshake's replies take the listener's.
    set_mark(fd, mark)?;
    // SAFETY: a bound stream socket.
    if unsafe { libc::listen(fd, 128) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok((TcpListener::from_std(std)?, port, mark))
}

fn set_mark(fd: RawFd, mark: u32) -> std::io::Result<()> {
    // SAFETY: an int option on a valid socket.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_MARK,
            (&mark as *const u32).cast(),
            size_of::<u32>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Serves the agent's redirected TCP connections until the listener is dropped.
pub async fn serve_tcp(listener: TcpListener, ctx: Ctx, mark: u32) {
    let mut warn = crate::agents::egress::CapWarning::default();
    loop {
        let conn = match listener.accept().await {
            Ok((c, _)) => c,
            Err(_) => {
                tokio::time::sleep(crate::agents::egress::ACCEPT_RETRY).await;
                continue;
            }
        };
        if set_mark(conn.as_raw_fd(), mark).is_err() {
            continue;
        }
        let Ok(permit) = ctx.connections.clone().try_acquire_owned() else {
            warn.refused("transparent egress");
            let _ = reset(conn);
            continue;
        };
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(e) = tcp(conn, ctx).await {
                tracing::debug!(error = %e, "transparent connection ended");
            }
        });
    }
}

async fn tcp(conn: TcpStream, ctx: Ctx) -> std::io::Result<()> {
    // TPROXY keeps the destination the agent dialled as the connection's local address.
    let dst = conn.local_addr()?;
    // A name the agent resolved decides at once; otherwise its first bytes may name it.
    let known = ctx
        .names
        .names(dst.ip())
        .iter()
        .any(|n| ctx.allowed(NetProto::Tcp, n, dst.port()));
    let claimed = if known { None } else { peek_name(&conn).await };
    let verdict = ctx.decide(NetProto::Tcp, dst, claimed.as_deref()).await;
    let host = verdict
        .as_ref()
        .ok()
        .cloned()
        .or(claimed)
        .unwrap_or_else(|| dst.ip().to_string());
    if verdict.is_err() {
        ctx.record(&host, dst.port(), &verdict).await;
        return reset(conn);
    }
    let via = ctx.routes.pick(&host);
    let upstream = match connect(&ctx, &host, dst, &via).await {
        Ok(s) => s,
        Err(why) => {
            ctx.record_via(&host, dst.port(), &Err(why), via.name())
                .await;
            return reset(conn);
        }
    };
    ctx.record_via(&host, dst.port(), &verdict, via.name())
        .await;
    let mut agent = Counted::new(conn, ctx.traffic.clone(), Direction::Tx);
    let mut remote = Counted::new(upstream, ctx.traffic.clone(), Direction::Rx);
    let _ = tokio::io::copy_bidirectional(&mut agent, &mut remote).await;
    Ok(())
}

/// Out to `dst`, or to `host` through the upstream its route names.
async fn connect(ctx: &Ctx, host: &str, dst: SocketAddr, via: &Via) -> Result<TcpStream, String> {
    match via {
        Via::Direct => match tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(dst)).await {
            Ok(Ok(s)) => Ok(s),
            Ok(Err(e)) => Err(format!("connect failed: {e}")),
            Err(_) => Err("connect timed out".into()),
        },
        Via::Upstream(_, up) => ctx.routes.dial(up, host, dst.port()).await,
        Via::Unknown(name) => Err(format!("no upstream named {name:?}")),
    }
}

/// The SNI or `Host` in a connection's first bytes, without consuming them.
async fn peek_name(conn: &TcpStream) -> Option<String> {
    let mut buf = vec![0u8; PEEK_BYTES];
    let n = tokio::time::timeout(PEEK_WAIT, conn.peek(&mut buf))
        .await
        .ok()?
        .ok()?;
    let head = &buf[..n];
    super::names::tls_sni(head).or_else(|| super::names::http_host(head))
}

/// Closes `conn` with a reset, as a refused connection would end.
fn reset(conn: TcpStream) -> std::io::Result<()> {
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    // SAFETY: a valid socket and a correctly sized option.
    unsafe {
        libc::setsockopt(
            conn.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            (&linger as *const libc::linger).cast(),
            size_of::<libc::linger>() as libc::socklen_t,
        );
    }
    drop(conn);
    Ok(())
}

fn v4(sa: &libc::sockaddr_in) -> SocketAddrV4 {
    SocketAddrV4::new(
        Ipv4Addr::from(u32::from_be(sa.sin_addr.s_addr)),
        u16::from_be(sa.sin_port),
    )
}

fn sockaddr(a: SocketAddrV4) -> libc::sockaddr_in {
    let mut sa: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    sa.sin_family = libc::AF_INET as libc::sa_family_t;
    sa.sin_port = a.port().to_be();
    sa.sin_addr.s_addr = u32::from(*a.ip()).to_be();
    sa
}

fn setopt(fd: RawFd, level: libc::c_int, name: libc::c_int) -> std::io::Result<()> {
    let one: libc::c_int = 1;
    // SAFETY: an int option on a valid socket.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            level,
            name,
            (&one as *const libc::c_int).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// A non-blocking UDP socket that may bind and receive for any address (TPROXY).
fn transparent_udp(bind: SocketAddrV4, recv_orig: bool) -> std::io::Result<OwnedFd> {
    // SAFETY: plain socket creation; ownership passes to OwnedFd at once.
    let fd = unsafe {
        libc::socket(
            libc::AF_INET,
            libc::SOCK_DGRAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            0,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    setopt(fd, libc::SOL_IP, IP_TRANSPARENT)?;
    setopt(fd, libc::SOL_SOCKET, libc::SO_REUSEADDR)?;
    if recv_orig {
        setopt(fd, libc::SOL_IP, IP_RECVORIGDSTADDR)?;
    }
    let sa = sockaddr(bind);
    // SAFETY: `sa` is a sockaddr_in.
    let rc = unsafe {
        libc::bind(
            fd,
            (&sa as *const libc::sockaddr_in).cast(),
            size_of::<libc::sockaddr_in>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(owned)
}

/// The UDP socket an agent's datagrams are TPROXY'd to, on `port`.
pub fn bind_udp(port: u16) -> std::io::Result<UdpSocket> {
    let fd = transparent_udp(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port), true)?;
    UdpSocket::from_std(std::net::UdpSocket::from(fd))
}

/// One datagram: who sent it, where it was going, its bytes.
fn recv_orig(fd: RawFd, buf: &mut [u8]) -> std::io::Result<(SocketAddrV4, SocketAddrV4, usize)> {
    let mut src: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast(),
        iov_len: buf.len(),
    };
    let mut cmsg = [0u8; 128];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_name = (&mut src as *mut libc::sockaddr_in).cast();
    msg.msg_namelen = size_of::<libc::sockaddr_in>() as libc::socklen_t;
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg.as_mut_ptr().cast();
    msg.msg_controllen = cmsg.len() as _;
    // SAFETY: every pointer in `msg` is to a live buffer of the stated size.
    let n = unsafe { libc::recvmsg(fd, &mut msg, 0) };
    if n < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let mut dst = None;
    // SAFETY: walking the control messages the kernel just wrote into `cmsg`.
    unsafe {
        let mut c = libc::CMSG_FIRSTHDR(&msg);
        while !c.is_null() {
            if (*c).cmsg_level == libc::SOL_IP && (*c).cmsg_type == IP_ORIGDSTADDR {
                let sa = libc::CMSG_DATA(c)
                    .cast::<libc::sockaddr_in>()
                    .read_unaligned();
                dst = Some(v4(&sa));
            }
            c = libc::CMSG_NXTHDR(&msg, c);
        }
    }
    let dst = dst.ok_or_else(|| std::io::Error::other("no original destination"))?;
    Ok((v4(&src), dst, n as usize))
}

/// Sends `data` to `to` as if from `from`, so the agent takes it as the reply it expects.
fn send_as(from: SocketAddrV4, to: SocketAddrV4, data: &[u8], mark: u32) -> std::io::Result<()> {
    let fd = transparent_udp(from, false)?;
    set_mark(fd.as_raw_fd(), mark)?;
    let sa = sockaddr(to);
    // SAFETY: `data` and `sa` are valid for the call.
    let rc = unsafe {
        libc::sendto(
            fd.as_raw_fd(),
            data.as_ptr().cast(),
            data.len(),
            0,
            (&sa as *const libc::sockaddr_in).cast(),
            size_of::<libc::sockaddr_in>() as libc::socklen_t,
        )
    };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

struct Flow {
    out: Arc<UdpSocket>,
    used: Arc<Mutex<Instant>>,
}

/// Serves the agent's redirected UDP until the socket is dropped: its DNS at the gateway's
/// address, every other datagram as a flow decided once.
pub async fn serve_udp(sock: UdpSocket, ctx: Ctx, mark: u32) {
    let flows: Arc<Mutex<HashMap<(SocketAddrV4, SocketAddrV4), Flow>>> = Arc::default();
    let mut buf = vec![0u8; 65536];
    let mut sweep = tokio::time::interval(UDP_IDLE);
    loop {
        tokio::select! {
            got = sock.async_io(Interest::READABLE, || recv_orig(sock.as_raw_fd(), &mut buf)) => {
                let Ok((src, dst, n)) = got else { continue };
                let data = buf[..n].to_vec();
                if *dst.ip() == GATEWAY_V4 && dst.port() == 53 {
                    let ctx = ctx.clone();
                    tokio::spawn(async move { resolve(&ctx, src, dst, &data, mark).await });
                } else {
                    datagram(&ctx, &flows, src, dst, data, mark).await;
                }
            }
            _ = sweep.tick() => {
                if let Ok(mut f) = flows.lock() {
                    f.retain(|_, flow| flow.used.lock().is_ok_and(|t| t.elapsed() < UDP_IDLE));
                }
            }
        }
    }
}

async fn datagram(
    ctx: &Ctx,
    flows: &Arc<Mutex<HashMap<(SocketAddrV4, SocketAddrV4), Flow>>>,
    src: SocketAddrV4,
    dst: SocketAddrV4,
    data: Vec<u8>,
    mark: u32,
) {
    let known = flows.lock().ok().and_then(|f| {
        f.get(&(src, dst))
            .map(|fl| (fl.out.clone(), fl.used.clone()))
    });
    let (out, used) = match known {
        Some(k) => k,
        None => {
            if flows.lock().is_ok_and(|f| f.len() >= MAX_UDP_FLOWS) {
                return;
            }
            let verdict = ctx.decide(NetProto::Udp, SocketAddr::V4(dst), None).await;
            let host = verdict
                .as_ref()
                .ok()
                .cloned()
                .unwrap_or_else(|| dst.ip().to_string());
            ctx.record(&host, dst.port(), &verdict).await;
            if verdict.is_err() {
                // As a host refusing it would: a client fails at once instead of waiting.
                super::icmp::unreachable(mark, dst, src, &data);
                return;
            }
            let Ok(out) = UdpSocket::bind("0.0.0.0:0").await else {
                return;
            };
            if out.connect(dst).await.is_err() {
                return;
            }
            let out = Arc::new(out);
            let used = Arc::new(Mutex::new(Instant::now()));
            let (o, u, traffic) = (out.clone(), used.clone(), ctx.traffic.clone());
            tokio::spawn(async move {
                let mut b = vec![0u8; 65536];
                while let Ok(Ok(n)) = tokio::time::timeout(UDP_IDLE, o.recv(&mut b)).await {
                    if let Ok(mut t) = u.lock() {
                        *t = Instant::now();
                    }
                    traffic.add(Direction::Rx, n);
                    let _ = send_as(dst, src, &b[..n], mark);
                }
            });
            if let Ok(mut f) = flows.lock() {
                f.insert(
                    (src, dst),
                    Flow {
                        out: out.clone(),
                        used: used.clone(),
                    },
                );
            }
            (out, used)
        }
    };
    if let Ok(mut t) = used.lock() {
        *t = Instant::now();
    }
    if out.send(&data).await.is_ok() {
        ctx.traffic.add(Direction::Tx, data.len());
    }
}

/// The agent's resolver: names outside its grants don't exist, internal answers are refused,
/// and every answer is remembered so the connection that follows is named by it.
async fn resolve(ctx: &Ctx, src: SocketAddrV4, at: SocketAddrV4, query: &[u8], mark: u32) {
    let answer = match dns::question(query) {
        None => dns::refused(query),
        Some(q) if !ctx.resolvable(&q.name) => {
            ctx.record(
                &q.name,
                53,
                &Err("name outside this agent's allowlist".into()),
            )
            .await;
            dns::nxdomain(query)
        }
        Some(q) => match ask_upstream(ctx.upstream_dns, query).await {
            Some(resp) => {
                let addrs = dns::answers(&resp);
                if addrs
                    .iter()
                    .any(|(ip, _)| crate::agents::egress::internal(*ip))
                {
                    ctx.record(
                        &q.name,
                        53,
                        &Err("name resolves to an internal address".into()),
                    )
                    .await;
                    dns::refused(query)
                } else {
                    for (ip, ttl) in addrs {
                        ctx.names.insert(ip, &q.name, ttl);
                    }
                    Some(resp)
                }
            }
            None => None, // the client retries, as with any lost reply
        },
    };
    if let Some(a) = answer {
        let _ = send_as(at, src, &a, mark);
    }
}

async fn ask_upstream(upstream: SocketAddr, query: &[u8]) -> Option<Vec<u8>> {
    let s = UdpSocket::bind(if upstream.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    })
    .await
    .ok()?;
    s.connect(upstream).await.ok()?;
    s.send(query).await.ok()?;
    let mut b = vec![0u8; 65536];
    let n = tokio::time::timeout(DNS_TIMEOUT, s.recv(&mut b))
        .await
        .ok()?
        .ok()?;
    b.truncate(n);
    // Only the answer to this query: a resolver can't be fed someone else's.
    (b.get(..2) == query.get(..2)).then_some(b)
}

/// The first nameserver in the chunk's resolver configuration.
pub fn upstream_dns() -> SocketAddr {
    std::fs::read_to_string("/etc/resolv.conf")
        .ok()
        .and_then(|c| {
            c.lines().find_map(|l| {
                let ip: IpAddr = l.strip_prefix("nameserver")?.trim().parse().ok()?;
                Some(SocketAddr::new(ip, 53))
            })
        })
        .unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 53)), 53))
}
