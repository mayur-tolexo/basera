//! The egress gateway: an HTTP proxy per agent, reached from inside the sandbox through a Unix
//! socket bind-mounted into its root. It is the agent's only way out, since the network
//! namespace has no route.
//!
//! - `CONNECT host:port` (HTTPS and anything else tunnelled) and absolute-URI HTTP requests are
//!   checked against the agent's host allowlist before any connection is made.
//! - Destinations that resolve to loopback, link-local (cloud metadata), private or other
//!   internal addresses are refused even when allowlisted, and the gateway connects to the
//!   exact address it checked, so DNS cannot be used to swap in another one.
//! - Each plain-HTTP connection carries one request, so keep-alive cannot reach a second host
//!   unchecked.

use std::net::IpAddr;
#[cfg(unix)]
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(unix)]
use std::time::Duration;
#[cfg(unix)]
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[cfg(unix)]
use tokio::net::{TcpStream, UnixListener, UnixStream};
use tokio::sync::mpsc;

#[cfg(unix)]
const MAX_HEAD: usize = 16 * 1024;
/// Egress connections one agent may hold at once, proxied and transparent together, so a
/// sandbox can't take the shared daemon's file descriptors (each holds two).
pub const MAX_CONNECTIONS: usize = if cfg!(test) { 8 } else { 256 };
/// A request head that hasn't arrived by then never will.
#[cfg(unix)]
const HEAD_WAIT: Duration = if cfg!(test) {
    Duration::from_millis(300)
} else {
    Duration::from_secs(10)
};
/// How long accepting pauses after an error, such as the daemon running out of descriptors.
pub const ACCEPT_RETRY: std::time::Duration = std::time::Duration::from_millis(100);

/// Logs a refusal at the cap at most once a minute, so a flood can't flood the log too.
#[derive(Debug, Default)]
pub struct CapWarning(Option<std::time::Instant>);

impl CapWarning {
    pub fn refused(&mut self, what: &str) {
        let now = std::time::Instant::now();
        if self
            .0
            .is_none_or(|t| now.duration_since(t) >= std::time::Duration::from_secs(60))
        {
            self.0 = Some(now);
            tracing::warn!(
                cap = MAX_CONNECTIONS,
                "{what}: an agent is at its connection cap; new ones are refused"
            );
        }
    }
}
#[cfg(unix)]
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// One allow or deny, for the agent's journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    pub host: String,
    pub port: u16,
    pub allowed: bool,
    pub reason: String,
    /// The upstream a route sent it to.
    pub via: Option<String>,
}

pub type Policy = Arc<dyn Fn(&str, u16) -> bool + Send + Sync>;

/// An agent's network grants, shared with its gateway so a policy change applies to the next
/// connection without a restart.
pub type Grants = Arc<std::sync::RwLock<Option<Vec<basera_policy::PortGrant>>>>;

/// A [`Policy`] that reads `grants` on every connection.
pub fn policy_from(grants: &Grants) -> Policy {
    let grants = grants.clone();
    Arc::new(move |host: &str, port: u16| {
        grants
            .read()
            .is_ok_and(|net| basera_policy::egress_allowed(&net, host, port))
    })
}

/// Bytes an agent sent (`tx`) and received (`rx`) through its gateway, counted as they flow.
#[derive(Debug, Default)]
pub struct Traffic {
    rx: std::sync::atomic::AtomicU64,
    tx: std::sync::atomic::AtomicU64,
}

impl Traffic {
    /// `(rx, tx)` so far.
    pub fn totals(&self) -> (u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (self.rx.load(Relaxed), self.tx.load(Relaxed))
    }

    pub(crate) fn add(&self, d: Direction, n: usize) {
        use std::sync::atomic::Ordering::Relaxed;
        match d {
            Direction::Rx => self.rx.fetch_add(n as u64, Relaxed),
            Direction::Tx => self.tx.fetch_add(n as u64, Relaxed),
        };
    }
}

/// Which way the bytes read from a stream go, from the agent's side.
#[derive(Debug, Clone, Copy)]
pub enum Direction {
    Rx,
    Tx,
}

/// Counts the bytes read from `inner` into a `Traffic`.
pub struct Counted<S> {
    inner: S,
    traffic: Arc<Traffic>,
    dir: Direction,
}

impl<S> std::fmt::Debug for Counted<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Counted").field("dir", &self.dir).finish()
    }
}

impl<S> Counted<S> {
    pub fn new(inner: S, traffic: Arc<Traffic>, dir: Direction) -> Self {
        Self {
            inner,
            traffic,
            dir,
        }
    }
}

impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Counted<S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let r = std::pin::Pin::new(&mut self.inner).poll_read(cx, buf);
        let n = buf.filled().len() - before;
        if n > 0 {
            self.traffic.add(self.dir, n);
        }
        r
    }
}

impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Counted<S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(unix)]
/// Stops the gateway when dropped.
#[derive(Debug)]
pub struct Gateway {
    pub socket: PathBuf,
    pub traffic: Arc<Traffic>,
    /// Shared with the agent's transparent listener, if it has one.
    pub connections: Arc<tokio::sync::Semaphore>,
    task: tokio::task::JoinHandle<()>,
    /// The agent's transparent listeners, if it has them: they stop with the gateway.
    also: Vec<tokio::task::JoinHandle<()>>,
    /// What its transparent resolver answered, kept with its checkpoints.
    pub names: Option<Arc<super::transparent::NameMap>>,
}

#[cfg(unix)]
impl Gateway {
    pub fn keep(&mut self, tasks: Vec<tokio::task::JoinHandle<()>>) {
        self.also.extend(tasks);
    }

    /// Stops the gateway and waits for its tasks to end, so a new one for the same agent
    /// doesn't race what they release on the way out.
    pub async fn stop(mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
        for t in &mut self.also {
            t.abort();
            let _ = t.await;
        }
    }
}

#[cfg(unix)]
impl Drop for Gateway {
    fn drop(&mut self) {
        self.task.abort();
        for t in &self.also {
            t.abort();
        }
        let _ = std::fs::remove_file(&self.socket);
    }
}

/// Addresses an agent must never reach through the gateway, whatever its allowlist says:
/// anything not public, IPv4 carried in an IPv6 form (NAT64, 6to4) included.
pub fn internal(ip: IpAddr) -> bool {
    !basera_image::public_address(ip)
}

#[cfg(unix)]
pub fn start(
    socket: PathBuf,
    policy: Policy,
    decisions: mpsc::Sender<Decision>,
    routes: super::route::Routes,
) -> std::io::Result<Gateway> {
    if let Some(dir) = socket.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let _ = std::fs::remove_file(&socket);
    let listener = UnixListener::bind(&socket)?;
    let traffic = Arc::new(Traffic::default());
    let counts = traffic.clone();
    let connections = Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS));
    let held = connections.clone();
    let task = tokio::spawn(async move {
        let mut warn = CapWarning::default();
        loop {
            let conn = match listener.accept().await {
                Ok((c, _)) => c,
                Err(_) => {
                    tokio::time::sleep(ACCEPT_RETRY).await;
                    continue;
                }
            };
            // Over the cap the connection is closed at once, freeing its descriptor.
            let Ok(permit) = held.clone().try_acquire_owned() else {
                warn.refused("egress");
                continue;
            };
            let (policy, decisions, counts, routes) = (
                policy.clone(),
                decisions.clone(),
                counts.clone(),
                routes.clone(),
            );
            tokio::spawn(async move {
                let _permit = permit;
                if let Err(e) = handle(conn, policy, decisions, counts, routes).await {
                    tracing::debug!(error = %e, "egress connection ended");
                }
            });
        }
    });
    Ok(Gateway {
        socket,
        traffic,
        connections,
        task,
        also: Vec::new(),
        names: None,
    })
}

#[cfg(unix)]
struct Head {
    method: String,
    target: String,
    version: String,
    headers: Vec<(String, String)>,
    rest: Vec<u8>,
}

#[cfg(unix)]
async fn read_head(conn: &mut UnixStream) -> std::io::Result<Option<Head>> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 2048];
    let end = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i;
        }
        if buf.len() > MAX_HEAD {
            return Ok(None);
        }
        let n = conn.read(&mut chunk).await?;
        if n == 0 {
            return Ok(None);
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let text = String::from_utf8_lossy(&buf[..end]).into_owned();
    let mut lines = text.split("\r\n");
    let mut first = lines.next().unwrap_or("").split_whitespace();
    let (Some(method), Some(target), Some(version)) = (first.next(), first.next(), first.next())
    else {
        return Ok(None);
    };
    let headers = lines
        .filter_map(|l| {
            l.split_once(':')
                .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        })
        .collect();
    Ok(Some(Head {
        method: method.to_string(),
        target: target.to_string(),
        version: version.to_string(),
        headers,
        rest: buf[end + 4..].to_vec(),
    }))
}

/// `host:port`, `[v6]:port`, or `host` with a default port.
pub fn split_authority(a: &str, default_port: u16) -> Option<(String, u16)> {
    if let Some(rest) = a.strip_prefix('[') {
        let (h, tail) = rest.split_once(']')?;
        let port = match tail.strip_prefix(':') {
            Some(p) => p.parse().ok()?,
            None => default_port,
        };
        return Some((h.to_string(), port));
    }
    match a.rsplit_once(':') {
        Some((h, p)) => Some((h.to_string(), p.parse().ok()?)),
        None => Some((a.to_string(), default_port)),
    }
}

/// A refusal's status line. Tools show only the reason phrase when a CONNECT fails (pip's
/// "Tunnel connection failed: 403 …", npm's "403 …"), never the body, so it names the cause.
#[cfg(unix)]
const DENIED: &str = "403 Blocked by egress policy";

#[cfg(unix)]
async fn reply(conn: &mut UnixStream, status: &str, msg: &str) -> std::io::Result<()> {
    let body = format!("{msg}\n");
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\nX-Basera-Egress: denied\r\n\r\n{body}",
        body.len()
    );
    conn.write_all(resp.as_bytes()).await
}

/// Why a host can't be reached: its name didn't resolve (the upstream's fault), or it points
/// inward (refused).
#[cfg(unix)]
enum Unresolved {
    Lookup(String),
    Internal(String),
}

/// `host` as an absolute name when it has dots and isn't an address, so the resolver skips
/// the pod's search domains: names inside the cluster are refused anyway.
#[cfg(unix)]
fn absolute(host: &str) -> std::borrow::Cow<'_, str> {
    if host.contains('.') && !host.ends_with('.') && host.parse::<std::net::IpAddr>().is_err() {
        format!("{host}.").into()
    } else {
        host.into()
    }
}

#[cfg(unix)]
/// Resolves and checks every address; returns them all, IPv4 first, to try in order.
async fn resolve(host: &str, port: u16) -> Result<Vec<SocketAddr>, Unresolved> {
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((absolute(host).as_ref(), port))
        .await
        .map_err(|e| Unresolved::Lookup(format!("cannot resolve {host}: {e}")))?
        .collect();
    if addrs.is_empty() {
        return Err(Unresolved::Lookup(format!("{host} has no addresses")));
    }
    // Refuse if any address is internal: a name that also points inward is not trustworthy.
    if let Some(bad) = addrs.iter().find(|a| internal(a.ip())) {
        return Err(Unresolved::Internal(format!(
            "{host} resolves to internal address {}",
            bad.ip()
        )));
    }
    // Many hosts (and Docker networks) have no IPv6 route, where a v6 connect can hang until
    // the timeout; trying v4 first keeps the common case fast.
    let mut addrs = addrs;
    addrs.sort_by_key(|a| a.is_ipv6());
    Ok(addrs)
}

/// Connects to the first address that answers. Only addresses `resolve` checked are tried.
#[cfg(unix)]
async fn connect_any(addrs: &[SocketAddr]) -> Result<TcpStream, (bool, String)> {
    let per_try = CONNECT_TIMEOUT / addrs.len().clamp(1, 3) as u32;
    let mut last = (false, "no addresses".to_string());
    for a in addrs {
        match tokio::time::timeout(per_try, TcpStream::connect(a)).await {
            Ok(Ok(s)) => return Ok(s),
            Ok(Err(e)) => last = (false, format!("{a}: {e}")),
            Err(_) => last = (true, format!("{a}: timed out")),
        }
    }
    Err(last)
}

#[cfg(unix)]
async fn handle(
    mut conn: UnixStream,
    policy: Policy,
    decisions: mpsc::Sender<Decision>,
    traffic: Arc<Traffic>,
    routes: super::route::Routes,
) -> std::io::Result<()> {
    let Ok(head) = tokio::time::timeout(HEAD_WAIT, read_head(&mut conn)).await else {
        return Ok(());
    };
    let Some(head) = head? else {
        return reply(
            &mut conn,
            "400 Bad Request",
            "basera egress: malformed request",
        )
        .await;
    };
    let connect = head.method.eq_ignore_ascii_case("CONNECT");
    let (host, port, path) = if connect {
        match split_authority(&head.target, 443) {
            Some((h, p)) => (h, p, String::new()),
            None => {
                return reply(
                    &mut conn,
                    "400 Bad Request",
                    "basera egress: bad CONNECT target",
                )
                .await;
            }
        }
    } else {
        let Some(rest) = head.target.strip_prefix("http://") else {
            return reply(
                &mut conn,
                "400 Bad Request",
                "basera egress: use an absolute http:// URL or CONNECT",
            )
            .await;
        };
        let (authority, path) = match rest.find('/') {
            Some(i) => (&rest[..i], rest[i..].to_string()),
            None => (rest, "/".to_string()),
        };
        match split_authority(authority, 80) {
            Some((h, p)) => (h, p, path),
            None => return reply(&mut conn, "400 Bad Request", "basera egress: bad URL").await,
        }
    };

    let decide = |allowed: bool, reason: String, via: Option<String>| Decision {
        host: host.clone(),
        port,
        allowed,
        reason,
        via,
    };
    if !policy(&host, port) {
        let _ = decisions
            .send(decide(false, "not in the allowlist".into(), None))
            .await;
        return reply(
            &mut conn,
            DENIED,
            &format!("basera egress: {host}:{port} is not in this agent's allowlist"),
        )
        .await;
    }
    let via = routes.pick(&host);
    let routed = matches!(via, super::route::Via::Upstream(..));
    let via_name = via.name().map(str::to_owned);
    let addrs = match resolve(&host, port).await {
        Ok(a) => a,
        // The upstream resolves a routed host; one that resolves here is still checked.
        Err(Unresolved::Lookup(_)) if routed => Vec::new(),
        Err(e) => {
            let (status, why) = match e {
                Unresolved::Lookup(why) => ("502 Bad Gateway", why),
                Unresolved::Internal(why) => (DENIED, why),
            };
            let _ = decisions
                .send(decide(false, why.clone(), via_name.clone()))
                .await;
            return reply(&mut conn, status, &format!("basera egress: {why}")).await;
        }
    };
    let connected = match &via {
        super::route::Via::Direct => connect_any(&addrs).await,
        super::route::Via::Upstream(_, up) if connect => {
            routes.dial(up, &host, port).await.map_err(|e| (false, e))
        }
        super::route::Via::Upstream(_, up) => routes.open(up).await.map_err(|e| (false, e)),
        super::route::Via::Unknown(name) => Err((false, format!("no upstream named {name:?}"))),
    };
    let mut upstream = match connected {
        Ok(s) => s,
        Err((timed_out, why)) => {
            let _ = decisions
                .send(decide(false, format!("connect failed: {why}"), via_name))
                .await;
            let status = if timed_out {
                "504 Gateway Timeout"
            } else {
                "502 Bad Gateway"
            };
            return reply(
                &mut conn,
                status,
                &format!("basera egress: cannot reach {host}:{port}: {why}"),
            )
            .await;
        }
    };
    let reason = match &via {
        super::route::Via::Upstream(name, _) => format!("connected via {name}"),
        _ => format!("connected to {}", upstream.peer_addr()?.ip()),
    };
    let _ = decisions.send(decide(true, reason, via_name)).await;

    if connect {
        conn.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await?;
        if !head.rest.is_empty() {
            upstream.write_all(&head.rest).await?;
            traffic.add(Direction::Tx, head.rest.len());
        }
    } else {
        // A forward proxy takes the request in absolute form, and names the agent itself.
        let (target, identity) = match &via {
            super::route::Via::Upstream(_, up) => (head.target.as_str(), routes.identity(up)),
            _ => (path.as_str(), Vec::new()),
        };
        let mut out = format!("{} {target} {}\r\n", head.method, head.version);
        for (k, v) in &head.headers {
            let lk = k.to_ascii_lowercase();
            if lk.starts_with("proxy-")
                || lk == "connection"
                || lk == "keep-alive"
                || identity.iter().any(|(h, _)| h.eq_ignore_ascii_case(k))
            {
                continue;
            }
            out.push_str(&format!("{k}: {v}\r\n"));
        }
        for (h, v) in &identity {
            out.push_str(&format!("{h}: {v}\r\n"));
        }
        out.push_str("Connection: close\r\n\r\n");
        upstream.write_all(out.as_bytes()).await?;
        upstream.write_all(&head.rest).await?;
        traffic.add(Direction::Tx, out.len() + head.rest.len());
    }
    let mut agent = Counted::new(conn, traffic.clone(), Direction::Tx);
    let mut remote = Counted::new(upstream, traffic, Direction::Rx);
    let _ = tokio::io::copy_bidirectional(&mut agent, &mut remote).await;
    Ok(())
}

/// Egress needs Unix sockets; elsewhere agents get no network at all.
#[cfg(not(unix))]
#[derive(Debug)]
pub struct Gateway {
    pub socket: PathBuf,
    pub traffic: Arc<Traffic>,
    pub connections: Arc<tokio::sync::Semaphore>,
    pub names: Option<Arc<super::transparent::NameMap>>,
}

#[cfg(not(unix))]
impl Gateway {
    pub fn keep(&mut self, _: Vec<tokio::task::JoinHandle<()>>) {}

    pub async fn stop(self) {}
}

#[cfg(not(unix))]
pub fn start(
    _: PathBuf,
    _: Policy,
    _: mpsc::Sender<Decision>,
    _: super::route::Routes,
) -> std::io::Result<Gateway> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "egress needs Unix sockets",
    ))
}

/// Where the gateway socket for an agent lives on the host.
pub fn socket_path(state_dir: &Path, uid: &str) -> PathBuf {
    state_dir.join("egress").join(format!("{uid}.sock"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use tokio::io::{AsyncBufReadExt, BufReader};

    #[cfg(unix)]
    #[tokio::test]
    async fn traffic_is_counted_while_a_connection_is_open() {
        let traffic = Arc::new(Traffic::default());
        let (agent, gw_side) = tokio::io::duplex(64);
        let (upstream_gw, upstream) = tokio::io::duplex(64);
        let relay = {
            let t = traffic.clone();
            tokio::spawn(async move {
                let mut a = Counted::new(gw_side, t.clone(), Direction::Tx);
                let mut b = Counted::new(upstream_gw, t, Direction::Rx);
                let _ = tokio::io::copy_bidirectional(&mut a, &mut b).await;
            })
        };
        let (mut agent_r, mut agent_w) = tokio::io::split(agent);
        let (mut up_r, mut up_w) = tokio::io::split(upstream);
        agent_w.write_all(b"hello").await.unwrap();
        let mut buf = [0u8; 5];
        up_r.read_exact(&mut buf).await.unwrap();
        up_w.write_all(b"0123456789").await.unwrap();
        let mut buf = [0u8; 10];
        agent_r.read_exact(&mut buf).await.unwrap();
        // Still open: both directions already counted.
        assert_eq!(traffic.totals(), (10, 5));
        drop((agent_r, agent_w, up_r, up_w));
        tokio::time::timeout(Duration::from_secs(5), relay)
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn a_refusal_at_the_cap_is_logged_at_most_once_a_minute() {
        let mut w = CapWarning::default();
        w.refused("egress");
        let first = w.0;
        w.refused("egress");
        assert!(
            first.is_some() && w.0 == first,
            "the second within a minute is quiet"
        );
        w.0 = first.map(|t| t - std::time::Duration::from_secs(61));
        w.refused("egress");
        assert!(w.0 > first, "a minute later it logs again");
    }

    #[test]
    fn internal_addresses() {
        for (ip, bad) in [
            ("127.0.0.1", true),
            ("10.1.2.3", true),
            ("172.16.0.1", true),
            ("192.168.1.1", true),
            ("169.254.169.254", true),
            ("100.64.0.1", true),
            ("0.0.0.0", true),
            ("::1", true),
            ("fd00::1", true),
            ("fe80::1", true),
            ("::ffff:127.0.0.1", true),
            ("::169.254.169.254", true),
            ("64:ff9b::169.254.169.254", true),
            ("64:ff9b::10.0.0.1", true),
            ("2002:a9fe:a9fe::1", true),
            ("fec0::1", true),
            ("198.18.0.1", true),
            ("240.0.0.1", true),
            ("192.0.0.170", true),
            ("64:ff9b::1.1.1.1", false),
            ("2002:101:101::1", false),
            ("1.1.1.1", false),
            ("151.101.0.223", false),
            ("2606:4700::1111", false),
        ] {
            assert_eq!(internal(ip.parse().unwrap()), bad, "{ip}");
        }
    }

    #[test]
    fn authorities() {
        assert_eq!(
            split_authority("pypi.org:443", 80),
            Some(("pypi.org".into(), 443))
        );
        assert_eq!(
            split_authority("pypi.org", 80),
            Some(("pypi.org".into(), 80))
        );
        assert_eq!(
            split_authority("[2606:4700::1111]:443", 80),
            Some(("2606:4700::1111".into(), 443))
        );
        assert_eq!(split_authority("host:notaport", 80), None);
    }

    #[cfg(unix)]
    async fn gateway(policy: Policy) -> (Gateway, mpsc::Receiver<Decision>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let (tx, rx) = mpsc::channel(16);
        let g = start(dir.path().join("e.sock"), policy, tx, Default::default()).unwrap();
        (g, rx, dir)
    }

    #[cfg(unix)]
    async fn ask(socket: &Path, req: &str) -> String {
        let mut c = UnixStream::connect(socket).await.unwrap();
        c.write_all(req.as_bytes()).await.unwrap();
        let mut first = String::new();
        BufReader::new(c).read_line(&mut first).await.unwrap();
        first
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn denies_outside_the_allowlist_and_records_it() {
        let (g, mut rx, _d) = gateway(Arc::new(|h: &str, p| h == "allowed.test" && p == 443)).await;
        let line = ask(
            &g.socket,
            "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com\r\n\r\n",
        )
        .await;
        assert_eq!(line.trim_end(), "HTTP/1.1 403 Blocked by egress policy");
        let d = rx.recv().await.unwrap();
        assert_eq!(
            (d.host.as_str(), d.port, d.allowed),
            ("example.com", 443, false)
        );
        let line = ask(
            &g.socket,
            "GET http://example.com/ HTTP/1.1\r\nHost: example.com\r\n\r\n",
        )
        .await;
        assert!(line.starts_with("HTTP/1.1 403"), "{line}");
    }

    /// Under Kubernetes' ndots:5 a name like registry.npmjs.org is first tried under every
    /// search domain; looked up as absolute it is one query (25-44 ms down to 3 ms measured).
    #[cfg(unix)]
    #[test]
    fn dotted_names_are_looked_up_as_absolute() {
        assert_eq!(absolute("registry.npmjs.org"), "registry.npmjs.org.");
        for same in ["pypi.org.", "localhost", "1.2.3.4", "::1", "fd00::1"] {
            assert_eq!(absolute(same), same);
        }
    }

    /// A name that doesn't resolve (a slow or failing resolver too) is the upstream failing,
    /// not the policy: 502, as a connect failure is, so a client doesn't report a denial.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_allowed_host_that_does_not_resolve_is_a_bad_gateway() {
        let (g, mut rx, _d) = gateway(Arc::new(|_: &str, _| true)).await;
        let line = ask(
            &g.socket,
            "CONNECT no-such-host.invalid:443 HTTP/1.1\r\n\r\n",
        )
        .await;
        assert!(line.starts_with("HTTP/1.1 502"), "{line}");
        let d = rx.recv().await.unwrap();
        assert!(!d.allowed && d.reason.contains("cannot resolve"), "{d:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn refuses_internal_destinations_even_when_allowed() {
        let (g, mut rx, _d) = gateway(Arc::new(|_: &str, _| true)).await;
        for target in [
            "127.0.0.1:22",
            "169.254.169.254:80",
            "localhost:8080",
            "[::1]:22",
        ] {
            let line = ask(&g.socket, &format!("CONNECT {target} HTTP/1.1\r\n\r\n")).await;
            assert!(line.starts_with("HTTP/1.1 403"), "{target}: {line}");
            let d = rx.recv().await.unwrap();
            assert!(
                !d.allowed && d.reason.contains("internal"),
                "{target}: {d:?}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rejects_malformed_requests() {
        let (g, _rx, _d) = gateway(Arc::new(|_: &str, _| true)).await;
        assert!(
            ask(&g.socket, "GET /relative HTTP/1.1\r\n\r\n")
                .await
                .starts_with("HTTP/1.1 400")
        );
        assert!(
            ask(&g.socket, "garbage\r\n\r\n")
                .await
                .starts_with("HTTP/1.1 400")
        );
    }

    #[cfg(unix)]
    async fn closed(mut s: UnixStream, within: Duration) -> bool {
        let mut b = [0u8; 1];
        matches!(
            tokio::time::timeout(within, s.read(&mut b)).await,
            Ok(Ok(0)) | Ok(Err(_))
        )
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_agent_holds_a_bounded_number_of_connections() {
        let (g, _rx, _d) = gateway(Arc::new(|_: &str, _| true)).await;
        let mut held = Vec::new();
        for _ in 0..MAX_CONNECTIONS {
            held.push(UnixStream::connect(&g.socket).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let over = UnixStream::connect(&g.socket).await.unwrap();
        assert!(
            closed(over, Duration::from_millis(200)).await,
            "closed at once"
        );
        drop(held);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            ask(&g.socket, "GET /relative HTTP/1.1\r\n\r\n")
                .await
                .starts_with("HTTP/1.1 400"),
            "room again once they close"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_connection_that_never_sends_a_request_is_let_go() {
        let (g, _rx, _d) = gateway(Arc::new(|_: &str, _| true)).await;
        let mut idle = UnixStream::connect(&g.socket).await.unwrap();
        idle.write_all(b"CONNECT a.test:443 HTTP/1.1\r\n")
            .await
            .unwrap();
        assert!(closed(idle, HEAD_WAIT * 3).await);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stops_when_dropped() {
        let (g, _rx, _d) = gateway(Arc::new(|_: &str, _| true)).await;
        let path = g.socket.clone();
        drop(g);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(UnixStream::connect(&path).await.is_err());
    }

    #[cfg(unix)]
    fn routed(hosts: &[&str], via: &str, address: &str) -> super::super::route::Routes {
        use super::super::route::{Routes, Upstream};
        let r = Routes {
            upstreams: Arc::new(
                [(
                    "gw".to_string(),
                    Upstream {
                        address: address.into(),
                        agent_header: Some("x-agent".into()),
                        tenant_header: None,
                    },
                )]
                .into(),
            ),
            agent: Arc::new(std::sync::Mutex::new("a1".into())),
            ..Default::default()
        };
        r.set(vec![basera_api::EgressRoute {
            hosts: hosts.iter().map(|h| h.to_string()).collect(),
            via: via.into(),
        }]);
        r
    }

    /// Counts the connections an upstream gets, answering each CONNECT with 200.
    #[cfg(unix)]
    async fn upstream() -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let h = hits.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                h.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut buf = [0u8; 1024];
                let _ = s.read(&mut buf).await;
                let _ = s.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await;
            }
        });
        (addr, hits)
    }

    #[cfg(unix)]
    async fn routed_gateway(
        policy: Policy,
        routes: super::super::route::Routes,
    ) -> (Gateway, mpsc::Receiver<Decision>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let (tx, rx) = mpsc::channel(16);
        let g = start(dir.path().join("e.sock"), policy, tx, routes).unwrap();
        (g, rx, dir)
    }

    // An address host skips DNS here; written routes take names only.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_routed_host_goes_through_its_upstream() {
        let (addr, hits) = upstream().await;
        let (g, mut rx, _d) = routed_gateway(
            Arc::new(|_: &str, _| true),
            routed(&["1.1.1.1"], "gw", &addr),
        )
        .await;
        let line = ask(&g.socket, "CONNECT 1.1.1.1:443 HTTP/1.1\r\n\r\n").await;
        assert!(line.starts_with("HTTP/1.1 200"), "{line}");
        let d = rx.recv().await.unwrap();
        assert!(d.allowed && d.reason == "connected via gw", "{d:?}");
        assert_eq!(d.via.as_deref(), Some("gw"));
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_route_never_widens_the_policy_or_reaches_inward() {
        let (addr, hits) = upstream().await;
        let routes = routed(&["*"], "gw", &addr);
        let (g, mut rx, _d) =
            routed_gateway(Arc::new(|h: &str, _| h != "denied.test"), routes).await;
        let line = ask(&g.socket, "CONNECT denied.test:443 HTTP/1.1\r\n\r\n").await;
        assert!(line.starts_with("HTTP/1.1 403"), "{line}");
        let denied = rx.recv().await.unwrap();
        assert!(!denied.allowed && denied.via.is_none(), "{denied:?}");
        let line = ask(&g.socket, "CONNECT localhost:443 HTTP/1.1\r\n\r\n").await;
        assert!(line.starts_with("HTTP/1.1 403"), "{line}");
        assert!(rx.recv().await.unwrap().reason.contains("internal"));
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// The request heads an upstream gets, each answered with 200.
    #[cfg(unix)]
    async fn recording_upstream() -> (String, Arc<std::sync::Mutex<Vec<Vec<String>>>>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let heads = Arc::new(std::sync::Mutex::new(Vec::new()));
        let h = heads.clone();
        tokio::spawn(async move {
            while let Ok((s, _)) = l.accept().await {
                let mut s = BufReader::new(s);
                let mut lines = Vec::new();
                loop {
                    let mut line = String::new();
                    if s.read_line(&mut line).await.unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    lines.push(line.trim_end().to_owned());
                }
                h.lock().unwrap().push(lines);
                let _ = s.get_mut().write_all(b"HTTP/1.1 200 OK\r\n\r\n").await;
            }
        });
        (addr, heads)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_upstream_resolves_a_routed_host_the_daemon_cannot() {
        let (addr, heads) = recording_upstream().await;
        let routes = routed(&["*.invalid"], "gw", &addr);
        let (g, mut rx, _d) = routed_gateway(Arc::new(|_: &str, _| true), routes).await;
        let line = ask(
            &g.socket,
            "CONNECT no-such-host.invalid:443 HTTP/1.1\r\n\r\n",
        )
        .await;
        assert!(line.starts_with("HTTP/1.1 200"), "{line}");
        assert!(rx.recv().await.unwrap().allowed);
        assert_eq!(
            heads.lock().unwrap()[0][0],
            "CONNECT no-such-host.invalid:443 HTTP/1.1"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn plain_http_goes_to_the_upstream_in_absolute_form_and_the_agent_cant_name_itself() {
        let (addr, heads) = recording_upstream().await;
        let routes = routed(&["*.invalid"], "gw", &addr);
        let (g, mut rx, _d) = routed_gateway(Arc::new(|_: &str, _| true), routes).await;
        let line = ask(
            &g.socket,
            "GET http://no-such-host.invalid/x HTTP/1.1\r\nHost: no-such-host.invalid\r\nX-Agent: someone-else\r\n\r\n",
        )
        .await;
        assert!(line.starts_with("HTTP/1.1 200"), "{line}");
        assert!(rx.recv().await.unwrap().allowed);
        let head = heads.lock().unwrap()[0].clone();
        assert_eq!(head[0], "GET http://no-such-host.invalid/x HTTP/1.1");
        let named: Vec<_> = head
            .iter()
            .filter(|l| l.to_ascii_lowercase().starts_with("x-agent:"))
            .collect();
        assert_eq!(named, ["x-agent: a1"], "{head:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_route_to_a_missing_upstream_fails_closed() {
        let (g, mut rx, _d) = routed_gateway(
            Arc::new(|_: &str, _| true),
            routed(&["1.1.1.1"], "nope", "127.0.0.1:1"),
        )
        .await;
        let line = ask(&g.socket, "CONNECT 1.1.1.1:443 HTTP/1.1\r\n\r\n").await;
        assert!(line.starts_with("HTTP/1.1 502"), "{line}");
        let d = rx.recv().await.unwrap();
        assert!(
            !d.allowed && d.reason.contains("no upstream named"),
            "{d:?}"
        );
        assert_eq!(
            d.via.as_deref(),
            Some("nope"),
            "journalled with the name it asked for"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn falls_back_to_the_next_address() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let good = listener.local_addr().unwrap();
        let dead: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let s = connect_any(&[dead, good]).await.unwrap();
        assert_eq!(s.peer_addr().unwrap(), good);
        let (timed_out, why) = connect_any(&[dead]).await.unwrap_err();
        assert!(!timed_out && why.contains("127.0.0.1:1"), "{why}");
    }
}
