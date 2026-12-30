//! Transparent egress (RFC-0017): the host kernel redirects every TCP connection and UDP datagram
//! an agent sends to its gateway, which names it, decides it against the agent's grants, and
//! connects out.

pub mod dns;
pub mod names;

use super::egress::{Decision, Grants, internal};
use basera_core::NetProto;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

pub use names::NameMap;

/// The chunk's side of every agent's link, and the agent's resolver.
pub const GATEWAY_V4: std::net::Ipv4Addr = std::net::Ipv4Addr::new(10, 64, 0, 1);

/// What an agent's transparent gateway decides with.
#[derive(Clone)]
pub struct Ctx {
    pub grants: Grants,
    pub names: Arc<NameMap>,
    pub decisions: tokio::sync::mpsc::Sender<Decision>,
    pub traffic: Arc<super::egress::Traffic>,
    /// The resolver the gateway asks, from the chunk's own configuration.
    pub upstream_dns: SocketAddr,
    pub routes: super::route::Routes,
    /// The agent's egress connection cap, shared with its proxy.
    pub connections: Arc<tokio::sync::Semaphore>,
}

impl std::fmt::Debug for Ctx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ctx")
            .field("upstream_dns", &self.upstream_dns)
            .finish_non_exhaustive()
    }
}

/// An allowed flow: the name it was allowed by (the address when none), or why it wasn't.
pub type Verdict = Result<String, String>;

impl Ctx {
    /// Whether the agent's resolver asks upstream for `name`. An address written as a name is
    /// never asked: a numeric answer stored against it would pass for the address's grant.
    // Its caller, the resolver, is Linux-only.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) fn resolvable(&self, name: &str) -> bool {
        !basera_policy::is_address(name)
            && self
                .grants
                .read()
                .is_ok_and(|net| basera_policy::name_granted(&net, name))
    }

    pub(crate) fn allowed(&self, proto: NetProto, host: &str, port: u16) -> bool {
        self.grants
            .read()
            .is_ok_and(|net| basera_policy::egress_allowed_over(&net, proto, host, port))
    }

    /// Decides a flow to `dst`: a name this agent resolved through its gateway first, then
    /// `claimed` (TLS SNI or HTTP `Host`) if the gateway's own lookup of it returns `dst`, then
    /// the bare address, which an address or network grant covers whatever name led there.
    pub async fn decide(&self, proto: NetProto, dst: SocketAddr, claimed: Option<&str>) -> Verdict {
        let (ip, port) = (dst.ip(), dst.port());
        if internal(ip) {
            return Err(format!("{ip} is an internal address"));
        }
        if let Some(name) = self
            .names
            .names(ip)
            .into_iter()
            .find(|n| self.allowed(proto, n, port))
        {
            return Ok(name);
        }
        let mut mismatch = None;
        if let Some(name) = claimed.filter(|n| self.allowed(proto, n, port)) {
            if resolves_to(name, ip).await {
                return Ok(name.to_owned());
            }
            mismatch = Some(format!("{name} does not resolve to {ip}"));
        }
        let literal = ip.to_string();
        if self.allowed(proto, &literal, port) {
            return Ok(literal);
        }
        Err(mismatch.unwrap_or_else(|| {
            format!(
                "{}:{port} is not in this agent's allowlist",
                claimed.unwrap_or(&literal)
            )
        }))
    }

    pub async fn record(&self, host: &str, port: u16, verdict: &Verdict) {
        self.record_via(host, port, verdict, None).await
    }

    /// [`Ctx::record`] for a flow a route sent to the upstream `via`.
    pub async fn record_via(&self, host: &str, port: u16, verdict: &Verdict, via: Option<&str>) {
        let d = Decision {
            host: host.to_owned(),
            port,
            allowed: verdict.is_ok(),
            reason: match (verdict, via) {
                (Ok(_), Some(v)) => format!("connected via {v}"),
                (Ok(_), None) => "connected".into(),
                (Err(why), _) => why.clone(),
            },
            via: via.map(str::to_owned),
        };
        let _ = self.decisions.send(d).await;
    }
}

/// Whether the gateway's own lookup of `name` returns `ip`.
async fn resolves_to(name: &str, ip: IpAddr) -> bool {
    let absolute = format!("{}.", name.trim_end_matches('.'));
    tokio::net::lookup_host((absolute.as_str(), 0))
        .await
        .is_ok_and(|mut addrs| addrs.any(|a| a.ip() == ip))
}

#[cfg(target_os = "linux")]
pub mod icmp;
#[cfg(target_os = "linux")]
pub mod serve;

/// The ports an agent's transparent listeners took, and their tasks.
pub type Started = (u16, u16, Vec<tokio::task::JoinHandle<()>>);

/// Binds an agent's transparent TCP listener and UDP socket on free ports and serves them.
#[cfg(target_os = "linux")]
pub async fn start(ctx: Ctx, uid: &str) -> std::io::Result<Started> {
    let (tcp, tcp_port, mark) = serve::bind_tcp()?;
    // TPROXY needs a fixed port: take a free one first.
    let udp_port = std::net::UdpSocket::bind("0.0.0.0:0")?.local_addr()?.port();
    let udp = serve::bind_udp(udp_port)?;
    let mut tasks = vec![
        tokio::spawn(serve::serve_tcp(tcp, ctx.clone(), mark)),
        tokio::spawn(serve::serve_udp(udp, ctx.clone(), mark)),
    ];
    let link = basera_platform::TransparentNet::link_name(uid);
    if let Some(guard) = icmp::register(link, ctx, mark) {
        // Held by a task the gateway aborts with the rest.
        tasks.push(tokio::spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        }));
    }
    Ok((tcp_port, udp_port, tasks))
}

#[cfg(not(target_os = "linux"))]
pub async fn start(_: Ctx, _: &str) -> std::io::Result<Started> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "transparent egress needs Linux",
    ))
}

/// The resolver an agent's gateway asks.
pub fn upstream_dns() -> SocketAddr {
    #[cfg(target_os = "linux")]
    return serve::upstream_dns();
    #[cfg(not(target_os = "linux"))]
    SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 0, 53)), 53)
}

#[cfg(test)]
mod tests {
    use super::*;
    use basera_policy::PortGrant;
    use std::time::Duration;

    fn ctx(grants: Vec<PortGrant>) -> Ctx {
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        Ctx {
            grants: Arc::new(std::sync::RwLock::new(Some(grants))),
            names: Arc::default(),
            decisions: tx,
            traffic: Arc::default(),
            upstream_dns: "127.0.0.1:53".parse().unwrap(),
            routes: Default::default(),
            connections: Arc::new(tokio::sync::Semaphore::new(8)),
        }
    }

    fn grant(proto: NetProto, port: u16, host: Option<&str>) -> PortGrant {
        PortGrant {
            proto,
            port,
            host: host.map(Into::into),
        }
    }

    #[tokio::test]
    async fn a_resolved_name_decides_any_protocol() {
        let c = ctx(vec![grant(NetProto::Tcp, 5432, Some("db.example.com"))]);
        let ip: IpAddr = "8.8.4.4".parse().unwrap();
        c.names
            .insert(ip, "db.example.com", Duration::from_secs(30));
        let dst = SocketAddr::new(ip, 5432);
        assert_eq!(
            c.decide(NetProto::Tcp, dst, None).await,
            Ok("db.example.com".into())
        );
        assert!(
            c.decide(NetProto::Udp, dst, None).await.is_err(),
            "a TCP grant is no UDP one"
        );
        assert!(
            c.decide(NetProto::Tcp, SocketAddr::new(ip, 22), None)
                .await
                .is_err(),
            "nor another port"
        );
    }

    #[tokio::test]
    async fn an_internal_address_is_refused_whatever_the_grants() {
        let c = ctx(vec![grant(NetProto::Tcp, basera_policy::ANY_PORT, None)]);
        let ip: IpAddr = "10.1.2.3".parse().unwrap();
        c.names
            .insert(ip, "inside.example.com", Duration::from_secs(30));
        let v = c
            .decide(NetProto::Tcp, SocketAddr::new(ip, 443), None)
            .await;
        assert!(v.unwrap_err().contains("internal"));
        assert!(
            c.decide(NetProto::Tcp, "169.254.169.254:80".parse().unwrap(), None)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_claimed_name_counts_only_if_it_resolves_to_the_address() {
        let c = ctx(vec![grant(NetProto::Tcp, 443, Some("localhost"))]);
        // The agent says it wants an allowed name but dialled an address that name doesn't have.
        let v = c
            .decide(
                NetProto::Tcp,
                "93.184.216.34:443".parse().unwrap(),
                Some("localhost"),
            )
            .await;
        assert!(v.unwrap_err().contains("does not resolve"));
    }

    #[tokio::test]
    async fn a_network_grant_covers_its_addresses_whatever_name_led_there() {
        let c = ctx(vec![
            grant(NetProto::Tcp, 443, Some("8.8.4.0/24")),
            grant(NetProto::Tcp, 443, Some("localhost")),
        ]);
        let ip: IpAddr = "8.8.4.20".parse().unwrap();
        c.names
            .insert(ip, "svc.example.com", Duration::from_secs(30));
        let dst = SocketAddr::new(ip, 443);
        assert_eq!(
            c.decide(NetProto::Tcp, dst, None).await,
            Ok("8.8.4.20".into())
        );
        assert_eq!(
            c.decide(NetProto::Tcp, dst, Some("localhost")).await,
            Ok("8.8.4.20".into()),
            "a claimed name that resolves elsewhere doesn't undo the address's grant"
        );
        let v = c
            .decide(NetProto::Tcp, "9.9.9.9:443".parse().unwrap(), None)
            .await;
        assert!(v.unwrap_err().contains("allowlist"));
        assert!(
            c.decide(NetProto::Tcp, SocketAddr::new(ip, 22), None)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn an_address_written_as_a_name_is_never_resolved() {
        let c = ctx(vec![
            grant(NetProto::Tcp, 443, Some("8.8.4.0/24")),
            grant(NetProto::Tcp, 443, Some("db.example.com")),
        ]);
        for name in ["8.8.4.20", "8.8.4.20.", "8.8.4.0/24", "::ffff:8.8.4.20"] {
            assert!(!c.resolvable(name), "{name}");
        }
        assert!(c.resolvable("db.example.com"));
        assert!(!c.resolvable("other.example.com"));
        assert!(
            c.decide(NetProto::Tcp, "9.9.9.9:443".parse().unwrap(), None)
                .await
                .is_err(),
            "an address outside the network stays denied"
        );
    }

    #[tokio::test]
    async fn a_routed_flow_is_journalled_with_its_upstream() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let c = Ctx {
            decisions: tx,
            ..ctx(vec![])
        };
        c.record_via("api.test", 443, &Ok("api.test".into()), Some("gw"))
            .await;
        let d = rx.recv().await.unwrap();
        assert_eq!(
            (d.reason.as_str(), d.via.as_deref()),
            ("connected via gw", Some("gw"))
        );
        c.record("api.test", 443, &Err("no".into())).await;
        let d = rx.recv().await.unwrap();
        assert!(!d.allowed && d.via.is_none() && d.reason == "no");
    }

    #[tokio::test]
    async fn a_bare_address_needs_a_grant_for_it() {
        let c = ctx(vec![grant(NetProto::Udp, 53, Some("1.1.1.1"))]);
        assert_eq!(
            c.decide(NetProto::Udp, "1.1.1.1:53".parse().unwrap(), None)
                .await,
            Ok("1.1.1.1".into())
        );
        assert!(
            c.decide(NetProto::Udp, "1.0.0.1:53".parse().unwrap(), None)
                .await
                .is_err()
        );
        let any = ctx(vec![grant(NetProto::Tcp, 443, None)]);
        assert!(
            any.decide(NetProto::Tcp, "9.9.9.9:443".parse().unwrap(), None)
                .await
                .is_ok()
        );
    }
}
