//! Egress routes: allowed TCP flows to an agent's routed hosts leave through an upstream
//! HTTP proxy, which is told which agent is calling.

use basera_api::EgressRoute;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_REPLY_HEAD: usize = 16 * 1024;

/// An upstream proxy from the daemon's configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Upstream {
    /// `host:port` of an HTTP proxy that accepts `CONNECT`.
    pub address: String,
    /// Header carrying the agent's name on each `CONNECT`.
    pub agent_header: Option<String>,
    /// Header carrying the agent's tenant on each `CONNECT`.
    pub tenant_header: Option<String>,
}

pub type Upstreams = Arc<HashMap<String, Upstream>>;

/// An agent's routes, replaced when its spec changes.
pub type Table = Arc<RwLock<Vec<EgressRoute>>>;

/// What an agent's gateway routes with.
#[derive(Clone, Default)]
pub struct Routes {
    pub table: Table,
    pub upstreams: Upstreams,
    pub tenant: String,
    /// The agent's current name: a warm slot learns it on claim.
    pub agent: Arc<Mutex<String>>,
}

impl std::fmt::Debug for Routes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Routes")
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

/// Where an allowed flow goes.
#[derive(Debug, PartialEq, Eq)]
pub enum Via {
    Direct,
    Upstream(String, Upstream),
    /// Routed to an upstream this daemon doesn't have: refused, never sent direct.
    Unknown(String),
}

impl Via {
    /// The upstream a route names, if any.
    pub fn name(&self) -> Option<&str> {
        match self {
            Via::Direct => None,
            Via::Upstream(n, _) | Via::Unknown(n) => Some(n),
        }
    }
}

impl Routes {
    pub fn set(&self, routes: Vec<EgressRoute>) {
        if let Ok(mut t) = self.table.write() {
            *t = routes;
        }
    }

    /// The first route naming `host` decides.
    pub fn pick(&self, host: &str) -> Via {
        let Ok(table) = self.table.read() else {
            return Via::Direct;
        };
        let Some(r) = table.iter().find(|r| {
            r.hosts
                .iter()
                .any(|p| basera_policy::route_matches(p, host))
        }) else {
            return Via::Direct;
        };
        match self.upstreams.get(&r.via) {
            Some(u) => Via::Upstream(r.via.clone(), u.clone()),
            None => Via::Unknown(r.via.clone()),
        }
    }

    /// The headers naming the calling agent to `up`, as configured.
    pub fn identity(&self, up: &Upstream) -> Vec<(String, String)> {
        let agent = self.agent.lock().map(|n| n.clone()).unwrap_or_default();
        [
            (&up.agent_header, agent),
            (&up.tenant_header, self.tenant.clone()),
        ]
        .into_iter()
        .filter_map(|(h, v)| h.clone().map(|h| (h, v)))
        .collect()
    }

    /// A tunnel to `host:port` through `up`, ready to carry the agent's bytes.
    pub async fn dial(&self, up: &Upstream, host: &str, port: u16) -> Result<TcpStream, String> {
        let identity = self.identity(up);
        tokio::time::timeout(CONNECT_TIMEOUT, connect(up, host, port, &identity))
            .await
            .unwrap_or_else(|_| Err(format!("upstream {} timed out", up.address)))
    }

    /// A plain connection to `up`, for a request sent in absolute form.
    pub async fn open(&self, up: &Upstream) -> Result<TcpStream, String> {
        tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&up.address))
            .await
            .map_err(|_| format!("upstream {} timed out", up.address))?
            .map_err(|e| format!("upstream {}: {e}", up.address))
    }
}

async fn connect(
    up: &Upstream,
    host: &str,
    port: u16,
    identity: &[(String, String)],
) -> Result<TcpStream, String> {
    let mut s = TcpStream::connect(&up.address)
        .await
        .map_err(|e| format!("upstream {}: {e}", up.address))?;
    let authority = if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    for (h, v) in identity {
        req.push_str(&format!("{h}: {v}\r\n"));
    }
    req.push_str("\r\n");
    s.write_all(req.as_bytes())
        .await
        .map_err(|e| format!("upstream {}: {e}", up.address))?;
    // Byte by byte, so nothing after the reply head is taken from the tunnel.
    let mut head = Vec::with_capacity(256);
    let mut b = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if head.len() > MAX_REPLY_HEAD {
            return Err(format!("upstream {}: reply head too long", up.address));
        }
        match s.read(&mut b).await {
            Ok(1) => head.push(b[0]),
            Ok(_) => return Err(format!("upstream {} closed the tunnel", up.address)),
            Err(e) => return Err(format!("upstream {}: {e}", up.address)),
        }
    }
    let status = String::from_utf8_lossy(&head)
        .split_whitespace()
        .nth(1)
        .map(str::to_owned)
        .unwrap_or_default();
    if !status.starts_with('2') || status.len() != 3 {
        return Err(format!("upstream {} answered {status}", up.address));
    }
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio::net::TcpListener;

    fn routes(table: Vec<(&[&str], &str)>, ups: &[(&str, &str)]) -> Routes {
        let r = Routes {
            upstreams: Arc::new(
                ups.iter()
                    .map(|(n, a)| {
                        (
                            n.to_string(),
                            Upstream {
                                address: a.to_string(),
                                agent_header: Some("x-agent".into()),
                                tenant_header: Some("x-tenant".into()),
                            },
                        )
                    })
                    .collect(),
            ),
            tenant: "t1".into(),
            agent: Arc::new(Mutex::new("slot-1".into())),
            ..Default::default()
        };
        r.set(
            table
                .into_iter()
                .map(|(h, v)| EgressRoute {
                    hosts: h.iter().map(|s| s.to_string()).collect(),
                    via: v.into(),
                })
                .collect(),
        );
        r
    }

    #[test]
    fn the_first_matching_route_decides() {
        let r = routes(
            vec![(&["api.example.com"], "gw"), (&["*.example.com"], "other")],
            &[("gw", "127.0.0.1:1")],
        );
        assert!(matches!(r.pick("api.example.com"), Via::Upstream(n, _) if n == "gw"));
        assert_eq!(r.pick("www.example.com"), Via::Unknown("other".into()));
        assert_eq!(r.pick("example.org"), Via::Direct);
        r.set(vec![]);
        assert_eq!(
            r.pick("api.example.com"),
            Via::Direct,
            "a spec change applies"
        );
    }

    #[test]
    fn a_star_routes_every_name() {
        let r = routes(vec![(&["*"], "gw")], &[("gw", "127.0.0.1:1")]);
        assert!(matches!(r.pick("anything.test"), Via::Upstream(..)));
    }

    /// A one-shot proxy: returns the CONNECT head it got, answers `status`, then echoes.
    async fn proxy(status: &'static str) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let task = tokio::spawn(async move {
            let (s, _) = l.accept().await.unwrap();
            let mut s = BufReader::new(s);
            let mut lines = Vec::new();
            loop {
                let mut line = String::new();
                s.read_line(&mut line).await.unwrap();
                if line == "\r\n" {
                    break;
                }
                lines.push(line.trim_end().to_owned());
            }
            let mut s = s.into_inner();
            s.write_all(format!("HTTP/1.1 {status}\r\n\r\n").as_bytes())
                .await
                .unwrap();
            let mut buf = [0u8; 5];
            if s.read_exact(&mut buf).await.is_ok() {
                s.write_all(&buf).await.unwrap();
            }
            lines
        });
        (addr, task)
    }

    #[tokio::test]
    async fn a_tunnel_names_the_agent_as_it_is_now() {
        let (addr, task) = proxy("200 Connection established").await;
        let r = routes(vec![(&["api.example.com"], "gw")], &[("gw", &addr)]);
        *r.agent.lock().unwrap() = "claimed".into();
        let Via::Upstream(_, up) = r.pick("api.example.com") else {
            panic!()
        };
        let mut s = r.dial(&up, "api.example.com", 443).await.unwrap();
        s.write_all(b"hello").await.unwrap();
        let mut back = [0u8; 5];
        s.read_exact(&mut back).await.unwrap();
        assert_eq!(&back, b"hello", "the tunnel carries the agent's bytes");
        let head = task.await.unwrap();
        assert_eq!(head[0], "CONNECT api.example.com:443 HTTP/1.1");
        assert!(head.contains(&"x-agent: claimed".to_owned()), "{head:?}");
        assert!(head.contains(&"x-tenant: t1".to_owned()), "{head:?}");
    }

    #[tokio::test]
    async fn a_refused_or_missing_upstream_fails_the_flow() {
        let (addr, _task) = proxy("403 Forbidden").await;
        let r = routes(vec![(&["h.test"], "gw")], &[("gw", &addr)]);
        let Via::Upstream(_, up) = r.pick("h.test") else {
            panic!()
        };
        let e = r.dial(&up, "h.test", 443).await.unwrap_err();
        assert!(e.contains("403"), "{e}");

        let dead = Upstream {
            address: "127.0.0.1:1".into(),
            agent_header: None,
            tenant_header: None,
        };
        assert!(r.dial(&dead, "h.test", 443).await.is_err());
    }

    #[tokio::test]
    async fn headers_are_sent_only_when_configured() {
        let (addr, task) = proxy("200 OK").await;
        let r = routes(vec![], &[]);
        let up = Upstream {
            address: addr,
            agent_header: None,
            tenant_header: None,
        };
        drop(r.dial(&up, "2001:db8::1", 443).await.unwrap());
        let head = task.await.unwrap();
        assert_eq!(head[0], "CONNECT [2001:db8::1]:443 HTTP/1.1");
        assert_eq!(head.len(), 2, "{head:?}");
    }
}
