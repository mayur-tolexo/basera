//! Pulls from a registry admitted only by `*` go through this local CONNECT proxy, which lets a
//! connection through only to public addresses. Every connection is checked, including blob
//! redirects to other hosts and a second DNS answer, not just the first lookup.

use base64::Engine as _;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// An address anyone on the internet can reach: not loopback, private, link-local (cloud
/// metadata), shared, reserved or multicast, nor one of those inside an IPv6 form.
pub fn public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => public_v4(v4),
        IpAddr::V6(v6) => public_v6(v6),
    }
}

fn public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_documentation()
        || a == 0
        // Shared address space (carrier NAT), 100.64.0.0/10.
        || (a == 100 && (64..128).contains(&b))
        // IETF protocol assignments, 192.0.0.0/24.
        || (a == 192 && b == 0 && c == 0)
        // Benchmarking, 198.18.0.0/15.
        || (a == 198 && (18..20).contains(&b))
        // Reserved, 240.0.0.0/4.
        || a >= 240)
}

fn public_v6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return public_v4(v4);
    }
    let s = ip.segments();
    let embedded = || Ipv4Addr::new((s[6] >> 8) as u8, s[6] as u8, (s[7] >> 8) as u8, s[7] as u8);
    match s[0] {
        // NAT64 (64:ff9b::/96) reaches the IPv4 address inside it.
        0x64 if s[1] == 0xff9b => public_v4(embedded()),
        // 6to4 (2002::/16) carries an IPv4 address in its next 32 bits.
        0x2002 => public_v4(Ipv4Addr::new(
            (s[1] >> 8) as u8,
            s[1] as u8,
            (s[2] >> 8) as u8,
            s[2] as u8,
        )),
        // Documentation, 2001:db8::/32.
        0x2001 if s[1] == 0xdb8 => false,
        _ => {
            !(ip.is_unspecified()
                || ip.is_loopback()
                || ip.is_multicast()
                // Unique local, fc00::/7.
                || (s[0] & 0xfe00) == 0xfc00
                // Link-local and the old site-local, fe80::/10 and fec0::/10.
                || (s[0] & 0xffc0) == 0xfe80
                || (s[0] & 0xffc0) == 0xfec0
                // IPv4-compatible, ::a.b.c.d.
                || s[..6] == [0; 6])
        }
    }
}

/// Whether every address `host` resolves to is public. An IP literal is checked as is.
pub async fn resolves_public(host: &str, port: u16) -> std::io::Result<bool> {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(public(ip));
    }
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port)).await?.collect();
    Ok(!addrs.is_empty() && addrs.iter().all(|a| public(a.ip())))
}

/// The running proxy: its URL, with the secret only this process knows.
#[derive(Debug, Clone)]
pub struct Guard {
    pub url: String,
}

const USER: &str = "basera";
/// The most a CONNECT request's head may take.
const MAX_HEAD: usize = 8 << 10;
/// How long a request head, or the connection to the registry, may take.
const HANDSHAKE: std::time::Duration = std::time::Duration::from_secs(10);

impl Guard {
    /// Starts the proxy on a loopback port. It runs as long as the process.
    pub async fn start() -> std::io::Result<Guard> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = listener.local_addr()?;
        let secret = hex::encode(secret());
        let expected = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(format!("{USER}:{secret}"))
        );
        tokio::spawn(async move {
            loop {
                let Ok((conn, _)) = listener.accept().await else {
                    // Out of file descriptors, say: back off rather than spin.
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                };
                let expected = expected.clone();
                tokio::spawn(async move {
                    if let Err(e) = tunnel(conn, &expected).await {
                        tracing::debug!(error = %e, "registry connection refused");
                    }
                });
            }
        });
        Ok(Guard {
            url: format!("http://{USER}:{secret}@{addr}"),
        })
    }
}

/// 128 bits only this process knows: std's hasher keys come from the OS's random source.
fn secret() -> [u8; 16] {
    use std::hash::BuildHasher;
    let mut b = [0u8; 16];
    for (i, half) in b.chunks_mut(8).enumerate() {
        let h = std::collections::hash_map::RandomState::new().hash_one(i);
        half.copy_from_slice(&h.to_le_bytes());
    }
    b
}

async fn tunnel(mut conn: TcpStream, expected: &str) -> std::io::Result<()> {
    let mut head = Vec::with_capacity(1024);
    let Ok(end) = tokio::time::timeout(HANDSHAKE, read_head(&mut conn, &mut head)).await else {
        return refuse(&mut conn, "408 Request Timeout").await;
    };
    let Some(end) = end? else {
        return Ok(());
    };
    if end > MAX_HEAD {
        return refuse(&mut conn, "431 Request Header Fields Too Large").await;
    }
    let text = String::from_utf8_lossy(&head[..end]).into_owned();
    let mut lines = text.split("\r\n");
    let mut first = lines.next().unwrap_or_default().split(' ');
    let (Some("CONNECT"), Some(target)) = (first.next(), first.next()) else {
        // Plain-HTTP requests, such as a redirect to http://, are never let through.
        return refuse(&mut conn, "405 Method Not Allowed").await;
    };
    let authorized = lines.any(|l| {
        l.split_once(':').is_some_and(|(k, v)| {
            k.eq_ignore_ascii_case("proxy-authorization") && v.trim() == expected
        })
    });
    if !authorized {
        return refuse(&mut conn, "407 Proxy Authentication Required").await;
    }
    let Some((host, port)) = target
        .rsplit_once(':')
        .and_then(|(h, p)| Some((h, p.parse::<u16>().ok()?)))
    else {
        return refuse(&mut conn, "400 Bad Request").await;
    };
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let addrs: Vec<SocketAddr> = match host.parse::<IpAddr>() {
        Ok(ip) => vec![SocketAddr::new(ip, port)],
        Err(_) => match tokio::net::lookup_host((host, port)).await {
            Ok(a) => a.collect(),
            Err(_) => return refuse(&mut conn, "502 Bad Gateway").await,
        },
    };
    // Connect to the very addresses checked, so a second DNS answer can't swap one in.
    if addrs.is_empty() || !addrs.iter().all(|a| public(a.ip())) {
        tracing::warn!(
            host,
            "a registry connection to an internal address was refused"
        );
        return refuse(&mut conn, "403 Forbidden").await;
    }
    let Ok(upstream) = tokio::time::timeout(HANDSHAKE, TcpStream::connect(&addrs[..])).await else {
        return refuse(&mut conn, "504 Gateway Timeout").await;
    };
    let mut upstream = upstream?;
    conn.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        .await?;
    upstream.write_all(&head[end..]).await?;
    tokio::io::copy_bidirectional(&mut conn, &mut upstream).await?;
    Ok(())
}

/// Reads up to the end of the request head; its length, `MAX_HEAD + 1` if it is longer, or
/// `None` if the client left.
async fn read_head(conn: &mut TcpStream, head: &mut Vec<u8>) -> std::io::Result<Option<usize>> {
    let mut buf = [0u8; 1024];
    loop {
        let n = conn.read(&mut buf).await?;
        if n == 0 {
            return Ok(None);
        }
        head.extend_from_slice(&buf[..n]);
        if let Some(i) = head.windows(4).position(|w| w == b"\r\n\r\n") {
            return Ok(Some(i + 4));
        }
        if head.len() > MAX_HEAD {
            return Ok(Some(MAX_HEAD + 1));
        }
    }
}

async fn refuse(conn: &mut TcpStream, status: &str) -> std::io::Result<()> {
    conn.write_all(format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n").as_bytes())
        .await
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn only_public_addresses_are_public() {
        for internal in [
            "127.0.0.1",
            "10.1.2.3",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "0.0.0.0",
            "0.1.2.3",
            "192.0.0.170",
            "198.18.0.1",
            "224.0.0.1",
            "255.255.255.255",
            "240.0.0.1",
            "::1",
            "::",
            "fd00::1",
            "fe80::1",
            "fec0::1",
            "ff02::1",
            "::ffff:10.0.0.1",
            "::ffff:169.254.169.254",
            "::10.0.0.1",
            "64:ff9b::a00:1",
            "2002:a00:1::",
            "2001:db8::1",
        ] {
            assert!(!public(internal.parse().unwrap()), "{internal}");
        }
        for open in [
            "1.1.1.1",
            "8.8.8.8",
            "2606:4700::1111",
            "::ffff:1.1.1.1",
            "64:ff9b::101:101",
        ] {
            assert!(public(open.parse().unwrap()), "{open}");
        }
    }

    async fn connect(g: &Guard, target: &str, auth: bool) -> String {
        let (creds, addr) = g.url.trim_start_matches("http://").split_once('@').unwrap();
        let mut c = TcpStream::connect(addr).await.unwrap();
        let header = if auth {
            format!(
                "Proxy-Authorization: Basic {}\r\n",
                base64::engine::general_purpose::STANDARD.encode(creds)
            )
        } else {
            String::new()
        };
        c.write_all(
            format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n{header}\r\n").as_bytes(),
        )
        .await
        .unwrap();
        let mut b = vec![0u8; 256];
        let n = c.read(&mut b).await.unwrap();
        String::from_utf8_lossy(&b[..n])
            .lines()
            .next()
            .unwrap_or_default()
            .to_owned()
    }

    #[tokio::test]
    async fn the_proxy_refuses_internal_targets_strangers_and_plain_http() {
        let g = Guard::start().await.unwrap();
        // A loopback listener stands in for an internal service.
        let inside = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = inside.local_addr().unwrap().to_string();
        assert!(connect(&g, &target, true).await.contains("403"));
        assert!(connect(&g, "localhost:443", true).await.contains("403"));
        assert!(connect(&g, "[::1]:443", true).await.contains("403"));
        assert!(connect(&g, "1.1.1.1:443", false).await.contains("407"));
        let addr = g.url.rsplit_once('@').unwrap().1;
        let mut c = TcpStream::connect(addr).await.unwrap();
        c.write_all(b"GET http://169.254.169.254/ HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        let mut b = vec![0u8; 64];
        let n = c.read(&mut b).await.unwrap();
        assert!(String::from_utf8_lossy(&b[..n]).contains("405"));
    }

    #[tokio::test]
    async fn literal_and_named_hosts_are_checked() {
        assert!(!resolves_public("169.254.169.254", 443).await.unwrap());
        assert!(!resolves_public("localhost", 443).await.unwrap());
        assert!(!resolves_public("[fd00::1]", 443).await.unwrap());
        assert!(resolves_public("1.1.1.1", 443).await.unwrap());
    }
}
