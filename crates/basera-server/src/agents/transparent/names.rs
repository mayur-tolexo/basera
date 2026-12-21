//! Naming a transparent connection: what an agent resolved through its gateway, else what its
//! first bytes say (TLS SNI, HTTP `Host`).

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Clients keep answers longer than their TTL (resolver caches, connection pools), so a name is
/// kept at least this long after its lookup.
pub const MIN_KEEP: Duration = Duration::from_secs(600);
/// Bounds the map an agent can grow by resolving names.
pub const MAX_ADDRESSES: usize = 4096;
/// Names one address answers for at once, as a CDN address serves many.
const MAX_NAMES_PER_ADDRESS: usize = 16;

/// The names an agent resolved through its gateway, by the addresses they answered with.
#[derive(Debug, Default)]
pub struct NameMap(Mutex<HashMap<IpAddr, Vec<(String, Instant)>>>);

impl NameMap {
    /// Records that `name` answered with `addr`, kept for `ttl` but no less than [`MIN_KEEP`].
    pub fn insert(&self, addr: IpAddr, name: &str, ttl: Duration) {
        let until = Instant::now() + ttl.max(MIN_KEEP);
        let name = name.trim_end_matches('.').to_ascii_lowercase();
        let Ok(mut m) = self.0.lock() else { return };
        if !m.contains_key(&addr) && m.len() >= MAX_ADDRESSES {
            let now = Instant::now();
            m.retain(|_, names| {
                names.retain(|(_, t)| *t > now);
                !names.is_empty()
            });
            if m.len() >= MAX_ADDRESSES {
                // Still full of live entries: the oldest-expiring address goes.
                if let Some(oldest) = m
                    .iter()
                    .min_by_key(|(_, names)| names.iter().map(|(_, t)| *t).max())
                    .map(|(a, _)| *a)
                {
                    m.remove(&oldest);
                }
            }
        }
        let names = m.entry(addr).or_default();
        if let Some(i) = names.iter().position(|(n, _)| *n == name) {
            names[i].1 = names[i].1.max(until);
        } else if names.len() < MAX_NAMES_PER_ADDRESS {
            names.push((name, until));
        } else if let Some(slot) = names.iter_mut().min_by_key(|(_, t)| *t) {
            *slot = (name, until);
        }
    }

    /// The live entries, with when each expires as Unix seconds, for a checkpoint to carry.
    pub fn save(&self) -> Vec<u8> {
        let (now, wall) = (Instant::now(), unix_now());
        let Ok(m) = self.0.lock() else {
            return Vec::new();
        };
        let entries: Vec<Saved> = m
            .iter()
            .flat_map(|(addr, names)| {
                names
                    .iter()
                    .filter(|(_, t)| *t > now)
                    .map(move |(n, t)| Saved {
                        addr: *addr,
                        name: n.clone(),
                        until: wall + t.duration_since(now).as_secs(),
                    })
            })
            .collect();
        serde_json::to_vec(&entries).unwrap_or_default()
    }

    /// Takes back what [`save`](Self::save) wrote; entries that expired meanwhile stay out.
    pub fn load(&self, saved: &[u8]) {
        let Ok(entries) = serde_json::from_slice::<Vec<Saved>>(saved) else {
            return;
        };
        let wall = unix_now();
        let Ok(mut m) = self.0.lock() else { return };
        let now = Instant::now();
        for e in entries.into_iter().filter(|e| e.until > wall) {
            if !m.contains_key(&e.addr) && m.len() >= MAX_ADDRESSES {
                break;
            }
            let names = m.entry(e.addr).or_default();
            if names.len() < MAX_NAMES_PER_ADDRESS && !names.iter().any(|(n, _)| *n == e.name) {
                names.push((e.name, now + Duration::from_secs(e.until - wall)));
            }
        }
    }

    /// The live names `addr` answered for.
    pub fn names(&self, addr: IpAddr) -> Vec<String> {
        let now = Instant::now();
        self.0
            .lock()
            .ok()
            .and_then(|m| m.get(&addr).cloned())
            .map(|names| {
                names
                    .into_iter()
                    .filter(|(_, t)| *t > now)
                    .map(|(n, _)| n)
                    .collect()
            })
            .unwrap_or_default()
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Saved {
    addr: IpAddr,
    name: String,
    until: u64,
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The server name a TLS ClientHello asks for, if `buf` starts with one.
pub fn tls_sni(buf: &[u8]) -> Option<String> {
    // Record: type 22 (handshake), version, length; handshake: type 1 (ClientHello), length.
    if buf.len() < 9 || buf[0] != 22 || buf[5] != 1 {
        return None;
    }
    let mut p = 9 + 2 + 32; // client version, random
    let sid = *buf.get(p)? as usize;
    p += 1 + sid;
    let suites = u16::from_be_bytes([*buf.get(p)?, *buf.get(p + 1)?]) as usize;
    p += 2 + suites;
    let comp = *buf.get(p)? as usize;
    p += 1 + comp;
    let ext_len = u16::from_be_bytes([*buf.get(p)?, *buf.get(p + 1)?]) as usize;
    p += 2;
    let end = (p + ext_len).min(buf.len());
    while p + 4 <= end {
        let typ = u16::from_be_bytes([buf[p], buf[p + 1]]);
        let len = u16::from_be_bytes([buf[p + 2], buf[p + 3]]) as usize;
        p += 4;
        if typ == 0 {
            // server_name: list length, then entries of type, length, name.
            let mut q = p + 2;
            while q + 3 <= (p + len).min(buf.len()) {
                let kind = buf[q];
                let n = u16::from_be_bytes([buf[q + 1], buf[q + 2]]) as usize;
                let name = buf.get(q + 3..q + 3 + n)?;
                if kind == 0 {
                    return std::str::from_utf8(name)
                        .ok()
                        .map(|s| s.trim_end_matches('.').to_ascii_lowercase());
                }
                q += 3 + n;
            }
            return None;
        }
        p += len;
    }
    None
}

/// The `Host` of an HTTP/1 request, if `buf` starts with one.
pub fn http_host(buf: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(buf.get(..buf.len().min(8192))?).ok()?;
    let first = text.split("\r\n").next()?;
    let method = first.split(' ').next()?;
    if method.is_empty()
        || !method.bytes().all(|b| b.is_ascii_uppercase())
        || !first.contains(" HTTP/1.")
    {
        return None;
    }
    text.split("\r\n").skip(1).find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim().eq_ignore_ascii_case("host").then(|| {
            let v = v.trim();
            // Drop a port, but not part of a bracketed IPv6 literal.
            let host = match v.rsplit_once(':') {
                Some((h, port))
                    if !h.ends_with(']') && port.bytes().all(|b| b.is_ascii_digit()) =>
                {
                    h
                }
                _ => v,
            };
            host.trim_end_matches('.').to_ascii_lowercase()
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client_hello(name: &str) -> Vec<u8> {
        let n = name.as_bytes();
        let mut sni = vec![0u8, 0]; // extension type server_name
        let list_len = 3 + n.len();
        sni.extend_from_slice(&((list_len + 2) as u16).to_be_bytes());
        sni.extend_from_slice(&(list_len as u16).to_be_bytes());
        sni.push(0);
        sni.extend_from_slice(&(n.len() as u16).to_be_bytes());
        sni.extend_from_slice(n);
        let mut body = vec![3, 3];
        body.extend_from_slice(&[7; 32]);
        body.push(0); // session id
        body.extend_from_slice(&[0, 2, 0x13, 0x01]); // one cipher suite
        body.extend_from_slice(&[1, 0]); // compression
        body.extend_from_slice(&(sni.len() as u16).to_be_bytes());
        body.extend_from_slice(&sni);
        let mut hs = vec![1];
        hs.extend_from_slice(&(body.len() as u32).to_be_bytes()[1..]);
        hs.extend_from_slice(&body);
        let mut rec = vec![22, 3, 1];
        rec.extend_from_slice(&(hs.len() as u16).to_be_bytes());
        rec.extend_from_slice(&hs);
        rec
    }

    #[test]
    fn a_client_hello_names_its_server() {
        assert_eq!(
            tls_sni(&client_hello("Api.Example.com.")).as_deref(),
            Some("api.example.com")
        );
        assert_eq!(tls_sni(b"GET / HTTP/1.1\r\n"), None);
        let mut cut = client_hello("api.example.com");
        cut.truncate(40);
        assert_eq!(tls_sni(&cut), None, "a short read names nothing");
    }

    #[test]
    fn an_http_request_names_its_host() {
        assert_eq!(
            http_host(b"GET /x HTTP/1.1\r\nUser-Agent: t\r\nHost: Example.com:8080\r\n\r\n")
                .as_deref(),
            Some("example.com")
        );
        assert_eq!(
            http_host(b"GET / HTTP/1.1\r\nHost: [::1]\r\n\r\n").as_deref(),
            Some("[::1]")
        );
        assert_eq!(http_host(b"SSH-2.0-OpenSSH_9\r\n"), None);
        assert_eq!(http_host(b"\x16\x03\x01"), None);
    }

    #[test]
    fn a_saved_map_comes_back_without_what_expired() {
        let m = NameMap::default();
        let a: IpAddr = "203.0.113.7".parse().unwrap();
        m.insert(a, "db.example.com", Duration::from_secs(5));
        let mut saved: Vec<serde_json::Value> = serde_json::from_slice(&m.save()).unwrap();
        assert_eq!(saved.len(), 1);
        saved.push(
            serde_json::json!({"addr": "203.0.113.8", "name": "old.example.com", "until": 1}),
        );
        let back = NameMap::default();
        back.load(&serde_json::to_vec(&saved).unwrap());
        assert_eq!(back.names(a), ["db.example.com"]);
        assert!(
            back.names("203.0.113.8".parse().unwrap()).is_empty(),
            "expired"
        );
        back.load(b"not json");
        assert_eq!(back.names(a), ["db.example.com"]);
    }

    #[test]
    fn the_map_keeps_names_by_address_and_stays_bounded() {
        let m = NameMap::default();
        let a: IpAddr = "203.0.113.7".parse().unwrap();
        m.insert(a, "DB.example.com.", Duration::from_secs(5));
        m.insert(a, "db.example.com", Duration::from_secs(5));
        m.insert(a, "other.example.com", Duration::from_secs(5));
        let mut names = m.names(a);
        names.sort();
        assert_eq!(names, ["db.example.com", "other.example.com"]);
        assert!(m.names("203.0.113.8".parse().unwrap()).is_empty());
        for i in 0..(MAX_ADDRESSES + 10) {
            let ip = IpAddr::from([10, (i >> 16) as u8, (i >> 8) as u8, i as u8]);
            m.insert(ip, "x.example.com", Duration::from_secs(5));
        }
        assert!(m.0.lock().unwrap().len() <= MAX_ADDRESSES);
    }
}
