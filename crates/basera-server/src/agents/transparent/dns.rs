//! Just enough DNS for an agent's resolver: the question a query asks, the addresses an answer
//! gives, and refusals.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;

const HEADER: usize = 12;
pub const TYPE_A: u16 = 1;
pub const TYPE_AAAA: u16 = 28;
const RCODE_NXDOMAIN: u8 = 3;
const RCODE_REFUSED: u8 = 5;

/// A query's one question.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Question {
    pub name: String,
    pub qtype: u16,
}

/// The question in `msg`, a query with exactly one.
pub fn question(msg: &[u8]) -> Option<Question> {
    if msg.len() < HEADER || msg[2] & 0x80 != 0 || u16::from_be_bytes([msg[4], msg[5]]) != 1 {
        return None;
    }
    let (name, end) = read_name(msg, HEADER)?;
    let qtype = u16::from_be_bytes([*msg.get(end)?, *msg.get(end + 1)?]);
    Some(Question { name, qtype })
}

/// The addresses an answer gives, each with its TTL; CNAMEs are followed by the resolver, so the
/// addresses stand for the name asked.
pub fn answers(msg: &[u8]) -> Vec<(IpAddr, Duration)> {
    let mut out = Vec::new();
    if msg.len() < HEADER {
        return out;
    }
    let qd = u16::from_be_bytes([msg[4], msg[5]]);
    let an = u16::from_be_bytes([msg[6], msg[7]]);
    let mut p = HEADER;
    for _ in 0..qd {
        let Some((_, end)) = read_name(msg, p) else {
            return out;
        };
        p = end + 4;
    }
    for _ in 0..an {
        let Some((_, end)) = read_name(msg, p) else {
            return out;
        };
        let Some(rr) = msg.get(end..end + 10) else {
            return out;
        };
        let typ = u16::from_be_bytes([rr[0], rr[1]]);
        let ttl = u32::from_be_bytes([rr[4], rr[5], rr[6], rr[7]]);
        let len = u16::from_be_bytes([rr[8], rr[9]]) as usize;
        let Some(data) = msg.get(end + 10..end + 10 + len) else {
            return out;
        };
        let addr = match (typ, len) {
            (TYPE_A, 4) => Some(IpAddr::V4(Ipv4Addr::new(
                data[0], data[1], data[2], data[3],
            ))),
            (TYPE_AAAA, 16) => <[u8; 16]>::try_from(data)
                .ok()
                .map(|b| IpAddr::V6(Ipv6Addr::from(b))),
            _ => None,
        };
        if let Some(a) = addr {
            out.push((a, Duration::from_secs(u64::from(ttl))));
        }
        p = end + 10 + len;
    }
    out
}

/// An answer to `query` saying the name doesn't exist.
pub fn nxdomain(query: &[u8]) -> Option<Vec<u8>> {
    reply(query, RCODE_NXDOMAIN)
}

/// An answer to `query` refusing it.
pub fn refused(query: &[u8]) -> Option<Vec<u8>> {
    reply(query, RCODE_REFUSED)
}

fn reply(query: &[u8], rcode: u8) -> Option<Vec<u8>> {
    let q = question(query)?;
    let (_, end) = read_name(query, HEADER)?;
    let mut out = query.get(..end + 4)?.to_vec();
    out[2] = 0x80 | (query[2] & 0x79); // a response, same opcode, RD kept
    out[3] = 0x80 | rcode; // RA, the code
    out[6..12].fill(0); // no answer, authority or additional records
    let _ = q;
    Some(out)
}

/// A name at `p`, following compression pointers; returns it and the offset just past it.
fn read_name(msg: &[u8], mut p: usize) -> Option<(String, usize)> {
    let mut labels: Vec<String> = Vec::new();
    let mut end = None;
    for _ in 0..128 {
        let len = *msg.get(p)? as usize;
        match len {
            0 => {
                return Some((labels.join(".").to_ascii_lowercase(), end.unwrap_or(p + 1)));
            }
            l if l & 0xC0 == 0xC0 => {
                let ptr = ((l & 0x3F) << 8) | *msg.get(p + 1)? as usize;
                end.get_or_insert(p + 2);
                if ptr >= p {
                    return None; // only backwards, so a loop can't form
                }
                p = ptr;
            }
            l if l <= 63 => {
                labels.push(String::from_utf8_lossy(msg.get(p + 1..p + 1 + l)?).into_owned());
                p += 1 + l;
            }
            _ => return None,
        }
    }
    None
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub fn query(name: &str, qtype: u16) -> Vec<u8> {
        let mut m = vec![0x12, 0x34, 0x01, 0x00, 0, 1, 0, 0, 0, 0, 0, 0];
        for label in name.split('.') {
            m.push(label.len() as u8);
            m.extend_from_slice(label.as_bytes());
        }
        m.push(0);
        m.extend_from_slice(&qtype.to_be_bytes());
        m.extend_from_slice(&1u16.to_be_bytes());
        m
    }

    /// An answer to `query(name)` with a CNAME (compressed) and then A records.
    pub fn answer(name: &str, addrs: &[[u8; 4]], ttl: u32) -> Vec<u8> {
        let mut m = query(name, TYPE_A);
        m[2] = 0x81;
        m[3] = 0x80;
        m[7] = (1 + addrs.len()) as u8;
        // CNAME: name (pointer to the question) -> "edge" + pointer to the question name.
        m.extend_from_slice(&[0xC0, 12, 0, 5, 0, 1]);
        m.extend_from_slice(&ttl.to_be_bytes());
        m.extend_from_slice(&[0, 7, 4, b'e', b'd', b'g', b'e', 0xC0, 12]);
        let cname_at = m.len() - 7;
        for a in addrs {
            m.extend_from_slice(&[0xC0, cname_at as u8, 0, 1, 0, 1]);
            m.extend_from_slice(&ttl.to_be_bytes());
            m.extend_from_slice(&[0, 4]);
            m.extend_from_slice(a);
        }
        m
    }

    #[test]
    fn a_query_asks_one_name() {
        let q = question(&query("DB.Example.com", TYPE_A)).unwrap();
        assert_eq!(
            q,
            Question {
                name: "db.example.com".into(),
                qtype: TYPE_A
            }
        );
        assert!(
            question(&answer("x.com", &[[1, 2, 3, 4]], 5)).is_none(),
            "an answer is no query"
        );
        assert!(question(&[0; 5]).is_none());
    }

    #[test]
    fn an_answer_gives_its_addresses_through_a_cname() {
        let got = answers(&answer(
            "db.example.com",
            &[[203, 0, 113, 7], [203, 0, 113, 8]],
            30,
        ));
        assert_eq!(
            got,
            vec![
                ("203.0.113.7".parse().unwrap(), Duration::from_secs(30)),
                ("203.0.113.8".parse().unwrap(), Duration::from_secs(30)),
            ]
        );
    }

    #[test]
    fn refusals_echo_the_question() {
        let q = query("blocked.example.com", TYPE_A);
        let r = nxdomain(&q).unwrap();
        assert_eq!(&r[..2], &q[..2], "same id");
        assert_eq!(r[3] & 0x0F, RCODE_NXDOMAIN);
        assert_eq!(question(&q), {
            let mut as_query = r.clone();
            as_query[2] &= 0x7F;
            question(&as_query)
        });
        assert_eq!(refused(&q).unwrap()[3] & 0x0F, RCODE_REFUSED);
    }

    #[test]
    fn a_pointer_loop_is_no_name() {
        let mut m = query("a.com", TYPE_A);
        m[12] = 0xC0;
        m[13] = 12;
        assert!(question(&m).is_none());
    }
}
