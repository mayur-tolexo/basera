//! An agent's transparent egress link (RFC-0017): a network namespace holding one end of a veth,
//! and rules on the chunk's end that send everything from it to the agent's gateway.

use basera_platform::TransparentNet;
use std::net::Ipv4Addr;
use tokio::process::Command;

/// The chunk's side of every agent's link.
pub const GATEWAY: Ipv4Addr = Ipv4Addr::new(10, 64, 0, 1);
/// The bit TPROXY sets, so a delivered packet is routed to the chunk itself.
const TPROXY_BIT: u32 = 0x1;
const LOCAL_TABLE: &str = "100";
/// Rule preferences: a link's reply route is looked up before local delivery, so the source
/// check of a packet from a link finds the link.
const LINK_PREF: &str = "30000";
const LOCAL_PREF: &str = "30001";
const LINK_TABLE_BASE: u32 = 0x1_0000;

/// A link's mark (as `value/mask`) and its routing table, from its gateway's TCP port.
fn link_mark(tcp_port: u16) -> (String, String) {
    (
        format!(
            "{:#x}/{:#x}",
            TransparentNet::mark(tcp_port),
            TransparentNet::MARK_MASK
        ),
        (LINK_TABLE_BASE + u32::from(tcp_port)).to_string(),
    )
}

/// The namespace (under /run/netns) and the chunk-side veth for container `cid`.
pub fn names(cid: &str) -> (String, String) {
    let uid = cid.trim_start_matches("basera-");
    (cid.to_owned(), TransparentNet::link_name(uid))
}

/// The namespace's path, for the sandbox's OCI spec.
pub fn path(cid: &str) -> String {
    format!("/run/netns/{}", names(cid).0)
}

async fn run(args: &[&str]) -> Result<(), String> {
    let out = Command::new(args[0])
        .args(&args[1..])
        .output()
        .await
        .map_err(|e| format!("{}: {e}", args[0]))?;
    if out.status.success() {
        return Ok(());
    }
    Err(format!(
        "{}: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr).trim()
    ))
}

/// The per-agent rules, as `(table, chain, rule)`. Nothing on a link is tracked: every agent
/// has the same address, so two agents' flows could share a tuple.
fn rules(veth: &str, net: &TransparentNet) -> Vec<(&'static str, &'static str, Vec<String>)> {
    let (tcp, udp) = (net.tcp_port.to_string(), net.udp_port.to_string());
    let mark = format!("{:#x}", TransparentNet::mark(net.tcp_port) | TPROXY_BIT);
    let tproxy = format!("{mark}/0xffffffff");
    let gw = GATEWAY.to_string();
    let v = |s: &[&str]| s.iter().map(|x| (*x).to_owned()).collect::<Vec<_>>();
    vec![
        (
            "raw",
            "PREROUTING",
            v(&["-i", veth, "-j", "CT", "--notrack"]),
        ),
        ("raw", "OUTPUT", v(&["-o", veth, "-j", "CT", "--notrack"])),
        (
            "mangle",
            "PREROUTING",
            v(&[
                "-i",
                veth,
                "-p",
                "tcp",
                "-j",
                "TPROXY",
                "--on-ip",
                &gw,
                "--on-port",
                &tcp,
                "--tproxy-mark",
                &tproxy,
            ]),
        ),
        (
            "mangle",
            "PREROUTING",
            v(&[
                "-i",
                veth,
                "-p",
                "udp",
                "-j",
                "TPROXY",
                "--on-port",
                &udp,
                "--tproxy-mark",
                &tproxy,
            ]),
        ),
        // Echo requests are delivered to the chunk, where the gateway answers them.
        (
            "mangle",
            "PREROUTING",
            v(&[
                "-i",
                veth,
                "-p",
                "icmp",
                "--icmp-type",
                "echo-request",
                "-j",
                "MARK",
                "--set-xmark",
                &tproxy,
            ]),
        ),
        (
            "filter",
            "INPUT",
            v(&["-i", veth, "-m", "mark", "--mark", &mark, "-j", "ACCEPT"]),
        ),
        ("filter", "INPUT", v(&["-i", veth, "-j", "DROP"])),
        ("filter", "FORWARD", v(&["-i", veth, "-j", "DROP"])),
    ]
}

/// Makes the link for `cid`, replacing any left from an earlier start: gVisor takes the
/// interface's address and routes when it starts, so a namespace is never reused.
pub async fn setup(cid: &str, net: &TransparentNet) -> Result<(), String> {
    teardown(cid).await;
    let (ns, veth) = names(cid);
    let host = format!("{}/32", net.address);
    let gw = GATEWAY.to_string();
    let (mark, table) = link_mark(net.tcp_port);
    local_routing().await?;
    if link_exists(&veth).await {
        return Err(format!("link {veth} is another agent's"));
    }
    run(&["ip", "netns", "add", &ns]).await?;
    run(&[
        "ip", "link", "add", &veth, "type", "veth", "peer", "name", "eth0", "netns", &ns,
    ])
    .await?;
    run(&["ip", "addr", "add", &format!("{gw}/32"), "dev", &veth]).await?;
    // The source check finds the agent's address only in its link's table, by mark.
    for (key, value) in [("rp_filter", "0"), ("src_valid_mark", "1")] {
        tokio::fs::write(format!("/proc/sys/net/ipv4/conf/{veth}/{key}"), value)
            .await
            .map_err(|e| format!("{key} on {veth}: {e}"))?;
    }
    run(&["ip", "link", "set", &veth, "up"]).await?;
    run(&[
        "ip", "route", "replace", &host, "dev", &veth, "table", &table,
    ])
    .await?;
    while run(&["ip", "rule", "del", "fwmark", &mark, "lookup", &table])
        .await
        .is_ok()
    {}
    run(&[
        "ip", "rule", "add", "pref", LINK_PREF, "fwmark", &mark, "lookup", &table,
    ])
    .await?;
    run(&["ip", "-n", &ns, "link", "set", "lo", "up"]).await?;
    run(&["ip", "-n", &ns, "addr", "add", &host, "dev", "eth0"]).await?;
    run(&["ip", "-n", &ns, "link", "set", "eth0", "up"]).await?;
    run(&["ip", "-n", &ns, "route", "add", &gw, "dev", "eth0"]).await?;
    run(&[
        "ip", "-n", &ns, "route", "add", "default", "via", &gw, "dev", "eth0",
    ])
    .await?;
    for (table, chain, rule) in rules(&veth, net) {
        let mut a = vec!["iptables", "-w", "-t", table, "-A", chain];
        a.extend(rule.iter().map(String::as_str));
        run(&a).await?;
    }
    Ok(())
}

/// Removes the link for `cid`, whatever of it exists. Rules are found by the veth they name, not
/// by port, so a link left by an earlier daemon goes too.
pub async fn teardown(cid: &str) {
    let (ns, veth) = names(cid);
    // Deleting the namespace deletes the pair. Never a link by name: one may be another agent's.
    let _ = run(&["ip", "netns", "del", &ns]).await;
    let legacy = TransparentNet::legacy_link_name(cid.trim_start_matches("basera-"));
    for name in [veth, legacy] {
        if !link_exists(&name).await {
            remove_rules(&name).await;
        }
    }
    sweep_rules().await;
}

async fn link_exists(name: &str) -> bool {
    tokio::fs::try_exists(format!("/sys/class/net/{name}"))
        .await
        .unwrap_or(false)
}

/// Removes the iptables rules naming `veth`.
async fn remove_rules(veth: &str) {
    for table in ["raw", "mangle", "filter"] {
        let Ok(out) = Command::new("iptables")
            .args(["-w", "-t", table, "-S"])
            .output()
            .await
        else {
            continue;
        };
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            if let Some(rule) = ours(line, veth) {
                let mut a = vec!["iptables", "-w", "-t", table, "-D"];
                a.extend(rule.split_whitespace());
                let _ = run(&a).await;
            }
        }
    }
}

/// Removes link rules whose table has no route left, whichever link they were for.
async fn sweep_rules() {
    let Ok(out) = Command::new("ip").args(["rule", "show"]).output().await else {
        return;
    };
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        let Some((pref, rest)) = line.split_once(':') else {
            continue;
        };
        if pref.trim() != LINK_PREF {
            continue;
        }
        let words: Vec<&str> = rest.split_whitespace().collect();
        let (Some(mark), Some(table)) = (after(&words, "fwmark"), after(&words, "lookup")) else {
            continue;
        };
        let empty = Command::new("ip")
            .args(["route", "show", "table", table])
            .output()
            .await
            .is_ok_and(|o| o.status.success() && o.stdout.trim_ascii().is_empty());
        if empty {
            let _ = run(&[
                "ip", "rule", "del", "pref", LINK_PREF, "fwmark", mark, "lookup", table,
            ])
            .await;
        }
    }
}

fn after<'a>(words: &[&'a str], key: &str) -> Option<&'a str> {
    words.windows(2).find(|w| w[0] == key).map(|w| w[1])
}

/// The part after `-A` of an `iptables -S` line that names `veth` as its interface.
fn ours<'a>(line: &'a str, veth: &str) -> Option<&'a str> {
    let rule = line.strip_prefix("-A ")?;
    rule.split_whitespace()
        .collect::<Vec<_>>()
        .windows(2)
        .any(|w| (w[0] == "-i" || w[0] == "-o") && w[1] == veth)
        .then_some(rule)
}

/// Delivers TPROXY-marked packets locally, once per chunk.
async fn local_routing() -> Result<(), String> {
    // Links start in parallel (a warm pool refilling); a check-then-add must not race itself.
    static ONCE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _held = ONCE_AT_A_TIME.lock().await;
    let rules = Command::new("ip")
        .args(["rule", "show"])
        .output()
        .await
        .map_err(|e| format!("ip rule: {e}"))?;
    if !String::from_utf8_lossy(&rules.stdout).contains(&format!("lookup {LOCAL_TABLE}")) {
        let bit = format!("{TPROXY_BIT:#x}/{TPROXY_BIT:#x}");
        run(&[
            "ip",
            "rule",
            "add",
            "pref",
            LOCAL_PREF,
            "fwmark",
            &bit,
            "lookup",
            LOCAL_TABLE,
        ])
        .await?;
    }
    let _ = run(&[
        "ip",
        "route",
        "replace",
        "local",
        "0.0.0.0/0",
        "dev",
        "lo",
        "table",
        LOCAL_TABLE,
    ])
    .await;
    // The kernel answers a delivered echo too, unmarked: only the gateway's reply may go out.
    let stray = [
        "OUTPUT",
        "-d",
        "10.64.0.2/32",
        "-p",
        "icmp",
        "-m",
        "mark",
        "--mark",
        "0x0/0xffff0000",
        "-j",
        "DROP",
    ];
    let mut check = vec!["iptables", "-w", "-C"];
    check.extend(stray);
    if run(&check).await.is_err() {
        let mut add = vec!["iptables", "-w", "-A"];
        add.extend(stray);
        run(&add).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_fit_the_kernel_limit_and_differ_for_agents_made_together() {
        let (ns, veth) = names("basera-01a2994f-f49a-74d2-84d6-9c4d04c06a73");
        assert_eq!(ns, "basera-01a2994f-f49a-74d2-84d6-9c4d04c06a73");
        assert!(veth.len() <= 15, "{veth}");
        assert_eq!(veth, "bx9c4d04c06a73");
        // Two agents a cluster made in the same millisecond: their heads collided.
        let (a, b) = (
            "01a29a3e-1467-7203-aa75-0a1779741a61",
            "01a29a3e-1467-7a01-9b2c-5d4e3f2a1b0c",
        );
        assert_eq!(
            TransparentNet::legacy_link_name(a),
            TransparentNet::legacy_link_name(b)
        );
        assert_ne!(TransparentNet::link_name(a), TransparentNet::link_name(b));
        assert_eq!(
            TransparentNet::legacy_link_name("01a2994f-f49a-74d2-84d6-9c4d04c06a73"),
            "bx01a2994ff49a"
        );
    }

    #[test]
    fn a_link_mark_stays_clear_of_the_tproxy_bit_and_low_marks() {
        assert_eq!(
            link_mark(40001),
            ("0x9c410000/0xffff0000".to_owned(), "105537".to_owned())
        );
        for port in [1, 1024, 65535] {
            assert_eq!(TransparentNet::mark(port) & 0xffff, 0);
        }
    }

    #[test]
    fn teardown_finds_an_agents_rules_by_its_veth() {
        assert_eq!(
            ours(
                "-A PREROUTING -i bxabc -p tcp -j REDIRECT --to-ports 40001",
                "bxabc"
            ),
            Some("PREROUTING -i bxabc -p tcp -j REDIRECT --to-ports 40001")
        );
        assert_eq!(
            ours(
                "-A PREROUTING -i bxabcd -p tcp -j REDIRECT --to-ports 1",
                "bxabc"
            ),
            None,
            "not a prefix match"
        );
        assert_eq!(
            ours("-A OUTPUT -o bxabc -j CT --notrack", "bxabc"),
            Some("OUTPUT -o bxabc -j CT --notrack")
        );
        assert_eq!(ours("-P INPUT ACCEPT", "bxabc"), None);
        assert_eq!(ours("-A INPUT -i eth0 -j ACCEPT", "bxabc"), None);
    }

    #[test]
    fn the_rules_send_everything_to_the_agents_ports_untracked_and_nothing_on() {
        let net = TransparentNet {
            address: TransparentNet::ADDRESS,
            tcp_port: 40001,
            udp_port: 40002,
        };
        let flat: Vec<String> = rules("bxabc", &net)
            .iter()
            .map(|(t, c, a)| format!("{t} {c} {}", a.join(" ")))
            .collect();
        let has = |r: &str| flat.iter().any(|f| f == r);
        assert!(has("raw PREROUTING -i bxabc -j CT --notrack"));
        assert!(has("raw OUTPUT -o bxabc -j CT --notrack"));
        assert!(has(
            "mangle PREROUTING -i bxabc -p tcp -j TPROXY --on-ip 10.64.0.1 --on-port 40001 --tproxy-mark 0x9c410001/0xffffffff"
        ));
        assert!(has(
            "mangle PREROUTING -i bxabc -p udp -j TPROXY --on-port 40002 --tproxy-mark 0x9c410001/0xffffffff"
        ));
        assert!(has(
            "filter INPUT -i bxabc -m mark --mark 0x9c410001 -j ACCEPT"
        ));
        assert_eq!(
            flat.last().map(String::as_str),
            Some("filter FORWARD -i bxabc -j DROP")
        );
        let drop_at = flat
            .iter()
            .position(|f| f == "filter INPUT -i bxabc -j DROP")
            .unwrap();
        assert!(
            flat[..drop_at].iter().all(|f| !f.ends_with("-j DROP")),
            "accepts come before the drop"
        );
    }
}
