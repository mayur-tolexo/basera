//! Every agent route a daemon serves is forwarded by routers, so a new one can't work on a single
//! daemon and fail behind a router.

const DAEMON: &str = include_str!("../../basera-server/src/lib.rs");
const ROUTER: &str = include_str!("../src/api.rs");

/// The agent subroutes in `src` after `prefix`, with each `{param}` written as `{}`.
fn subroutes(src: &str, prefix: &str) -> std::collections::BTreeSet<String> {
    src.split(prefix)
        .skip(1)
        .filter_map(|rest| rest.split('"').next())
        .filter(|p| p.starts_with('/'))
        .map(|p| {
            let mut out = String::new();
            let mut depth = 0;
            for ch in p.chars() {
                match ch {
                    '{' => {
                        if depth == 0 {
                            out.push_str("{}");
                        }
                        depth += 1;
                    }
                    '}' => depth -= 1,
                    _ if depth == 0 => out.push(ch),
                    _ => {}
                }
            }
            out
        })
        .collect()
}

#[test]
fn routers_forward_every_agent_route() {
    let daemon = subroutes(DAEMON, "\"/apis/{group}/{version}/{plural}/{name}");
    let router = subroutes(ROUTER, "{AGENTS}/{{name}}");
    assert!(daemon.len() > 10, "found the daemon's routes: {daemon:?}");
    let missing: Vec<_> = daemon.difference(&router).collect();
    assert!(missing.is_empty(), "not forwarded by routers: {missing:?}");
}
